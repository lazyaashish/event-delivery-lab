"""Assistant-authored local SQLite example. No notification is sent."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from threading import Barrier

MAX_ATTEMPTS = 3
BASE_DELAY = 5
MAX_DELAY = 8
MAX_CLOCK_TICK = (1 << 63) - 1
TOPICS = frozenset({"library-tour", "open-lab", "club-fair"})
SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY NOT NULL,
    topic TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 3),
    status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','done','dead')),
    due_at INTEGER NOT NULL DEFAULT 0 CHECK(due_at >= 0)
);
CREATE TABLE IF NOT EXISTS effects (
    event_id TEXT PRIMARY KEY NOT NULL REFERENCES events(event_id),
    topic TEXT NOT NULL
);
"""


class Conflict(Exception):
    """An event ID was reused with a different topic."""


class InjectedFailure(Exception):
    """Failure after effect insertion, before commit."""


class ClockRangeError(ValueError):
    """A retry would require an unrepresentable SQLite clock tick."""


class Lab:
    def __init__(self, path):
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.executescript(SCHEMA)
        with self._transaction():
            columns = {column[1] for column in self.db.execute("PRAGMA table_info(events)")}
            if "due_at" not in columns:
                # Prior demo databases had no delay; their pending work is due immediately.
                self.db.execute("ALTER TABLE events ADD COLUMN due_at INTEGER NOT NULL DEFAULT 0 CHECK(due_at >= 0)")

    @contextmanager
    def _transaction(self, *, write=True):
        self.db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def ingest(self, event_id, topic):
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", event_id) or topic not in TOPICS:
            raise ValueError("Expected a synthetic event ID and a known fixture topic")
        with self._transaction():
            past = self.db.execute("SELECT topic FROM events WHERE event_id = ?", (event_id,)).fetchone()
            if past:
                if past[0] != topic:
                    raise Conflict("Event ID already has a different topic")
                return "duplicate"
            self.db.execute("INSERT INTO events(event_id,topic) VALUES (?,?)", (event_id,topic))
            return "inserted"

    def next_due(self):
        return self.db.execute("SELECT MIN(due_at) FROM events WHERE status = 'pending'").fetchone()[0]

    def step(self, inject=lambda event_id, attempt: False, *, now=0):
        if type(now) is not int or not 0 <= now <= MAX_CLOCK_TICK:
            raise ValueError("Expected a nonnegative integer clock tick within SQLite range")
        with self._transaction():
            selected = self.db.execute(
                "SELECT event_id,topic,attempts FROM events WHERE status = 'pending' AND due_at <= ? "
                "ORDER BY due_at,event_id LIMIT 1", (now,)
            ).fetchone()
            if not selected:
                return None
            event_id, topic, performed = selected
            attempt = performed + 1
            self.db.execute("SAVEPOINT effect_step")
            try:
                self.db.execute("INSERT INTO effects(event_id,topic) VALUES (?,?)", (event_id,topic))
                if inject(event_id, attempt):
                    raise InjectedFailure
            except InjectedFailure:
                self.db.execute("ROLLBACK TO effect_step")
                status = "dead" if attempt == MAX_ATTEMPTS else "pending"
            else:
                status = "done"
            self.db.execute("RELEASE effect_step")
            due_at = now + min(BASE_DELAY * (2 ** (attempt-1)), MAX_DELAY) if status == "pending" else 0
            if due_at > MAX_CLOCK_TICK:
                # Let the outer transaction roll back everything; do not
                # silently truncate the delay or consume an attempt.
                raise ClockRangeError("Retry due tick exceeds SQLite integer range; step rolled back")
            self.db.execute("UPDATE events SET status = ?,attempts = ?,due_at = ? WHERE event_id = ?",
                            (status,attempt,due_at,event_id))
            return {"event_id":event_id,"attempt":attempt,"status":status,"now":now,"next_due":due_at if status == "pending" else None}

    def snapshot(self):
        # A single read transaction keeps both queries on the same SQLite
        # snapshot even if a worker commits while the observer is reading.
        # If the caller is already in a transaction, do not commit its work.
        with nullcontext() if self.db.in_transaction else self._transaction(write=False):
            events = [dict(zip(("event_id","status","attempts","due_at"), r)) for r in self.db.execute(
                "SELECT event_id,status,attempts,due_at FROM events ORDER BY event_id")]
            effects = [dict(zip(("event_id","topic"), r)) for r in self.db.execute(
                "SELECT event_id,topic FROM effects ORDER BY event_id")]
            return {"events":events,"effects":effects}

    def close(self):
        self.db.close()


def demo(path):
    lab = Lab(path)
    try:
        arrivals = [lab.ingest(event,topic) for event,topic in [
            ("evt-a","library-tour"),("evt-b","open-lab"),("evt-a","library-tour"),
            ("evt-c","club-fair"),("evt-b","open-lab")
        ]]
        steps = []
        now = 0
        inject = lambda eid, attempt: eid == "evt-c" or (eid == "evt-b" and attempt == 1)
        while (due := lab.next_due()) is not None:
            now = max(now,due)
            step = lab.step(inject,now=now)
            if step is None:
                break
            steps.append(step)
        return {"mode":"synthetic simulation; no notifications sent","ingest":arrivals,
                "steps":steps,**lab.snapshot()}
    finally:
        lab.close()


class ReplayInvariantError(Exception):
    """The synthetic workload did not produce the expected database state."""


def load_replay(path, count):
    """Generate a deterministic correctness workload, not a timing benchmark."""
    if type(count) is not int or not 1 <= count <= 1000:
        raise ValueError("Load replay count must be in 1..1000")
    topics = tuple(sorted(TOPICS))
    fixtures = [(f"load-{i:04d}", topics[i % len(topics)]) for i in range(count)]

    def require(condition, message):
        if not condition:
            raise ReplayInvariantError(message)

    def submit(lab):
        seen = {"inserted":0,"duplicate":0,"conflict":0}
        for i, (eid, topic) in enumerate(fixtures):
            seen[lab.ingest(eid,topic)] += 1
            seen[lab.ingest(eid,topic)] += 1
            if i % 5 == 0:
                try:
                    lab.ingest(eid,topics[(i+1) % len(topics)])
                except Conflict:
                    seen["conflict"] += 1
        return seen

    def inject(eid, attempt):
        scenario = int(eid.rsplit("-",1)[1]) % 4
        return scenario == 3 or attempt <= scenario

    lab = Lab(path)
    try:
        require(not lab.snapshot()["events"], "Load replay requires a fresh database")
        initial = submit(lab)
        now = attempts = 0
        max_steps = count * MAX_ATTEMPTS
        while (due := lab.next_due()) is not None:
            require(attempts < max_steps, "Attempt bound exceeded")
            now = max(now,due)
            require(lab.step(inject,now=now) is not None, "Scheduled work did not run")
            attempts += 1
        final = lab.snapshot()
    finally:
        lab.close()

    expected_events, expected_effects = [], []
    for i, (eid, topic) in enumerate(fixtures):
        status, tries = (("done",1),("done",2),("done",3),("dead",3))[i % 4]
        expected_events.append({"event_id":eid,"status":status,"attempts":tries,"due_at":0})
        if status == "done":
            expected_effects.append({"event_id":eid,"topic":topic})
    conflicts = (count+4)//5
    require(initial == {"inserted":count,"duplicate":count,"conflict":conflicts}, "Unexpected initial ingestion totals")
    require(final == {"events":expected_events,"effects":expected_effects}, "Unexpected terminal state or effect")
    require(attempts == sum(row["attempts"] for row in expected_events), "Unexpected attempt count")

    lab = Lab(path)
    try:
        replay = submit(lab)
        require(replay == {"inserted":0,"duplicate":2*count,"conflict":conflicts}, "Unexpected replay ingestion totals")
        require(lab.next_due() is None and lab.step(now=now) is None, "Replay scheduled work")
        require(lab.snapshot() == final, "Replay changed persisted state")
    finally:
        lab.close()
    return {"mode":"synthetic load/replay; no notifications sent","unique_events":count,
            "initial_ingest":initial,"replay_ingest":replay,"attempts":attempts,
            "done":len(expected_effects),"dead":count-len(expected_effects),
            "effects":len(final["effects"]),"replay_attempts":0,"replay_changed_state":False}


def recovery_replay(path):
    """Checkpoint after committed attempts, reopen, and compare with a control."""
    fixtures = [("recover-a","library-tour"),("recover-b","open-lab"),("recover-c","club-fair")]

    def prime(lab):
        for event_id,topic in fixtures:
            lab.ingest(event_id,topic)

    def inject(event_id,attempt):
        return event_id == "recover-c" or (event_id == "recover-b" and attempt == 1)

    def run_until_idle(lab, now):
        trace = []
        while (due := lab.next_due()) is not None:
            if len(trace) >= len(fixtures) * MAX_ATTEMPTS:
                raise ReplayInvariantError("Recovery attempt bound exceeded")
            now = max(now,due)
            step = lab.step(inject,now=now)
            if step is None:
                raise ReplayInvariantError("Expected a due recovery step")
            trace.append(step)
        return trace

    lab = Lab(path)
    try:
        if lab.snapshot()["events"]:
            raise ReplayInvariantError("Recovery replay requires a fresh database")
        prime(lab)
        # Run only the three first attempts, then interrupt before either retry.
        before = [lab.step(inject,now=0) for _ in fixtures]
        checkpoint = lab.snapshot()
        first_due = lab.next_due()
        if first_due != BASE_DELAY or len(checkpoint["effects"]) != 1:
            raise ReplayInvariantError("Unexpected recovery checkpoint")
    finally:
        lab.close()

    lab = Lab(path)
    try:
        if lab.snapshot() != checkpoint or lab.next_due() != first_due:
            raise ReplayInvariantError("Checkpoint changed after reopen")
        if lab.step(inject,now=first_due-1) is not None or lab.snapshot() != checkpoint:
            raise ReplayInvariantError("Retry ran before persisted due time")
        after = run_until_idle(lab,first_due)
        recovered = lab.snapshot()
    finally:
        lab.close()

    control = Lab(":memory:")
    try:
        prime(control)
        uninterrupted = run_until_idle(control,0)
        if recovered != control.snapshot() or before+after != uninterrupted:
            raise ReplayInvariantError("Recovered run diverged from uninterrupted control")
    finally:
        control.close()

    return {"mode":"synthetic recovery; no notifications sent",
            "checkpoint":checkpoint,"next_due_after_reopen":first_due,
            "steps_before_close":before,"steps_after_reopen":after,
            "matches_uninterrupted":True,**recovered}


def process_abort_replay(path):
    """Abort a dedicated fixture subprocess inside its uncommitted transaction."""
    path = Path(path).resolve()
    lab = Lab(path)
    try:
        if lab.snapshot()["events"]:
            raise ReplayInvariantError("Process abort replay requires a fresh database")
        lab.ingest("abort-a","library-tour")
        before = lab.snapshot()
    finally:
        lab.close()

    child_code = """
import os
import sys
from event_lab import Lab

def abort_after_effect(event_id, attempt):
    if event_id != "abort-a" or attempt != 1:
        raise RuntimeError("Unexpected abort fixture")
    os._exit(77)

Lab(sys.argv[1]).step(abort_after_effect)
"""
    try:
        child = subprocess.run([sys.executable, "-c", child_code, str(path)],
                               cwd=Path(__file__).resolve().parent,
                               capture_output=True, timeout=10, check=False)
    except subprocess.TimeoutExpired as exc:
        raise ReplayInvariantError("Synthetic abort subprocess timed out") from exc
    if child.returncode != 77:
        raise ReplayInvariantError("Synthetic subprocess did not reach the controlled failpoint")

    lab = Lab(path)
    try:
        reopened = lab.snapshot()
        if reopened != before or reopened["effects"] or lab.next_due() != 0:
            raise ReplayInvariantError("Reopened database retained an uncommitted change")
        completed = lab.step(now=0)
        final = lab.snapshot()
        if (completed is None or completed["attempt"] != 1 or completed["status"] != "done"
                or final["effects"] != [{"event_id":"abort-a","topic":"library-tour"}]
                or lab.ingest("abort-a","library-tour") != "duplicate"
                or lab.step(now=0) is not None or lab.snapshot() != final):
            raise ReplayInvariantError("Recovery did not preserve the one-effect boundary")
    finally:
        lab.close()

    return {"mode":"synthetic process abort; no notifications sent","child_exit":child.returncode,
            "snapshot_after_abort":reopened,"completed":completed,"duplicate_replay_unchanged":True,**final}


def concurrent_replay(path):
    """Two independently opened SQLite connections drain a fixed workload.

    Logical tick phases are coordinated by the test harness; no real-time
    scheduler or external effects are used.
    """
    fixtures = [(f"race-{i:02d}", sorted(TOPICS)[i % len(TOPICS)])
                for i in range(20)]

    def inject(eid, attempt):
        scenario = int(eid.rsplit("-", 1)[1]) % 4
        return scenario == 3 or attempt <= scenario

    lab = Lab(path)
    try:
        if lab.snapshot()["events"]:
            raise ReplayInvariantError("Concurrent replay requires a fresh database")
        for eid, topic in fixtures:
            lab.ingest(eid, topic)
    finally:
        lab.close()

    traces = []
    for now in (0, 4, 5, 12, 13):
        ready = Barrier(2, timeout=10)

        def drain():
            worker = Lab(path)
            try:
                ready.wait()
                steps = []
                for _ in range(len(fixtures) + 1):
                    step = worker.step(inject, now=now)
                    if step is None:
                        return steps
                    steps.append(step)
                raise ReplayInvariantError("Concurrent phase exceeded attempt bound")
            finally:
                worker.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.submit(drain), pool.submit(drain)
            phase = first.result() + second.result()
        # No assumption about which worker gets any specific event.
        traces.extend(sorted(phase, key=lambda step: step["event_id"]))

    expected_trace, expected_events, expected_effects = [], [], []
    for i, (eid, topic) in enumerate(fixtures):
        scenario = i % 4
        times = (0,) if scenario == 0 else (0, 5) if scenario == 1 else (0, 5, 13)
        terminal = "dead" if scenario == 3 else "done"
        for attempt, tick in enumerate(times, 1):
            status = terminal if attempt == len(times) else "pending"
            expected_trace.append({"event_id": eid, "attempt": attempt,
                                   "status": status, "now": tick,
                                   "next_due": (5 if tick == 0 else 13) if status == "pending" else None})
        expected_events.append({"event_id": eid, "status": terminal,
                                "attempts": len(times), "due_at": 0})
        if terminal == "done":
            expected_effects.append({"event_id": eid, "topic": topic})
    expected_trace.sort(key=lambda step: (step["now"], step["event_id"]))
    lab = Lab(path)
    try:
        if (traces != expected_trace
                or lab.snapshot() != {"events": expected_events, "effects": expected_effects}
                or lab.next_due() is not None):
            raise ReplayInvariantError("Concurrent drain diverged from frozen fixture")
        final = lab.snapshot()
        if (any(lab.ingest(eid, topic) != "duplicate" for eid, topic in fixtures)
                or lab.step(now=13) is not None or lab.snapshot() != final):
            raise ReplayInvariantError("Concurrent replay changed terminal state")
    finally:
        lab.close()
    return {"mode": "synthetic two-worker drain; no notifications sent",
            "workers": 2, "unique_events": len(fixtures),
            "attempts_by_tick": {str(tick): sum(step["now"] == tick for step in traces)
                                 for tick in (0, 4, 5, 12, 13)},
            "attempts": len(traces), "done": len(expected_effects),
            "dead": len(fixtures) - len(expected_effects),
            "effects": len(expected_effects), "replay_attempts": 0,
            "matches_frozen_trace": True, "replay_changed_state": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database",type=Path,help="local demo SQLite file; re-run to replay")
    scenarios = parser.add_mutually_exclusive_group()
    scenarios.add_argument("--load-replay",type=int,metavar="COUNT",
                        help="run bounded synthetic correctness workload in a fresh database (1..1000)")
    scenarios.add_argument("--recovery-replay",action="store_true",
                           help="verify a mid-schedule close and reopen in a fresh database")
    scenarios.add_argument("--process-abort-replay",action="store_true",
                           help="abort a demo subprocess inside a transaction, then recover")
    scenarios.add_argument("--concurrent-replay", action="store_true",
                           help="check two local SQLite workers against a frozen trace")
    args = parser.parse_args()
    try:
        if args.concurrent_replay:
            result = concurrent_replay(args.database)
        elif args.process_abort_replay:
            result = process_abort_replay(args.database)
        elif args.recovery_replay:
            result = recovery_replay(args.database)
        elif args.load_replay is not None:
            result = load_replay(args.database,args.load_replay)
        else:
            result = demo(args.database)
    except (ValueError, ReplayInvariantError) as exc:
        parser.exit(2,str(exc)+"\n")
    print(json.dumps(result,indent=2))


if __name__ == "__main__":
    main()
