"""Assistant-authored local SQLite example. No notification is sent."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import re
import sqlite3

MAX_ATTEMPTS = 3
BASE_DELAY = 5
MAX_DELAY = 8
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
    def _transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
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
        if type(now) is not int or not 0 <= now <= (1 << 63) - 1 - MAX_DELAY:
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
            self.db.execute("UPDATE events SET status = ?,attempts = ?,due_at = ? WHERE event_id = ?",
                            (status,attempt,due_at,event_id))
            return {"event_id":event_id,"attempt":attempt,"status":status,"now":now,"next_due":due_at if status == "pending" else None}

    def snapshot(self):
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database",type=Path,help="local demo SQLite file; re-run to replay")
    parser.add_argument("--load-replay",type=int,metavar="COUNT",
                        help="run bounded synthetic correctness workload in a fresh database (1..1000)")
    args = parser.parse_args()
    try:
        result = demo(args.database) if args.load_replay is None else load_replay(args.database,args.load_replay)
    except (ValueError, ReplayInvariantError) as exc:
        parser.exit(2,str(exc)+"\n")
    print(json.dumps(result,indent=2))


if __name__ == "__main__":
    main()
