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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database",type=Path,help="local demo SQLite file; re-run to replay")
    args = parser.parse_args()
    print(json.dumps(demo(args.database),indent=2))


if __name__ == "__main__":
    main()
