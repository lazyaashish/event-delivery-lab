import json
from pathlib import Path
import subprocess
import sqlite3
import sys
import tempfile
import unittest

from event_lab import ClockRangeError, Conflict, Lab, ReplayInvariantError, recovery_replay, process_abort_replay


class LabTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory)/"synthetic.sqlite"
        self.lab = Lab(self.path)
        self.addCleanup(lambda: self.lab.close())

    def test_snapshot_is_consistent_across_concurrent_commit(self):
        # WAL allows a second connection to commit while a reader holds a
        # historical snapshot. Trigger exactly between the two SELECTs.
        self.assertEqual(self.lab.db.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
        writer = Lab(self.path)
        self.addCleanup(writer.close)
        writer.ingest("audit-a", "library-tour")
        before = {"events": [{"event_id": "audit-a", "status": "pending",
                              "attempts": 0, "due_at": 0}], "effects": []}
        completed = []

        def interleave(sql):
            if sql.startswith("SELECT event_id,topic FROM effects") and not completed:
                completed.append(writer.step())

        self.lab.db.set_trace_callback(interleave)
        try:
            observed = self.lab.snapshot()
        finally:
            self.lab.db.set_trace_callback(None)
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["status"], "done")
        self.assertEqual(observed, before)
        self.assertEqual(self.lab.snapshot(), {
            "events": [{"event_id": "audit-a", "status": "done", "attempts": 1, "due_at": 0}],
            "effects": [{"event_id": "audit-a", "topic": "library-tour"}]})
        self.assertFalse(self.lab.db.in_transaction)

    def test_snapshot_does_not_commit_callers_transaction(self):
        self.lab.db.execute("BEGIN IMMEDIATE")
        self.lab.db.execute("INSERT INTO events(event_id,topic) VALUES (?,?)", ("local", "open-lab"))
        self.assertEqual(len(self.lab.snapshot()["events"]), 1)
        self.assertTrue(self.lab.db.in_transaction)
        self.lab.db.rollback()
        self.assertEqual(self.lab.snapshot(), {"events": [], "effects": []})

    def test_replay_and_id_conflict(self):
        self.assertEqual(self.lab.ingest("one","library-tour"),"inserted")
        self.assertEqual(self.lab.ingest("one","library-tour"),"duplicate")
        with self.assertRaises(Conflict):
            self.lab.ingest("one","open-lab")
        self.assertEqual(self.lab.step()["status"],"done")
        self.lab.close()
        self.lab = Lab(self.path)
        self.assertEqual(self.lab.ingest("one","library-tour"),"duplicate")
        self.assertIsNone(self.lab.step())
        self.assertEqual(self.lab.snapshot()["effects"],[{"event_id":"one","topic":"library-tour"}])

    def test_rollback_and_persistent_retries(self):
        self.lab.ingest("one","library-tour")
        self.assertEqual(self.lab.step(lambda *_: True)["status"],"pending")
        self.assertEqual(self.lab.snapshot()["effects"],[])
        self.lab.close()
        self.lab = Lab(self.path)
        self.assertEqual(self.lab.next_due(),5)
        self.assertIsNone(self.lab.step(lambda *_: True,now=4))
        self.assertEqual(self.lab.snapshot()["events"][0]["attempts"],1)
        self.assertEqual(self.lab.step(lambda *_: True,now=5)["attempt"],2)
        self.assertEqual(self.lab.next_due(),13)
        self.assertIsNone(self.lab.step(lambda *_: True,now=12))
        self.assertEqual(self.lab.step(lambda *_: True,now=13)["status"],"dead")
        self.assertIsNone(self.lab.next_due())
        self.assertIsNone(self.lab.step())
        self.assertEqual(self.lab.snapshot()["effects"],[])

    def test_crash_before_commit_does_not_leave_effect(self):
        self.lab.ingest("one","library-tour")
        def interrupted(*_):
            raise RuntimeError("simulated abort")
        with self.assertRaises(RuntimeError):
            self.lab.step(interrupted)
        self.assertEqual(self.lab.snapshot()["effects"],[])
        self.assertEqual(self.lab.step()["attempt"],1)

    def test_delayed_retry_does_not_block_new_event(self):
        self.lab.ingest("one","library-tour")
        self.lab.step(lambda *_: True,now=100)
        self.lab.ingest("two","open-lab")
        self.assertEqual(self.lab.step(now=100)["event_id"],"two")
        self.assertEqual(self.lab.next_due(),105)
        self.assertIsNone(self.lab.step(now=104))
        self.assertEqual(self.lab.step(now=105)["status"],"done")
        for invalid in (-1,1.5,True,1 << 63):
            with self.assertRaises(ValueError):
                self.lab.step(now=invalid)

    def test_previous_database_is_upgraded(self):
        old_path=self.path.with_name("old.sqlite")
        with sqlite3.connect(old_path) as old:
            old.executescript("""
                CREATE TABLE events(event_id TEXT PRIMARY KEY NOT NULL,topic TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,status TEXT NOT NULL DEFAULT 'pending');
                INSERT INTO events VALUES ('old','club-fair',1,'pending');
            """)
        old.close()
        migrated=Lab(old_path)
        self.addCleanup(migrated.close)
        self.assertEqual(migrated.next_due(),0)
        self.assertEqual(migrated.step()["attempt"],2)
        self.assertEqual(len(migrated.snapshot()["effects"]),1)

    def test_clock_boundary_persisted_retry_remains_reachable(self):
        maximum = (1 << 63) - 1
        self.lab.ingest("edge-a", "library-tour")
        first = self.lab.step(lambda *_: True, now=maximum - 13)
        self.assertEqual(first["next_due"], maximum - 8)
        second = self.lab.step(lambda *_: True, now=maximum - 8)
        self.assertEqual(second["next_due"], maximum)
        checkpoint = self.lab.snapshot()
        self.lab.close()
        self.lab = Lab(self.path)
        self.assertEqual(self.lab.snapshot(), checkpoint)
        self.assertIsNone(self.lab.step(now=maximum - 1))
        terminal = self.lab.step(lambda *_: True, now=maximum)
        self.assertEqual((terminal["attempt"], terminal["status"], terminal["next_due"]), (3, "dead", None))
        self.assertEqual(self.lab.snapshot()["effects"], [])
        self.assertIsNone(self.lab.next_due())
        self.lab.ingest("edge-b", "open-lab")
        self.assertEqual(self.lab.step(now=maximum)["status"], "done")
        self.assertEqual(self.lab.snapshot()["effects"], [{"event_id":"edge-b", "topic":"open-lab"}])

    def test_clock_overflow_rejects_retry_without_committing_attempt(self):
        maximum = (1 << 63) - 1
        self.lab.ingest("overflow-a", "club-fair")
        self.lab.step(lambda *_: True, now=maximum - 8)
        due = self.lab.next_due()
        self.assertEqual(due, maximum - 3)
        before = self.lab.snapshot()
        with self.assertRaisesRegex(ClockRangeError, "step rolled back"):
            self.lab.step(lambda *_: True, now=due)
        self.assertEqual(self.lab.snapshot(), before)
        self.assertEqual(self.lab.next_due(), due)
        self.assertFalse(self.lab.db.in_transaction)
        self.lab.close()
        self.lab = Lab(self.path)
        self.assertEqual(self.lab.snapshot(), before)
        self.assertEqual(self.lab.step(now=due)["attempt"], 2)
        self.assertEqual(self.lab.snapshot()["effects"], [{"event_id":"overflow-a", "topic":"club-fair"}])

    def test_demo_command_and_replay(self):
        script = Path(__file__).with_name("event_lab.py")
        def run():
            return json.loads(subprocess.check_output([sys.executable,script,self.path],text=True))
        first = run()
        self.assertEqual(first["ingest"],["inserted","inserted","duplicate","inserted","duplicate"])
        self.assertEqual([(row["status"],row["attempts"]) for row in first["events"]],
                         [("done",1),("done",2),("dead",3)])
        self.assertEqual(len(first["effects"]),2)
        self.assertEqual([step["now"] for step in first["steps"]],[0,0,0,5,5,13])
        self.assertEqual([step["next_due"] for step in first["steps"]],[None,5,5,None,13,None])
        again = run()
        self.assertEqual(again["ingest"],["duplicate"]*5)
        self.assertEqual(again["steps"],[])
        self.assertEqual(again["effects"],first["effects"])

    def test_load_replay_cli_exact_counts_and_fresh_database_guard(self):
        script = Path(__file__).with_name("event_lab.py")
        cmd = [sys.executable,script,self.path,"--load-replay","40"]
        report = json.loads(subprocess.check_output(cmd,text=True))
        self.assertEqual(report["initial_ingest"],{"inserted":40,"duplicate":40,"conflict":8})
        self.assertEqual(report["replay_ingest"],{"inserted":0,"duplicate":80,"conflict":8})
        self.assertEqual((report["done"],report["dead"],report["effects"],report["attempts"]),(30,10,30,90))
        self.assertEqual(report["replay_attempts"],0)
        self.assertFalse(report["replay_changed_state"])
        self.assertEqual(len(self.lab.snapshot()["effects"]),30)
        before = self.lab.snapshot()
        second = subprocess.run(cmd,capture_output=True,text=True,check=False)
        self.assertEqual(second.returncode,2)
        self.assertIn("requires a fresh database",second.stderr)
        self.assertEqual(self.lab.snapshot(),before)
        invalid = subprocess.run(cmd[:-1]+["0"],capture_output=True,text=True,check=False)
        self.assertEqual(invalid.returncode,2)

    def test_recovery_checkpoint_and_comparison(self):
        result = recovery_replay(self.path)
        self.assertEqual(result["checkpoint"]["effects"],[{"event_id":"recover-a","topic":"library-tour"}])
        self.assertEqual([(e["status"],e["attempts"],e["due_at"]) for e in result["checkpoint"]["events"]],
                         [("done",1,0),("pending",1,5),("pending",1,5)])
        self.assertEqual(self.lab.snapshot(),{key:result[key] for key in ("effects","events")})
        with self.assertRaisesRegex(ReplayInvariantError,"fresh database"):
            recovery_replay(self.path)

    def test_recovery_cli_reopens_and_finishes_due_work(self):
        script = Path(__file__).with_name("event_lab.py")
        cmd = [sys.executable,script,self.path,"--recovery-replay"]
        result = json.loads(subprocess.check_output(cmd,text=True))
        self.assertEqual(result["next_due_after_reopen"],5)
        self.assertEqual([(s["event_id"],s["now"],s["attempt"],s["status"]) for s in result["steps_after_reopen"]],
                         [("recover-b",5,2,"done"),("recover-c",5,2,"pending"),("recover-c",13,3,"dead")])
        self.assertTrue(result["matches_uninterrupted"])
        self.assertEqual(len(result["effects"]),2)
        incompatible = subprocess.run(cmd+["--load-replay","40"],capture_output=True,text=True)
        self.assertEqual(incompatible.returncode,2)

    def test_separate_process_abort_cli_and_persistence(self):
        script = Path(__file__).with_name("event_lab.py")
        cmd = [sys.executable,script,self.path,"--process-abort-replay"]
        report = json.loads(subprocess.check_output(cmd,text=True,timeout=15))
        self.assertEqual(report["child_exit"],77)
        self.assertEqual(report["snapshot_after_abort"],{"effects":[],"events":[
            {"event_id":"abort-a","status":"pending","attempts":0,"due_at":0}]})
        self.assertEqual((report["completed"]["attempt"],report["completed"]["status"]),(1,"done"))
        self.assertTrue(report["duplicate_replay_unchanged"])
        self.assertEqual(self.lab.snapshot(),{k:report[k] for k in ("events","effects")})
        self.assertEqual(len(report["effects"]),1)
        with self.assertRaisesRegex(ReplayInvariantError,"fresh database"):
            process_abort_replay(self.path)
        self.assertEqual(self.lab.snapshot(),{k:report[k] for k in ("events","effects")})

    def test_concurrent_two_worker_drain_and_fresh_guard(self):
        script = Path(__file__).with_name("event_lab.py")
        cmd = [sys.executable, script, self.path, "--concurrent-replay"]
        report = json.loads(subprocess.check_output(cmd, text=True, timeout=30))
        self.assertEqual(report["attempts_by_tick"], {"0":20,"4":0,"5":15,"12":0,"13":10})
        self.assertEqual((report["workers"], report["unique_events"], report["attempts"],
                          report["done"], report["dead"], report["effects"]), (2,20,45,15,5,15))
        self.assertTrue(report["matches_frozen_trace"])
        self.assertFalse(report["replay_changed_state"])
        self.assertEqual(report["replay_attempts"], 0)
        before = self.lab.snapshot()
        self.assertEqual(len(before["effects"]), 15)
        rejected = subprocess.run(cmd, text=True, capture_output=True, timeout=30)
        self.assertEqual(rejected.returncode, 2)
        self.assertIn("fresh database", rejected.stderr)
        self.assertEqual(self.lab.snapshot(), before)
        other = self.path.with_name("second.sqlite")
        cmd[2] = other
        self.assertEqual(report, json.loads(subprocess.check_output(cmd, text=True, timeout=30)))


if __name__ == "__main__":
    unittest.main()
