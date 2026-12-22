import json
from pathlib import Path
import subprocess
import sqlite3
import sys
import tempfile
import unittest

from event_lab import Conflict, Lab


class LabTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory)/"synthetic.sqlite"
        self.lab = Lab(self.path)
        self.addCleanup(lambda: self.lab.close())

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


if __name__ == "__main__":
    unittest.main()
