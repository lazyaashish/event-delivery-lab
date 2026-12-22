import json
from pathlib import Path
import subprocess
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
        self.assertEqual(self.lab.step(lambda *_: True)["attempt"],2)
        self.assertEqual(self.lab.step(lambda *_: True)["status"],"dead")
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

    def test_demo_command_and_replay(self):
        script = Path(__file__).with_name("event_lab.py")
        def run():
            return json.loads(subprocess.check_output([sys.executable,script,self.path],text=True))
        first = run()
        self.assertEqual(first["ingest"],["inserted","inserted","duplicate","inserted","duplicate"])
        self.assertEqual([(row["status"],row["attempts"]) for row in first["events"]],
                         [("done",1),("done",2),("dead",3)])
        self.assertEqual(len(first["effects"]),2)
        again = run()
        self.assertEqual(again["ingest"],["duplicate"]*5)
        self.assertEqual(again["steps"],[])
        self.assertEqual(again["effects"],first["effects"])


if __name__ == "__main__":
    unittest.main()
