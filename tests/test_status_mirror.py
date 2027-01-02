import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from duoloop import LoopError,demo_runner
from queue_runner import prepare,authorize,choose,MANIFEST,STATE,STOP
from job_runner import STATUS
from scheduler import tick_with_heartbeat
from status_mirror import configure,mirror,projection,OUTPUT

class StatusMirrorTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.root=Path(self.temp.name)
        self.project=self.root/"project"
        self.project.mkdir()
        (self.project/"one.py").write_text("def one(): return 1\n")
        self.queue=self.root/"queue"
        self.destination=self.root/"destination"
        self.destination.mkdir()
        prepare(self.queue,self.project,"pilot-001","Private task text never exported",["one.py"],"codex",2)
        raw=(self.queue/MANIFEST).read_bytes()
        authorize(self.queue,get_answer=lambda _: "ENABLE "+hashlib.sha256(raw).hexdigest()[:12],interactive=True)
        choose(self.queue,run=True,runner=demo_runner)
    def tearDown(self):
        self.temp.cleanup()
    def test_only_redacted_status(self):
        result=configure(self.queue,self.destination)
        self.assertEqual(result["status"],"PROJECTED")
        raw=(self.destination/OUTPUT).read_text()
        self.assertNotIn("Private task",raw)
        self.assertNotIn("one.py",raw)
        self.assertNotIn(str(self.project),raw)
        record=json.loads(raw)
        self.assertEqual(record["jobs"][0]["id"],"pilot-001")
        self.assertEqual(record["model_calls_started_total"],2)
        self.assertEqual(mirror(self.queue)["status"],"UNCHANGED")
    def test_update_after_new_heartbeat(self):
        configure(self.queue,self.destination)
        (self.queue/STOP).touch()
        tick_with_heartbeat(self.queue,self.fail)
        data=json.loads((self.destination/OUTPUT).read_text())
        self.assertEqual(data["scheduler"]["status"],"PAUSED")
    def test_never_overwrite_unrelated_file(self):
        (self.destination/OUTPUT).write_text("unrelated")
        with self.assertRaises(LoopError): configure(self.queue,self.destination)
        self.assertEqual((self.destination/OUTPUT).read_text(),"unrelated")
    def test_external_change_does_not_get_overwritten(self):
        configure(self.queue,self.destination)
        (self.destination/OUTPUT).write_text("external change")
        with self.assertRaises(LoopError): mirror(self.queue)
        self.assertEqual((self.destination/OUTPUT).read_text(),"external change")
    def test_removed_file_not_recreated(self):
        configure(self.queue,self.destination)
        (self.destination/OUTPUT).unlink()
        with self.assertRaises(LoopError): mirror(self.queue)
        self.assertFalse((self.destination/OUTPUT).exists())
    def test_project_not_destination(self):
        with self.assertRaises(LoopError): configure(self.queue,self.project)
    def test_unexpected_status_field_never_copied(self):
        path=self.queue/STATE/STATUS
        data=json.loads(path.read_text())
        data["jobs"][0]["unexpected"]="private source"
        path.write_text(json.dumps(data))
        with self.assertRaises(LoopError): configure(self.queue,self.destination)
        self.assertFalse((self.destination/OUTPUT).exists())
    def test_preconfigure_empty_queue_then_sync_with_real_state(self):
        q=self.root/"new_queue"
        prepare(q,self.project,"new","Private task text never exported",["one.py"],"codex",2)
        configure(q,self.destination)
        self.assertEqual(json.loads((self.destination/OUTPUT).read_text())["jobs"],[])
        raw=(q/MANIFEST).read_bytes()
        authorize(q,get_answer=lambda _: "ENABLE "+hashlib.sha256(raw).hexdigest()[:12],interactive=True)
        choose(q,run=True,runner=demo_runner)
        self.assertEqual(mirror(q)["status"],"PROJECTED")
        self.assertEqual(json.loads((self.destination/OUTPUT).read_text())["jobs"][0]["id"],"new")
        # A completed ledger cannot be replaced by an empty status if removed.
        (q/STATE).rename(q/"archived-state")
        with self.assertRaises(LoopError):mirror(q)
        self.assertEqual(json.loads((self.destination/OUTPUT).read_text())["jobs"][0]["id"],"new")
