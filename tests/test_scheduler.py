import hashlib
import json
from pathlib import Path
import plistlib
import sys
import tempfile
import unittest

from duoloop import LoopError, demo_runner
from queue_runner import MANIFEST, STOP, STATE
from scheduler import ARM, HEARTBEAT, arm, batch_prepare, tick, tick_with_heartbeat, plist
from job_runner import LEDGER


class SchedulerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.project = self.root / "project"
        self.project.mkdir()
        (self.project / "one.py").write_text("def one(): return 1\n")
        self.queue = self.root / "queue"
        self.jobs = [{"id": f"job-{n}", "task": f"Review sample {n}", "context": ["one.py"], "planner": "codex"} for n in range(2)]

    def tearDown(self):
        self.tmp.cleanup()

    def prepare(self, cap=4):
        return batch_prepare(self.queue, self.project, self.jobs, cap)

    def authorize(self, hours=24):
        raw = (self.queue / MANIFEST).read_bytes()
        code = "ARM " + hashlib.sha256(raw + str(hours).encode()).hexdigest()[:12]
        return arm(self.queue, hours, get_answer=lambda _: code, interactive=True)

    def test_not_armed_no_calls(self):
        self.prepare()
        self.assertEqual(tick(self.queue, self.fail)["status"], "NOT_ARMED")
        self.assertFalse((self.queue / STATE).exists())

    def test_unarmed_tick_heartbeat_is_redacted(self):
        self.queue.mkdir(mode=0o700)
        self.assertEqual(tick_with_heartbeat(self.queue, self.fail)["status"], "NOT_ARMED")
        record = json.loads((self.queue / HEARTBEAT).read_text())
        self.assertEqual(record["model_calls_started"], 0)
        self.assertEqual(set(record), {"status", "model_calls_started", "project_changes", "checked_at"})
        self.assertFalse((self.queue / STATE).exists())

    def test_cancel_no_schedule_and_no_edits(self):
        self.prepare()
        before = (self.queue / MANIFEST).read_bytes()
        self.assertEqual(arm(self.queue, get_answer=lambda _: "", interactive=True)["status"], "CANCELLED")
        self.assertEqual((self.queue / MANIFEST).read_bytes(), before)
        self.assertFalse((self.queue / ARM).exists())
        with self.assertRaises(LoopError):
            arm(self.queue, interactive=False)

    def test_batch_runs_once_each_then_complete(self):
        self.prepare()
        self.assertEqual(self.authorize()["status"], "ARMED")
        calls = []
        def mock(agent, prompt, schema):
            calls.append(agent)
            return demo_runner(agent, prompt, schema)
        self.assertEqual(tick(self.queue, mock)["status"], "REVIEWED")
        self.assertEqual(tick(self.queue, mock)["status"], "REVIEWED")
        self.assertEqual(tick(self.queue, self.fail)["status"], "BATCH_COMPLETE")
        self.assertEqual(calls, ["codex", "claude", "codex", "claude"])
        self.assertEqual((self.project / "one.py").read_text(), "def one(): return 1\n")

    def test_wait_daily_budget(self):
        self.prepare(2)
        self.authorize()
        self.assertEqual(tick(self.queue, demo_runner)["status"], "REVIEWED")
        self.assertEqual(tick(self.queue, self.fail)["status"], "WAIT_DAILY_BUDGET")
        self.assertFalse((self.queue / STOP).exists())

    def test_changes_after_arm_fail_closed(self):
        self.prepare()
        self.authorize()
        p = self.queue / MANIFEST
        data = json.loads(p.read_bytes())
        data["jobs"][1]["task"] = "Different task"
        p.write_text(json.dumps(data))
        self.assertEqual(tick(self.queue, self.fail)["status"], "STOPPED_INSPECT_LEDGER")
        self.assertTrue((self.queue / STOP).exists())

    def test_pause_no_calls(self):
        self.prepare()
        self.authorize()
        (self.queue / STOP).touch()
        self.assertEqual(tick(self.queue, self.fail)["status"], "PAUSED")

    def test_expiry_no_calls(self):
        self.prepare()
        self.authorize()
        p = self.queue / ARM
        d = json.loads(p.read_bytes())
        d["expires_at"] = "2000-01-01T00:00:00+00:00"
        p.write_text(json.dumps(d))
        self.assertEqual(tick(self.queue, self.fail)["status"], "EXPIRED")

    def test_inflight_scope_change_prevents_second_model(self):
        self.prepare()
        self.authorize()
        calls = []
        def mock(agent, prompt, schema):
            calls.append(agent)
            (self.queue / ARM).unlink()
            return demo_runner(agent, prompt, schema)
        self.assertEqual(tick(self.queue, mock)["status"], "STOPPED_INSPECT_LEDGER")
        self.assertEqual(calls, ["codex"])
        self.assertEqual(tick(self.queue, self.fail)["status"], "PAUSED")

    def test_snapshot_change_prevents_calls(self):
        self.prepare()
        self.authorize()
        (self.project / "one.py").write_text("def one(): return 2\n")
        self.assertEqual(tick(self.queue, self.fail)["status"], "STOPPED_INSPECT_LEDGER")

    def test_plist_preview_only_and_absolute_arguments(self):
        self.prepare()
        data = plistlib.loads(plist(self.queue, sys.executable, __file__, 900, "/usr/bin:/bin"))
        self.assertEqual(data["StartInterval"], 900)
        self.assertFalse(data["RunAtLoad"])
        self.assertNotIn("KeepAlive", data)
        self.assertEqual(data["ProgramArguments"][-1], "tick")
        with self.assertRaises(LoopError):
            plist(self.queue, sys.executable, __file__, 900, ":/bin")

    def test_oversized_batch_refused(self):
        with self.assertRaises(LoopError):
            batch_prepare(self.queue, self.project, self.jobs * 2)
        self.assertFalse(self.queue.exists())

    def test_recorded_failure_never_relaunches(self):
        self.prepare()
        self.authorize()
        def bad(*_):
            raise LoopError("Synthetic failure")
        self.assertEqual(tick(self.queue, bad)["status"], "STOPPED_INSPECT_LEDGER")
        self.assertEqual(tick(self.queue, self.fail)["status"], "PAUSED")
        (self.queue / STOP).unlink()
        self.assertEqual(tick(self.queue, self.fail)["status"], "NEEDS_INSPECTION")
        self.assertEqual(len(json.loads((self.queue / STATE / LEDGER).read_text())["jobs"]), 1)


if __name__ == "__main__":
    unittest.main()
