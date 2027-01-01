import json
import os
from pathlib import Path
import tempfile
import unittest

from duoloop import LoopError, demo_runner, PROPOSAL_SCHEMA
from queue_runner import MANIFEST, STOP, STATE, prepare, choose, authorize
from job_runner import LEDGER, STATUS


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.project = self.root / "project"
        self.project.mkdir()
        self.source = self.project / "small.ts"
        self.source.write_text("export const v = 1;\n")
        self.queue = self.root / "queue"

    def tearDown(self):
        self.temp.cleanup()

    def init(self):
        return prepare(self.queue, self.project, "job-01", "Review this source privately",
                       ["small.ts"])

    def edit(self, fn):
        path = self.queue / MANIFEST
        data = json.loads(path.read_text())
        fn(data)
        path.write_text(json.dumps(data))

    def enable(self):
        def fn(data):
            data["enabled"] = True
            data["jobs"][0]["approved"] = True
        self.edit(fn)

    def test_prepare_disabled_and_non_overwriting(self):
        self.assertEqual(self.init()["status"], "PREPARED_DISABLED")
        manifest = self.queue / MANIFEST
        before = manifest.read_bytes()
        self.assertEqual(manifest.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            self.init()
        self.assertEqual(before, manifest.read_bytes())
        self.assertEqual(choose(self.queue)["status"], "PREVIEW_DISABLED_OR_UNAPPROVED")
        self.assertFalse((self.queue / STATE).exists())

    def test_disabled_never_calls(self):
        self.init()
        self.assertEqual(choose(self.queue, run=True, runner=self.fail)["status"], "DISABLED")

    def test_approval_required(self):
        self.init()
        self.edit(lambda d: d.update(enabled=True))
        self.assertEqual(choose(self.queue, run=True, runner=self.fail)["status"], "AWAITING_APPROVAL")

    def test_preview_ready_no_state_or_project_changes(self):
        self.init()
        self.enable()
        before = self.source.read_bytes()
        self.assertEqual(choose(self.queue)["status"], "PREVIEW_READY")
        self.assertEqual(before, self.source.read_bytes())
        self.assertFalse((self.queue / STATE).exists())

    def test_run_one_mock_and_no_replay(self):
        self.init()
        self.enable()
        agents = []
        def mock(agent, prompt, schema):
            agents.append(agent)
            self.assertIn("export const v = 1", prompt)
            return demo_runner(agent, prompt, schema)
        self.assertEqual(choose(self.queue, run=True, runner=mock)["status"], "REVIEWED")
        self.assertEqual(agents, ["claude", "codex"])
        self.assertEqual(self.source.read_text(), "export const v = 1;\n")
        self.assertEqual(choose(self.queue, run=True, runner=self.fail)["status"], "NO_NEW_JOB")
        status = (self.queue / STATE / STATUS).read_text()
        self.assertNotIn("Review this source", status)
        self.assertNotIn("small.ts", status)

    def test_changed_context_stops_before_calls(self):
        self.init()
        self.enable()
        self.source.write_text("export const v = 2;\n")
        with self.assertRaises(LoopError):
            choose(self.queue, run=True, runner=self.fail)
        self.assertFalse((self.queue / STATE).exists())

    def test_stop_marker_blocks_and_pauses(self):
        self.init()
        self.enable()
        (self.queue / STOP).touch()
        self.assertEqual(choose(self.queue, run=True, runner=self.fail)["status"], "PAUSED")

    def test_stop_during_call_prevents_second_call_and_keeps_reservation(self):
        self.init()
        self.enable()
        calls = []
        def mock(agent, prompt, schema):
            calls.append(agent)
            (self.queue / STOP).touch()
            return demo_runner(agent, prompt, schema)
        with self.assertRaises(LoopError):
            choose(self.queue, run=True, runner=mock)
        self.assertEqual(calls, ["claude"])
        rec = json.loads((self.queue / STATE / LEDGER).read_text())["jobs"]["job-01"]
        self.assertEqual(rec["reservation"], 2)
        self.assertEqual(rec["model_calls_started"], 1)
        self.assertEqual(rec["status"], "FAILED")

    def test_changed_manifest_stops_second_call(self):
        self.init()
        self.enable()
        calls = []
        def mock(agent, prompt, schema):
            calls.append(agent)
            self.edit(lambda d: d.update(enabled=False))
            return demo_runner(agent, prompt, schema)
        with self.assertRaises(LoopError):
            choose(self.queue, run=True, runner=mock)
        self.assertEqual(calls, ["claude"])

    def test_missing_approval_blocks_later_jobs(self):
        self.init()
        def fn(data):
            data["enabled"] = True
            data["jobs"].append(dict(data["jobs"][0], id="job-02", approved=True))
        self.edit(fn)
        self.assertEqual(choose(self.queue, run=True, runner=self.fail)["status"], "AWAITING_APPROVAL")

    def test_budget_limit_blocks_next_approved_job(self):
        self.init()
        self.enable()
        self.edit(lambda d: d["jobs"].append(dict(d["jobs"][0], id="job-02")))
        choose(self.queue, run=True, runner=demo_runner)
        with self.assertRaises(LoopError):
            choose(self.queue, run=True, runner=self.fail)
        self.assertNotIn("job-02", json.loads((self.queue / STATE / LEDGER).read_text())["jobs"])

    def test_manifest_symlink_or_loose_permissions_refused(self):
        self.init()
        manifest = self.queue / MANIFEST
        manifest.chmod(0o644)
        with self.assertRaises(LoopError):
            choose(self.queue, run=True, runner=self.fail)
        manifest.chmod(0o600)
        other = self.root / "other.json"
        manifest.rename(other)
        manifest.symlink_to(other)
        with self.assertRaises(OSError):
            choose(self.queue)

    def test_bad_schema_duplicate_ids_and_extra_fields_refused(self):
        self.init()
        self.edit(lambda d: d["jobs"].append(dict(d["jobs"][0])))
        with self.assertRaises(LoopError):
            choose(self.queue)
        self.edit(lambda d: (d["jobs"].pop(), d.update(unsafe_command="true")))
        with self.assertRaises(LoopError):
            choose(self.queue)

    def test_authorize_interactive_exact_challenge(self):
        import hashlib
        self.init()
        raw = (self.queue / MANIFEST).read_bytes()
        with self.assertRaises(LoopError):
            authorize(self.queue, interactive=False)
        self.assertEqual(authorize(self.queue, get_answer=lambda _: "", interactive=True)["status"], "CANCELLED")
        self.assertEqual(raw, (self.queue / MANIFEST).read_bytes())
        code = "ENABLE " + hashlib.sha256(raw).hexdigest()[:12]
        self.assertEqual(authorize(self.queue, get_answer=lambda _: code, interactive=True)["status"], "AUTHORIZED")
        self.assertEqual(choose(self.queue)["status"], "PREVIEW_READY")

    def test_authorize_refuses_changed_context(self):
        import hashlib
        self.init()
        raw = (self.queue / MANIFEST).read_bytes()
        def edit(_):
            self.source.write_text("changed")
            return "ENABLE " + hashlib.sha256(raw).hexdigest()[:12]
        with self.assertRaises(LoopError):
            authorize(self.queue, get_answer=edit, interactive=True)
        self.assertEqual(raw, (self.queue / MANIFEST).read_bytes())

    def test_queue_inside_project_refused(self):
        with self.assertRaises(LoopError):
            prepare(self.project / "queue", self.project, "foo", "Review",
                    ["small.ts"])
        self.assertFalse((self.project / "queue").exists())


if __name__ == "__main__":
    unittest.main()
