import hashlib
import json
from pathlib import Path
import plistlib
import sys
import tempfile
import unittest

from duoloop import LoopError, demo_runner, PROPOSAL_SCHEMA
from queue_runner import MANIFEST, STOP, STATE, prepare, choose, authorize
from scheduler import ARM, HEARTBEAT, arm, batch_prepare, extend_batch, tick, tick_with_heartbeat, plist
from job_runner import LEDGER
from staging import syntax_check_node
from structured_patch import compile_edits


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

    def test_patch_candidate_stages_copy_without_running(self):
        self.jobs = [dict(self.jobs[0], kind="patch")]
        self.prepare(2)
        self.authorize()
        edits = json.dumps({"edits":[{"path":"one.py","old":"return 1","new":"return 2"}]})
        patch = compile_edits([{"path":"one.py","text":"def one(): return 1\n"}], edits)
        def mock(agent, prompt, schema):
            if schema is PROPOSAL_SCHEMA:
                return {"proposal": edits}
            return {"verdict": "APPROVED", "findings": []}
        result = tick(self.queue, mock)
        self.assertEqual(result["status"], "CANDIDATE_STAGED")
        self.assertEqual(result["model_calls_started"], 2)
        base = self.queue / STATE / "job-0.candidate"
        self.assertEqual((base / "files/one.py").read_text(), "def one(): return 2\n")
        self.assertEqual((base / "reviewed.diff").read_text(), patch)
        self.assertTrue((base / "COMPLETE.json").is_file())
        self.assertEqual((self.project / "one.py").read_text(), "def one(): return 1\n")
        self.assertEqual((base / "files/one.py").stat().st_mode & 0o777, 0o600)
        self.assertEqual(tick(self.queue, self.fail)["status"], "BATCH_COMPLETE")
        private = json.loads((self.queue / STATE / "job-0.result.json").read_text())
        self.assertFalse(private["stage"]["runtime_tests_run"])
        self.assertTrue(private["stage"]["human_approval_required_to_apply"])

    def test_patch_outside_scope_stops_without_artifact(self):
        self.jobs = [dict(self.jobs[0], kind="patch")]
        self.prepare(2)
        self.authorize()
        patch = json.dumps({"edits":[{"path":"other.py","old":"x","new":"y"}]})
        def mock(agent, prompt, schema):
            return {"proposal": patch} if schema is PROPOSAL_SCHEMA else {"verdict": "APPROVED", "findings": []}
        self.assertEqual(tick(self.queue, mock)["status"], "STOPPED_INSPECT_LEDGER")
        self.assertFalse((self.queue / STATE / "job-0.candidate").exists())
        self.assertTrue((self.queue / STOP).exists())

    def test_extend_completed_manual_queue_preserving_budget(self):
        prepare(self.queue, self.project, "earlier", "First plan", ["one.py"], "codex", 2)
        raw = (self.queue / MANIFEST).read_bytes()
        code = "ENABLE " + hashlib.sha256(raw).hexdigest()[:12]
        authorize(self.queue, get_answer=lambda _: code, interactive=True)
        self.assertEqual(choose(self.queue, run=True, runner=demo_runner)["status"], "REVIEWED")
        old = json.loads((self.queue / STATE / LEDGER).read_text())["jobs"]["earlier"]
        self.assertEqual(extend_batch(self.queue, self.jobs[:1], 4)["status"], "EXTENDED_DISABLED")
        self.assertEqual(tick(self.queue, self.fail)["status"], "NOT_ARMED")
        self.assertEqual(self.authorize()["status"], "ARMED")
        self.assertEqual(tick(self.queue, demo_runner)["status"], "REVIEWED")
        history = json.loads((self.queue / STATE / LEDGER).read_text())["jobs"]
        self.assertEqual(history["earlier"], old)
        self.assertEqual(sum(v["reservation"] for v in history.values()), 4)
        self.assertEqual(tick(self.queue, self.fail)["status"], "BATCH_COMPLETE")

    def test_extend_retains_original_cap_when_not_raised(self):
        prepare(self.queue, self.project, "earlier", "First plan", ["one.py"], "codex", 2)
        raw = (self.queue / MANIFEST).read_bytes()
        code = "ENABLE " + hashlib.sha256(raw).hexdigest()[:12]
        authorize(self.queue, get_answer=lambda _: code, interactive=True)
        choose(self.queue, run=True, runner=demo_runner)
        extend_batch(self.queue, self.jobs[:1], 2)
        self.authorize()
        self.assertEqual(tick(self.queue, self.fail)["status"], "WAIT_DAILY_BUDGET")

    def test_node_parser_does_not_execute_candidate(self):
        check = syntax_check_node("candidate.mjs", "throw new Error('must never execute');\n")
        if check["passed"] is None:
            self.skipTest("Node parser unavailable")
        self.assertTrue(check["passed"])
        with self.assertRaises(LoopError):
            syntax_check_node("candidate.mjs", "const = ;")

    def test_typescript_parser(self):
        check = syntax_check_node("candidate.ts", "const x: number = 1; throw new Error('do not run');")
        if check["passed"] is None:
            self.skipTest("Node 24 parser unavailable")
        self.assertTrue(check["passed"])
        with self.assertRaises(LoopError):
            syntax_check_node("candidate.ts", "const x: number = ;")

    def test_two_round_patch_approved_reservation_and_revision(self):
        self.jobs = [dict(self.jobs[0], kind="patch", rounds=2)]
        self.prepare(4)
        self.authorize()
        calls=[]
        def mock(agent,prompt,schema):
            calls.append(agent)
            if schema is PROPOSAL_SCHEMA:
                return {"proposal":json.dumps({"edits":[{"path":"one.py","old":"return 1","new":"return 2" if len(calls)==1 else "return 3"}]})}
            if len(calls)==2:
                return {"verdict":"REVISE","findings":["Use 3."]}
            return {"verdict":"APPROVED","findings":[]}
        result=tick(self.queue,mock)
        self.assertEqual(result["status"],"CANDIDATE_STAGED")
        self.assertEqual(result["model_calls_started"],4)
        self.assertEqual(calls,["codex","claude","codex","claude"])
        rec=json.loads((self.queue/STATE/LEDGER).read_text())["jobs"]["job-0"]
        self.assertEqual(rec["reservation"],4)
        self.assertEqual((self.queue/STATE/"job-0.candidate"/"files/one.py").read_text(),"def one(): return 3\n")
        self.assertEqual(tick(self.queue,self.fail)["status"],"BATCH_COMPLETE")

    def test_two_round_patch_rejects_insufficient_cap(self):
        self.jobs = [dict(self.jobs[0], kind="patch", rounds=2)]
        with self.assertRaises(LoopError):
            self.prepare(2)

    def test_batch_total_over_six_rejected(self):
        self.jobs = [dict(j, kind="patch", rounds=2) for j in self.jobs]
        with self.assertRaises(LoopError):
            self.prepare(6)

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
