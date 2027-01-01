import json
import tempfile
import unittest
from pathlib import Path

from duoloop import LoopError, demo_runner
from job_runner import Ledger, STATUS, execute_job, parser


class JobTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.state = self.root / "private"
        self.mirror = self.root / "mirror"
        self.mirror.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def args(self, job_id="issue-79", live=False, extra=()):
        return parser().parse_args([
            "--live" if live else "--demo", "--state-dir", str(self.state),
            "--status-dir", str(self.mirror), "--job-id", job_id,
            *extra, "SYNTHETIC_TASK_TEXT_NOT_FOR_STATUS",
        ])

    def test_demo_status_redacted(self):
        r = execute_job(self.args())
        self.assertEqual(r["status"], "REVIEWED")
        status = json.loads((self.mirror / STATUS).read_text())
        self.assertEqual(status["jobs"][0]["id"], "issue-79")
        self.assertEqual(status["jobs"][0]["status"], "REVIEWED")
        self.assertNotIn("SYNTHETIC_TASK_TEXT", json.dumps(status))
        self.assertEqual(r["model_calls_started"], 0)
        self.assertFalse(r["project_changes"])

    def test_duplicate_job_never_runs(self):
        execute_job(self.args())
        calls = []
        with self.assertRaises(LoopError):
            execute_job(self.args(), runner=lambda *a: calls.append(a))
        self.assertEqual(calls, [])

    def test_live_requires_explicit_daily_cap(self):
        calls = []
        with self.assertRaises(LoopError):
            execute_job(self.args(live=True), runner=lambda *a: calls.append(a))
        self.assertEqual(calls, [])

    def test_budget_reservation_stops_second_job(self):
        args = self.args(live=True, extra=("--daily-call-budget", "2"))
        first = execute_job(args, runner=demo_runner)
        self.assertEqual(first["model_calls_started"], 2)
        calls = []
        with self.assertRaises(LoopError):
            execute_job(self.args("issue-87", True, ("--daily-call-budget", "2")),
                        runner=lambda *a: calls.append(a))
        self.assertEqual(calls, [])

    def test_running_status_visible_before_model_returns(self):
        phases = []
        def fake(agent, prompt, schema):
            current = json.loads((self.mirror / STATUS).read_text())["jobs"][0]
            self.assertEqual(current["status"], "RUNNING")
            phases.append(current["phase"])
            return demo_runner(agent, prompt, schema)
        execute_job(self.args(live=True, extra=("--daily-call-budget", "2")), runner=fake)
        self.assertEqual(phases, ["claude_call", "codex_call"])

    def test_failure_retains_reservation_and_no_retry(self):
        def fail(*_):
            raise LoopError("simulated failure")
        with self.assertRaises(LoopError):
            execute_job(self.args(live=True, extra=("--daily-call-budget", "2")), runner=fail)
        record = json.loads((self.state / "ledger.json").read_text())["jobs"]["issue-79"]
        self.assertEqual(record["status"], "FAILED")
        self.assertEqual(record["reservation"], 2)
        self.assertEqual(record["model_calls_started"], 1)

    def test_lock_prevents_parallel_worker(self):
        with Ledger(self.state):
            with self.assertRaises(LoopError):
                with Ledger(self.state):
                    self.fail("overlapping lock should not succeed")

    def test_stale_running_job_marked_interrupted(self):
        with Ledger(self.state) as ledger:
            ledger.claim("test", "digest", 2, 2)
        with Ledger(self.state) as ledger:
            self.assertEqual(ledger.data["jobs"]["test"]["status"], "INTERRUPTED")
            with self.assertRaises(LoopError):
                ledger.claim("test", "digest", 2, 4)


if __name__ == "__main__":
    unittest.main()
