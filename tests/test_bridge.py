import copy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from bridge import approval_challenge, approve_fixture, demo_runner, prepare_fixture
from duoloop import LoopError, PROPOSAL_SCHEMA
from staging import DEMO_OLD, DEMO_PATCH


class BridgeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.project = Path(self.tmp.name)
        (self.project / "minutes.py").write_text(DEMO_OLD)
        (self.project / "not-selected.txt").write_text("UNSELECTED_FIXTURE_CANARY")

    def tearDown(self):
        self.tmp.cleanup()

    def bundle(self, **kw):
        return prepare_fixture(self.project, demo_runner, **kw)

    def test_end_to_end_and_original_unchanged(self):
        bundle = self.bundle()
        result = approve_fixture(self.project, bundle, approval_challenge(bundle))
        self.assertEqual(result["status"], "CONNECTED_FIXTURE_STAGED")
        self.assertTrue(result["fixture_expected_hash_match"])
        self.assertTrue(result["original_fixture_unchanged"])
        self.assertFalse(result["project_changes"])
        self.assertFalse(result["runtime_tests_run"])
        self.assertEqual(result["review_model_calls"], 0)
        self.assertEqual(result["staging_model_calls"], 0)
        self.assertEqual((self.project / "minutes.py").read_text(), DEMO_OLD)

    def test_reverse_direction(self):
        bundle = self.bundle(planner="claude")
        self.assertEqual(bundle["history"][0]["reviewer"], "codex")
        self.assertTrue(approve_fixture(self.project, bundle, approval_challenge(bundle))[
            "fixture_expected_hash_match"])

    def test_selected_context_and_two_calls(self):
        calls = []

        def runner(agent, prompt, schema):
            calls.append(agent)
            self.assertIn("minutes.py", prompt)
            self.assertNotIn("UNSELECTED_FIXTURE_CANARY", prompt)
            return demo_runner(agent, prompt, schema)

        bundle = prepare_fixture(self.project, runner, live=True)
        self.assertEqual(calls, ["codex", "claude"])
        self.assertEqual(bundle["model_calls"], 2)

    def test_no_approval_no_stage(self):
        bundle = self.bundle()
        with patch("bridge.stage_reviewed_patch") as staged:
            with self.assertRaises(LoopError):
                approve_fixture(self.project, bundle, "")
            staged.assert_not_called()

    def test_changed_bundle_after_approval(self):
        bundle = self.bundle()
        approved = approval_challenge(bundle)
        bundle["patch"] = bundle["patch"].replace("* 60", "* 600")
        with self.assertRaises(LoopError):
            approve_fixture(self.project, bundle, approved)

    def test_reapproved_bad_patch_still_rejected(self):
        bundle = self.bundle()
        bundle["patch"] = bundle["patch"].replace("* 60", "* 600")
        with self.assertRaises(LoopError):
            approve_fixture(self.project, bundle, approval_challenge(bundle))

    def test_stale_source(self):
        bundle = self.bundle()
        (self.project / "minutes.py").write_text("def minutes_to_seconds(x): return x\n")
        with self.assertRaises(LoopError):
            approve_fixture(self.project, bundle, approval_challenge(bundle))

    def test_bad_review_cannot_stage(self):
        bundle = self.bundle()
        bad = copy.deepcopy(bundle)
        bad["history"][0]["verdict"] = "REVISE"
        with self.assertRaises(LoopError):
            approve_fixture(self.project, bad, approval_challenge(bad))

    def test_revise_stops_at_bound(self):
        calls = []

        def runner(agent, prompt, schema):
            calls.append(agent)
            if schema is PROPOSAL_SCHEMA:
                return {"proposal": DEMO_PATCH}
            return {"verdict": "REVISE", "findings": ["Test review finding."]}

        with self.assertRaises(LoopError):
            prepare_fixture(self.project, runner)
        self.assertEqual(len(calls), 2)

    def test_extra_model_prose_rejected(self):
        def runner(agent, prompt, schema):
            if schema is PROPOSAL_SCHEMA:
                return {"proposal": "Here is the patch:\n" + DEMO_PATCH}
            return demo_runner(agent, prompt, schema)

        with self.assertRaises(LoopError):
            prepare_fixture(self.project, runner)

    def test_wrong_role_rejected(self):
        bundle = self.bundle()
        bundle["history"][0]["reviewer"] = bundle["planner"]
        with self.assertRaises(LoopError):
            approve_fixture(self.project, bundle, approval_challenge(bundle))

    def test_non_interactive_input_never_authorizes(self):
        root = Path(__file__).resolve().parents[1]
        result = subprocess.run([sys.executable, str(root / "bridge.py"), "--demo"],
                                input="STAGE anything\n", capture_output=True,
                                text=True, timeout=15)
        self.assertEqual(result.returncode, 2)
        self.assertIn("interactive terminal required", result.stderr)

    def test_prepare_only_cli(self):
        root = Path(__file__).resolve().parents[1]
        result = subprocess.run([sys.executable, str(root / "bridge.py"), "--demo",
                                 "--prepare-only"], capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0)
        self.assertIn("Prepare-only: nothing staged.", result.stdout)
        self.assertNotIn("CONNECTED_FIXTURE_STAGED", result.stdout)


if __name__ == "__main__":
    unittest.main()
