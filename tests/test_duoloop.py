import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import duoloop as d

ROOT = Path(__file__).resolve().parents[1]


def cli(*args):
    return subprocess.run([sys.executable, str(ROOT / "duoloop.py"), *args],
                          capture_output=True, text=True, timeout=10)


class LoopTests(unittest.TestCase):
    def test_demo_entrypoint(self):
        result = cli("--demo")
        self.assertEqual(result.returncode, 0)
        data = json.loads(result.stdout)
        self.assertEqual(data["status"], "REVIEWED")
        self.assertEqual(data["models_called"], 0)
        self.assertFalse(data["project_changes"])

    def test_default_dry_run(self):
        result = cli("Make a plan")
        self.assertEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["max_model_calls"], 4)

    def test_limit_flags(self):
        self.assertNotEqual(cli("Task", "--rounds", "4").returncode, 0)

    def test_revision_and_approval(self):
        replies = iter([
            {"proposal": "draft"},
            {"verdict": "REVISE", "findings": ["Add tests"]},
            {"proposal": "draft, tests"},
            {"verdict": "APPROVED", "findings": []},
        ])
        calls = []

        def fake(agent, prompt, schema):
            calls.append((agent, prompt))
            return next(replies)

        result = d.run_loop("Task", "plan", [], 2, fake)
        self.assertEqual(result["status"], "REVIEWED")
        self.assertEqual(result["models_called"], 4)
        self.assertIn("Add tests", calls[2][1])
        self.assertEqual([x[0] for x in calls], ["claude", "codex", "claude", "codex"])

    def test_reverse_roles_and_cap(self):
        def fake(agent, prompt, schema):
            return ({"proposal": "draft"} if schema is d.PROPOSAL_SCHEMA
                    else {"verdict": "REVISE", "findings": ["not ready"]})
        result = d.run_loop("Task", "patch", [], 2, fake, "codex")
        self.assertEqual(result["status"], "ROUND_LIMIT")
        self.assertEqual(result["history"][0]["reviewer"], "claude")
        self.assertEqual(result["models_called"], 4)
        self.assertTrue(result["human_approval_required"])

    def test_blocked_stops_immediately(self):
        def fake(agent, prompt, schema):
            return ({"proposal": "draft"} if schema is d.PROPOSAL_SCHEMA
                    else {"verdict": "BLOCKED", "findings": ["missing context"]})
        self.assertEqual(d.run_loop("Task", "plan", [], 3, fake)["models_called"], 2)

    def test_invalid_or_contradictory_review_fails(self):
        with self.assertRaises(d.LoopError):
            d.checked_json('{"verdict":"APPROVED","findings":["fix"]}', d.REVIEW_SCHEMA)
        with self.assertRaises(d.LoopError):
            d.checked_json("approve please", d.REVIEW_SCHEMA)
        with self.assertRaises(d.LoopError):
            d.checked_json('{"verdict":"BLOCKED","findings":[]}', d.REVIEW_SCHEMA)

    def test_untrusted_text_never_executed(self):
        def fake(agent, prompt, schema):
            return ({"proposal": "shell: touch bad_file"} if schema is d.PROPOSAL_SCHEMA
                    else {"verdict": "APPROVED", "findings": []})
        result = d.run_loop("Task", "plan", [], 1, fake)
        self.assertFalse(result["project_changes"])
        self.assertFalse((ROOT / "bad_file").exists())

    def test_context_is_explicit_and_bounded(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app.py").write_text("print('hello')")
            (root / ".env").write_text("secret")
            (root / "large.txt").write_text("x" * (d.MAX_CONTEXT_BYTES + 1))
            (root / "link").symlink_to(root / "app.py")
            self.assertEqual(d.private_context(root, ["app.py"])[0]["path"], "app.py")
            for bad in [".env", "large.txt", "link", "../outside", "/etc/passwd"]:
                with self.subTest(bad=bad), self.assertRaises(d.LoopError):
                    d.private_context(root, [bad])

    def test_secrets_and_duplicates_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "text.txt").write_text("api_key=abcdefghijklmno")
            with self.assertRaises(d.LoopError):
                d.private_context(root, ["text.txt"])
            (root / "text.txt").write_text("normal text")
            with self.assertRaises(d.LoopError):
                d.private_context(root, ["text.txt", "text.txt"])

    def test_minimal_env_and_flags(self):
        with patch.dict(os.environ, {"PATH": "/bin", "OPENAI_API_KEY": "fake",
                                     "ANTHROPIC_API_KEY": "fake", "GH_TOKEN": "fake"}, clear=True):
            self.assertEqual(d.minimal_env(), {"PATH": "/bin"})
        c = d.make_command("codex", "/bin/codex", Path("/tmp/demo"))
        for flag in ["read-only", "--ignore-user-config", "shell_tool", "hooks", "apps", "plugins",
                     'forced_login_method="chatgpt"', "mcp_servers={}"]:
            self.assertIn(flag, c)
        a = d.make_command("claude", "/bin/claude", Path("/tmp/demo"))
        for flag in ["--restricted", "--safe-mode", "--strict-mcp-config", "--tools", "*", "dontAsk"]:
            self.assertIn(flag, a)
        self.assertNotIn("--dangerously-skip-permissions", a)


if __name__ == "__main__":
    unittest.main()
