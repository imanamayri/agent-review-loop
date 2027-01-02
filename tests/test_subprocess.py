"""Integration tests with synthetic CLI executables only; never contact providers."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import duoloop

ROOT = Path(__file__).resolve().parents[1]
# Python startup on older macOS hardware can take several seconds.
# These are test harness allowances; live timeouts and the explicit
# timeout/no-retry test are deliberately unchanged.
FAKE_STARTUP_TIMEOUT = 30
ENTRYPOINT_TIMEOUT = 90
FAKE = '''
import json, os, sys
from pathlib import Path
if any(k in os.environ for k in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GH_TOKEN")):
    raise SystemExit(4)
prompt = sys.stdin.read()
if not prompt or Path.cwd().name == "project":
    raise SystemExit(7)
if Path(sys.argv[0]).name == "claude":
    assert "--restricted" in sys.argv and "--strict-mcp-config" in sys.argv
    print(json.dumps({"subtype": "success", "is_error": False,
                      "result": json.dumps({"proposal": "Synthetic plan only"})}))
else:
    assert "read-only" in sys.argv and 'forced_login_method="chatgpt"' in sys.argv
    out = sys.argv[sys.argv.index("--output-last-message") + 1]
    Path(out).write_text(json.dumps({"verdict": "APPROVED", "findings": []}))
'''


@unittest.skipUnless(os.name == "posix", "Live adapter supports POSIX only")
class SubprocessTests(unittest.TestCase):
    def make_executable(self, directory, name, script):
        p = Path(directory) / name
        p.write_text("#!" + sys.executable + "\n" + script)
        p.chmod(0o700)

    def test_entrypoint_with_fake_clis(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.make_executable(tmp, "claude", FAKE)
            self.make_executable(tmp, "codex", FAKE)
            project = Path(tmp) / "project"
            project.mkdir()
            env = {"PATH": tmp, "HOME": tmp, "OPENAI_API_KEY": "synthetic",
                   "ANTHROPIC_API_KEY": "synthetic", "GH_TOKEN": "synthetic"}
            r = subprocess.run([sys.executable, str(ROOT / "duoloop.py"),
                                "--live", "--project", str(project), "Synthetic task"],
                               env=env, capture_output=True, text=True, timeout=ENTRYPOINT_TIMEOUT)
            self.assertEqual(r.returncode, 0, r.stderr)
            data = json.loads(r.stdout)
            self.assertEqual(data["status"], "REVIEWED")
            self.assertEqual(data["models_called"], 2)
            self.assertFalse(data["project_changes"])
            self.assertEqual(list(project.iterdir()), [])

    def test_timeout_and_no_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.make_executable(tmp, "claude", "import time; time.sleep(20)")
            self.make_executable(tmp, "codex", "raise SystemExit(5)")
            with patch.dict(os.environ, {"PATH": tmp, "HOME": tmp}, clear=True):
                runner = duoloop.LiveRunner(0.1)
                with self.assertRaisesRegex(duoloop.LoopError, "timed out"):
                    runner("claude", "test", duoloop.PROPOSAL_SCHEMA)

    def test_nonzero_and_duplicate_json_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.make_executable(tmp, "claude", "raise SystemExit(5)")
            self.make_executable(tmp, "codex", FAKE)
            with patch.dict(os.environ, {"PATH": tmp, "HOME": tmp}, clear=True):
                runner = duoloop.LiveRunner(FAKE_STARTUP_TIMEOUT)
                with self.assertRaisesRegex(duoloop.LoopError, "status 5"):
                    runner("claude", "test", duoloop.PROPOSAL_SCHEMA)
        with self.assertRaises(duoloop.LoopError):
            duoloop.checked_json('{"verdict":"BLOCKED","verdict":"APPROVED","findings":[]}',
                                 duoloop.REVIEW_SCHEMA)


if __name__ == "__main__":
    unittest.main()

