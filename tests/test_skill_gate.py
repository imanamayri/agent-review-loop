import copy
import tempfile
import unittest
from pathlib import Path

from skill_gate import GateError, decide_report, fingerprint, snapshot, SCANNER_VERSION


def report():
    return {
        "execution_successful": True,
        "analysis_completeness": {"execution_successful": True, "is_complete": True,
                                  "coverage_percent": 100.0, "status": "complete",
                                  "ledger_exceptions": [], "scope_exclusions": []},
        "risk_assessment": {"recommendation": "SAFE", "max_issue_severity": "NONE",
                            "score": 0},
        "metadata": {"skillspector_version": SCANNER_VERSION, "llm_requested": False,
                     "has_executable_scripts": False},
        "issues": [], "suppressed_count": 0, "suppressed": [],
        "components": [{"path": "SKILL.md"}],
    }


class GateTests(unittest.TestCase):
    def test_clear_is_not_install_authorization(self):
        result = decide_report(report(), {"SKILL.md"})
        self.assertEqual(result["status"], "STATIC_SCREEN_CLEAR_MANUAL_REVIEW_REQUIRED")
        self.assertFalse(result["installed"])
        self.assertFalse(result["installation_authorized"])

    def test_partial_report(self):
        r = report()
        r["analysis_completeness"]["is_complete"] = False
        with self.assertRaises(GateError):
            decide_report(r, {"SKILL.md"})

    def test_active_finding(self):
        r = report()
        r["issues"] = [{"severity": "HIGH"}]
        with self.assertRaises(GateError):
            decide_report(r, {"SKILL.md"})

    def test_suppressed_finding(self):
        r = report()
        r["suppressed_count"] = 1
        with self.assertRaises(GateError):
            decide_report(r, {"SKILL.md"})

    def test_missing_component(self):
        with self.assertRaises(GateError):
            decide_report(report(), {"SKILL.md", "hooks/run.py"})

    def test_wrong_version_and_llm_mode(self):
        for key, value in [("skillspector_version", "other"), ("llm_requested", True)]:
            r = report()
            r["metadata"][key] = value
            with self.assertRaises(GateError):
                decide_report(r, {"SKILL.md"})

    def test_recursive_report_not_proof_of_complete_plugin(self):
        r = report()
        r["multi_skill"] = True
        with self.assertRaises(GateError):
            decide_report(r, {"SKILL.md"})

    def test_scope_exclusion(self):
        r = report()
        r["analysis_completeness"]["scope_exclusions"] = ["other"]
        with self.assertRaises(GateError):
            decide_report(r, {"SKILL.md"})

    def test_snapshot_hash_binds_bytes_and_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "SKILL.md"
            p.write_text("test\n")
            first = fingerprint(snapshot(tmp))
            p.write_text("changed\n")
            self.assertNotEqual(first, fingerprint(snapshot(tmp)))

    def test_symlink_and_git_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "SKILL.md").write_text("test\n")
            (root / "link").symlink_to(root / "SKILL.md")
            with self.assertRaises(GateError):
                snapshot(root)
            (root / "link").unlink()
            (root / ".git").mkdir()
            with self.assertRaises(GateError):
                snapshot(root)

    def test_no_skill(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(GateError):
                snapshot(tmp)


if __name__ == "__main__":
    unittest.main()
