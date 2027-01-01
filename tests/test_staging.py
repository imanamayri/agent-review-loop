import tempfile
import unittest
from pathlib import Path

from duoloop import LoopError
from staging import DEMO_OLD, DEMO_PATCH, demo, digest, stage_reviewed_patch


class StageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "minutes.py").write_text(DEMO_OLD)
        (self.root / "untouched.py").write_text("answer = 7\n")

    def tearDown(self):
        self.assertEqual((self.root / "minutes.py").read_text(), DEMO_OLD)
        self.assertEqual((self.root / "untouched.py").read_text(), "answer = 7\n")
        self.tmp.cleanup()

    def stage(self, patch=DEMO_PATCH, selected=("minutes.py",), approved=None):
        return stage_reviewed_patch(self.root, list(selected), patch,
                                    approved if approved is not None else digest(patch.encode()))

    def test_demo(self):
        result = demo()
        self.assertEqual(result["status"], "STAGED_OFFLINE")
        self.assertEqual(result["models_called"], 0)
        self.assertFalse(result["project_changes"])
        self.assertFalse(result["runtime_tests_run"])

    def test_valid_patch(self):
        r = self.stage(selected=("minutes.py", "untouched.py"))
        self.assertEqual(r["changed_files"], ["minutes.py"])
        self.assertEqual(r["staged_hashes"]["minutes.py"],
                         digest(DEMO_OLD.replace("* 6", "* 60").encode()))
        self.assertEqual(r["checks"], [{"file": "minutes.py", "check": "python_syntax",
                                       "passed": True}])
        self.assertTrue(r["human_approval_required_to_apply"])

    def test_wrong_approval(self):
        with self.assertRaises(LoopError):
            self.stage(approved="0" * 64)

    def test_missing_approval(self):
        with self.assertRaises(LoopError):
            self.stage(approved="")

    def test_unselected_file(self):
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH.replace("minutes.py", "untouched.py"))

    def test_traversal(self):
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH.replace("minutes.py", "../minutes.py"))

    def test_selected_traversal(self):
        with self.assertRaises(LoopError):
            self.stage(selected=("../minutes.py",))

    def test_symlink(self):
        (self.root / "link.py").symlink_to(self.root / "minutes.py")
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH.replace("minutes.py", "link.py"), selected=("link.py",))

    def test_create(self):
        patch = ("diff --git a/new.py b/new.py\nnew file mode 100644\n"
                 "--- /dev/null\n+++ b/new.py\n@@ -0,0 +1 @@\n+x = 1\n")
        with self.assertRaises(LoopError):
            self.stage(patch=patch)

    def test_mode_change(self):
        patch = DEMO_PATCH.replace("--- a/", "old mode 100644\nnew mode 100755\n--- a/")
        with self.assertRaises(LoopError):
            self.stage(patch=patch)

    def test_secret(self):
        patch = DEMO_PATCH.replace("return minutes * 60", 'return "sk-' + "A" * 25 + '"')
        with self.assertRaises(LoopError):
            self.stage(patch=patch)

    def test_bad_diff_context(self):
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH.replace("-    return minutes * 6", "-    return minutes * 7"))

    def test_bad_python(self):
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH.replace("+    return minutes * 60", "+    return ("))

    def test_duplicate_path(self):
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH + DEMO_PATCH)

    def test_noop(self):
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH.replace("+    return minutes * 60", "+    return minutes * 6"))

    def test_non_git_header(self):
        with self.assertRaises(LoopError):
            self.stage(patch=DEMO_PATCH.split("\n", 1)[1])


if __name__ == "__main__":
    unittest.main()
