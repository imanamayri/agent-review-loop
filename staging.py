#!/usr/bin/env python3
"""Experimental, offline reviewed-patch staging. Only the synthetic demo is exposed.

The staging API writes only copies in a disposable directory. It does not run
project code, tests, hooks or model calls, and cannot publish or apply a patch
to the source checkout. A matching digest binds human approval to patch bytes;
the digest alone is not evidence that a person actually approved anything.
"""
import ast
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import tempfile
from pathlib import Path

from duoloop import LoopError, MAX_OUTPUT, SENSITIVE_TEXT, private_context


MAX_PATCH = 32000
PATH_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_./-]*\Z")
HASH_RE = re.compile(r"[a-f0-9]{64}\Z")


def digest(blob):
    return hashlib.sha256(blob).hexdigest()


def _validate_headers(patch, selected):
    """Conservative subset of git unified diffs: existing regular text only."""
    seen = set()
    current = None
    pair = 0
    for line in patch.splitlines():
        if line.startswith("diff --git "):
            if current is not None and pair != 2:
                raise LoopError("Incomplete file header.")
            m = re.fullmatch(r"diff --git a/(\S+) b/(\S+)", line)
            if not m or m[1] != m[2] or m[1] not in selected or m[1] in seen:
                raise LoopError("Patch path is not a unique approved existing file.")
            current, pair = m[1], 0
            seen.add(current)
        elif line.startswith("--- "):
            if current is None or pair != 0 or line != f"--- a/{current}":
                raise LoopError("Unexpected old-file header.")
            pair = 1
        elif line.startswith("+++ "):
            if pair != 1 or line != f"+++ b/{current}":
                raise LoopError("Unexpected new-file header.")
            pair = 2
        elif line.startswith(("new file mode ", "deleted file mode ", "old mode ",
                              "new mode ", "rename ", "copy ", "GIT binary patch",
                              "Binary files ")):
            raise LoopError("File creation, deletion, rename, mode and binary changes refused.")
    if not seen or pair != 2:
        raise LoopError("Expected complete git patch headers.")
    return seen


def _git(scratch, args, patch_path):
    exe = shutil.which("git")
    if not exe:
        raise LoopError("Git is required for offline patch staging.")
    env = {"PATH": os.environ.get("PATH", ""), "HOME": str(scratch.parent),
           "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
           "GIT_CONFIG_SYSTEM": os.devnull, "GIT_TERMINAL_PROMPT": "0",
           "LC_ALL": "C"}
    try:
        result = subprocess.run(
            [exe, "-C", str(scratch), "-c", "core.hooksPath=" + os.devnull,
             "apply", "--no-index", *args, str(patch_path)],
            capture_output=True, env=env, timeout=15, check=False,
        )
    except subprocess.TimeoutExpired as e:
        raise LoopError("Offline patch validation timed out.") from e
    if result.returncode or len(result.stdout) > MAX_OUTPUT or len(result.stderr) > MAX_OUTPUT:
        raise LoopError("Git rejected the patch or exceeded validation limits.")
    return result.stdout


def syntax_check_node(name, content):
    """Fixed parser commands only; never import/evaluate candidate source."""
    suffix = Path(name).suffix
    check = "typescript_syntax" if suffix == ".ts" else "javascript_syntax"
    node = shutil.which("node")
    if not node:
        return {"file": name, "check": check, "passed": None, "reason": "node_unavailable"}
    env = {"PATH": os.environ.get("PATH", ""), "LC_ALL": "C"}
    try:
        version = subprocess.run([node, "--version"], capture_output=True, env=env, timeout=5, check=False)
        m = re.fullmatch(rb"v(\d+)\.(\d+)\.\d+\s*", version.stdout)
        if version.returncode or not m or (int(m[1]), int(m[2])) < ((22, 13) if suffix == ".ts" else (18, 0)):
            return {"file": name, "check": check, "passed": None, "reason": "node_version_unsupported"}
        raw = content.encode("utf-8")
        if suffix == ".ts":
            script = ('import {stripTypeScriptTypes} from "node:module"; '
                      'import {readFileSync} from "node:fs"; '
                      'process.stdout.write(stripTypeScriptTypes(readFileSync(0,"utf8")));')
            proc = subprocess.run([node, "--input-type=module", "-e", script], input=raw,
                                  capture_output=True, env=env, timeout=10, check=False)
            if proc.returncode or len(proc.stdout) > MAX_OUTPUT or len(proc.stderr) > MAX_OUTPUT:
                raise LoopError("Candidate TypeScript syntax parser rejected the source.")
            raw = proc.stdout
        proc = subprocess.run([node, "--input-type=module", "--check"], input=raw,
                              capture_output=True, env=env, timeout=10, check=False)
        if proc.returncode or len(proc.stdout) > MAX_OUTPUT or len(proc.stderr) > MAX_OUTPUT:
            raise LoopError("Candidate JavaScript syntax parser rejected the source.")
    except subprocess.TimeoutExpired as e:
        raise LoopError("Candidate syntax check timed out.") from e
    return {"file": name, "check": check, "passed": True}


def stage_reviewed_patch(project, selected, patch, approved_sha256, *, candidate_dir=None):
    """Stage an exact approved diff in scratch; never write the project.

    Without candidate_dir, callers establish exact-diff approval. With
    candidate_dir, a preapproved scope allows a private candidate artifact only;
    the digest binds reviewer bytes, not human signoff. No project execution.
    """
    if not isinstance(patch, str) or not patch or any(ord(c) < 32 and c not in "\n\t" for c in patch):
        raise LoopError("Patch must be nonempty text.")
    encoded = patch.encode("utf-8")
    if len(encoded) > MAX_PATCH or SENSITIVE_TEXT.search(patch):
        raise LoopError("Patch exceeds bounds or may contain a secret.")
    if not isinstance(approved_sha256, str) or not HASH_RE.fullmatch(approved_sha256):
        raise LoopError("Exact patch digest required after human approval.")
    if digest(encoded) != approved_sha256:
        raise LoopError("Patch differs from the approved digest.")
    if not selected or len(set(selected)) != len(selected) or not all(
        isinstance(p, str) and PATH_RE.fullmatch(p) for p in selected
    ):
        raise LoopError("Specify unique simple relative file paths.")
    original = {item["path"]: item["text"] for item in private_context(Path(project), selected)}
    changed = _validate_headers(patch, original)
    with tempfile.TemporaryDirectory(prefix="duoloop-stage-") as tmp:
        root = Path(tmp)
        work = root / "files"
        work.mkdir()
        pp = root / "approved.diff"
        pp.write_bytes(encoded)
        for path, content in original.items():
            target = work / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content.encode("utf-8"))
        original_modes = {name: stat.S_IMODE((work / name).stat().st_mode)
                          for name in original}
        raw = _git(work, ["--numstat", "-z"], pp)
        # Rename and binary records are disallowed; parse NUL-delimited paths.
        actual = set()
        for row in raw.split(b"\0"):
            if not row:
                continue
            cols = row.split(b"\t", 2)
            if len(cols) != 3 or not all(c.isdigit() for c in cols[:2]):
                raise LoopError("Unexpected patch statistics.")
            try:
                name = cols[2].decode("utf-8")
            except UnicodeError as e:
                raise LoopError("Invalid patch path.") from e
            if name in actual:
                raise LoopError("Duplicate patch path.")
            actual.add(name)
        if actual != changed:
            raise LoopError("Patch statistics disagree with reviewed headers.")
        _git(work, ["--check"], pp)
        _git(work, [], pp)
        after = {}
        checks = []
        discovered = set()
        for f in work.rglob("*"):
            if f.is_symlink() or (not f.is_dir() and not f.is_file()):
                raise LoopError("Unexpected special staged file.")
            if f.is_file():
                discovered.add(f.relative_to(work).as_posix())
        if discovered != set(original):
            raise LoopError("Patch created or deleted an unexpected file.")
        total = 0
        for name in sorted(original):
            if stat.S_IMODE((work / name).stat().st_mode) != original_modes[name]:
                raise LoopError("Patch changed a staged file mode.")
            with (work / name).open("rb") as f:
                blob = f.read(MAX_OUTPUT + 1)
            total += len(blob)
            if total > MAX_OUTPUT:
                raise LoopError("Staged output exceeds size limit.")
            try:
                after[name] = blob.decode("utf-8")
            except UnicodeError as e:
                raise LoopError("Staged file is not UTF-8.") from e
            if (after[name] != original[name]) != (name in changed):
                raise LoopError("Actual staged changes differ from approved scope.")
            if SENSITIVE_TEXT.search(after[name]):
                raise LoopError("Potential secret in staged result.")
            if name in changed and name.endswith(".py"):
                try:
                    ast.parse(after[name], filename=name)
                except SyntaxError as e:
                    raise LoopError("Staged Python failed syntax check.") from e
                checks.append({"file": name, "check": "python_syntax", "passed": True})
            elif name in changed and candidate_dir is not None and Path(name).suffix in (".mjs", ".ts"):
                checks.append(syntax_check_node(name, after[name]))
        # Re-read original selected files; concurrent user edits fail closed.
        if original != {i["path"]: i["text"] for i in private_context(Path(project), selected)}:
            raise LoopError("Original project changed during staging; stop.")
        if candidate_dir is not None:
            # This destination is supplied by the trusted local job runner, not
            # by the model. Never overwrite an earlier candidate or export into
            # the input project. The parent must already be a private directory.
            destination = Path(candidate_dir)
            parent = destination.parent.resolve(strict=True)
            pstat = parent.stat()
            source = Path(project).resolve(strict=True)
            if (destination.parent.is_symlink() or pstat.st_uid != os.getuid()
                    or stat.S_IMODE(pstat.st_mode) & 0o077
                    or parent == source or source in parent.parents or parent in source.parents):
                raise LoopError("Candidate output must stay in a private separate ledger.")
            destination = parent / destination.name
            destination.mkdir(mode=0o700, exist_ok=False)
            def write_private(target, payload):
                target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600)
                with os.fdopen(fd, "wb") as handle:
                    handle.write(payload)
            for name in sorted(changed):
                write_private(destination / "files" / name, after[name].encode("utf-8"))
            write_private(destination / "reviewed.diff", encoded)
            # Only a final private marker makes a crash-partial artifact usable.
            write_private(destination / "COMPLETE.json", json.dumps({"patch_sha256": approved_sha256,
                         "changed_files": sorted(changed)}, sort_keys=True).encode()+b"\n")
        return {
            "status": "CANDIDATE_STAGED" if candidate_dir is not None else "STAGED_OFFLINE", "approved_sha256": approved_sha256,
            "changed_files": sorted(changed), "staged_hashes": {
                name: digest(after[name].encode("utf-8")) for name in sorted(changed)
            }, "checks": checks, "project_changes": False, "runtime_tests_run": False,
            "models_called": 0, "human_approval_required_to_apply": True,
            "notice": "Private candidate only. No project code or tests executed." if candidate_dir is not None else "Disposable staging only. No project code or tests executed.",
        }


DEMO_OLD = "def minutes_to_seconds(minutes):\n    return minutes * 6\n"
DEMO_PATCH = ("diff --git a/minutes.py b/minutes.py\n"
              "--- a/minutes.py\n+++ b/minutes.py\n"
              "@@ -1,2 +1,2 @@\n def minutes_to_seconds(minutes):\n"
              "-    return minutes * 6\n+    return minutes * 60\n")


def demo():
    # Hard-coded synthetic input only. No real-project CLI entry point yet.
    with tempfile.TemporaryDirectory(prefix="duoloop-fixture-") as tmp:
        source = Path(tmp)
        (source / "minutes.py").write_text(DEMO_OLD, encoding="utf-8")
        result = stage_reviewed_patch(source, ["minutes.py"], DEMO_PATCH,
                                      digest(DEMO_PATCH.encode("utf-8")))
        if (source / "minutes.py").read_text(encoding="utf-8") != DEMO_OLD:
            raise LoopError("Original fixture changed unexpectedly.")
        result["demo"] = True
        return result


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true", required=True,
                        help="Run the fully offline synthetic staging demo.")
    parser.parse_args()
    print(json.dumps(demo(), indent=2))
