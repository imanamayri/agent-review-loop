#!/usr/bin/env python3
"""Fail-closed static pre-install screen for one local agent skill.

This never installs or executes the candidate. A clear screen still requires
manual inspection of the pinned source, hooks, permissions and dependencies.
"""
import argparse
import hashlib
import json
import os
import shutil
import stat
import subprocess
import tempfile
import time
from pathlib import Path
from duoloop import terminate

SCANNER_VERSION = "2.14.0"
MAX_FILES = 200
MAX_BYTES = 2_000_000
MAX_REPORT_BYTES = 2_000_000
MAX_PATH = 200


class GateError(Exception):
    pass


def snapshot(root):
    """Capture a small exact tree without symlinks, special files or .git state."""
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise GateError("Candidate must be a regular local directory.")
    if not (root / "SKILL.md").is_file() or (root / "SKILL.md").is_symlink():
        raise GateError("A single skill directory with SKILL.md is required.")
    files = {}
    total = 0
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root).as_posix()
        if (len(rel) > MAX_PATH or any(part in (".git", ".env", ".venv", "node_modules")
                                      for part in path.relative_to(root).parts)
                or any(ord(c) < 32 or ord(c) == 127 for c in rel)):
            raise GateError("Unsafe, oversized, or non-skill tree; use a pinned clean copy.")
        if path.is_symlink():
            raise GateError("Symlinks are refused.")
        if path.is_dir():
            continue
        if not path.is_file() or len(files) >= MAX_FILES:
            raise GateError("Special file or file-count limit exceeded.")
        # A local pinned candidate is expected not to change concurrently.
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(fd, "rb") as f:
            st = os.fstat(f.fileno())
            if not stat.S_ISREG(st.st_mode):
                raise GateError("Candidate changed to a special file.")
            data = f.read(MAX_BYTES + 1)
        total += len(data)
        if total > MAX_BYTES:
            raise GateError("Candidate exceeds snapshot size limit.")
        files[rel] = (data, stat.S_IMODE(st.st_mode))
    if "SKILL.md" not in files:
        raise GateError("SKILL.md missing from snapshot.")
    return files


def fingerprint(files):
    items = [{"path": p, "sha256": hashlib.sha256(data).hexdigest(),
              "mode": mode} for p, (data, mode) in sorted(files.items())]
    return hashlib.sha256(json.dumps(items, sort_keys=True, separators=(",", ":"))
                          .encode()).hexdigest()


def decide_report(report, expected_paths):
    """Require the documented single-skill, unsuppressed static report."""
    if not isinstance(report, dict) or report.get("multi_skill"):
        raise GateError("Unsupported or recursive report; inspect one exact skill at a time.")
    completeness = report.get("analysis_completeness", {})
    risk = report.get("risk_assessment", {})
    metadata = report.get("metadata", {})
    components = report.get("components")
    if (report.get("execution_successful") is not True
            or completeness.get("execution_successful") is not True
            or completeness.get("is_complete") is not True
            or completeness.get("coverage_percent") != 100
            or completeness.get("status") != "complete"
            or completeness.get("ledger_exceptions") != []
            or completeness.get("scope_exclusions") != []):
        raise GateError("Scan incomplete or execution not successful.")
    if (metadata.get("skillspector_version") != SCANNER_VERSION
            or metadata.get("llm_requested") is not False):
        raise GateError("Expected scanner version or static-only mode not verified.")
    if (risk.get("recommendation") != "SAFE" or risk.get("max_issue_severity") != "NONE"
            or report.get("issues") != [] or report.get("suppressed_count") != 0
            or report.get("suppressed") != []):
        raise GateError("Active, suppressed, or unresolved scan findings.")
    if not isinstance(components, list) or not all(isinstance(c, dict) for c in components):
        raise GateError("Missing scanner component inventory.")
    scanned = [c.get("path") for c in components]
    if len(set(scanned)) != len(scanned) or set(scanned) != set(expected_paths):
        raise GateError("Scanner inventory differs from the exact candidate snapshot.")
    return {"status": "STATIC_SCREEN_CLEAR_MANUAL_REVIEW_REQUIRED",
            "risk_score": risk.get("score"), "coverage_percent": 100,
            "files_scanned": len(scanned),
            "has_executable_scripts": metadata.get("has_executable_scripts", True),
            "installation_authorized": False, "installed": False}


def _scanner_path(scanner):
    if scanner is None:
        candidate = Path.home() / ".venvs/skillspector/bin/skillspector"
        scanner = str(candidate) if candidate.is_file() else shutil.which("skillspector")
    if not scanner:
        raise GateError("Use the existing pinned SkillSpector installation.")
    path = Path(scanner).expanduser().resolve()
    if not path.is_file() or not os.access(path, os.X_OK):
        raise GateError("Scanner executable unavailable.")
    return str(path)


def scan(candidate, scanner=None):
    original = snapshot(candidate)
    candidate_hash = fingerprint(original)
    exe = _scanner_path(scanner)
    with tempfile.TemporaryDirectory(prefix="duoloop-skill-screen-") as tmp:
        root = Path(tmp)
        skill = root / "candidate"
        skill.mkdir()
        home = root / "home"
        home.mkdir()
        for name, (data, mode) in original.items():
            f = skill / name
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_bytes(data)
            f.chmod(mode & 0o777)
        # Do not inherit provider tokens, proxy settings, git/agent config or
        # real HOME. No dependency installs, transitive fetches or candidate code.
        env = {"HOME": str(home), "PATH": os.environ.get("PATH", ""),
               "TMPDIR": str(root), "XDG_CACHE_HOME": str(home / "cache"),
               "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
               "GIT_TERMINAL_PROMPT": "0", "LANG": "C.UTF-8"}
        # Scanner package version verified again from the actual report.
        with (root / "out.json").open("w+b") as out, (root / "err.txt").open("w+b") as err:
            proc = subprocess.Popen(
                [exe, "scan", str(skill), "--no-llm", "--format", "json",
                 "--fail-on-incomplete", "--min-coverage", "100", "--fail-on-findings"],
                cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                start_new_session=True,
            )
            deadline = time.monotonic() + 90
            try:
                while proc.poll() is None:
                    if time.monotonic() >= deadline:
                        raise GateError("Static scan timed out; do not install.")
                    if any(os.fstat(f.fileno()).st_size > MAX_REPORT_BYTES for f in (out, err)):
                        raise GateError("Scan output exceeded limits.")
                    time.sleep(0.1)
            finally:
                terminate(proc)
            if proc.returncode:
                raise GateError("Scanner rejected the candidate or could not finish; do not install.")
            if any(os.fstat(f.fileno()).st_size > MAX_REPORT_BYTES for f in (out, err)):
                raise GateError("Scan output exceeded limits.")
            out.seek(0)
            raw = out.read(MAX_REPORT_BYTES + 1)
        try:
            report = json.loads(raw)
        except (ValueError, UnicodeError) as e:
            raise GateError("Cannot validate scanner report.") from e
        decision = decide_report(report, original)
        if fingerprint(snapshot(skill)) != candidate_hash:
            raise GateError("Scanned copy changed during analysis.")
    if fingerprint(snapshot(candidate)) != candidate_hash:
        raise GateError("Original candidate changed after snapshot; do not install.")
    return {**decision, "scanner_version": SCANNER_VERSION,
            "candidate_sha256": candidate_hash, "no_llm": True,
            "notice": "Static screen only, not a safety guarantee or permission to install."}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--scanner", help="Path to installed SkillSpector 2.14.0.")
    args = parser.parse_args(argv)
    try:
        print(json.dumps(scan(args.candidate, args.scanner), indent=2))
        return 0
    except (GateError, OSError, ValueError, UnicodeError) as error:
        print(json.dumps({"status": "BLOCKED", "reason": str(error),
                          "installed": False, "installation_authorized": False}, indent=2))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
