#!/usr/bin/env python3
"""Connect independent review and offline staging on a synthetic fixture only."""
import argparse
import hashlib
import json
import sys
import tempfile
from pathlib import Path

from duoloop import (
    LiveRunner, LoopError, PROPOSAL_SCHEMA, REVIEW_SCHEMA, private_context, run_loop,
)
from staging import DEMO_OLD, DEMO_PATCH, digest, stage_reviewed_patch

TASK = (
    "Correct the arithmetic in the supplied synthetic minutes.py fixture: "
    "minutes must be multiplied by 60, not 6. Change only that literal. "
    "The required proposal format is exactly a canonical Git unified diff "
    "starting with 'diff --git a/minutes.py b/minutes.py', followed by "
    "'--- a/minutes.py' and '+++ b/minutes.py', then one @@ hunk. "
    "Use LF newlines, including a final newline. No Markdown fences, index line, "
    "commentary, new files, extra edits or tests. "
    "Return the patch in the JSON proposal string; do not execute or edit anything."
)
EXPECTED = digest(DEMO_OLD.replace("return minutes * 6\n", "return minutes * 60\n").encode())
SOURCE = digest(DEMO_OLD.encode())
SELECTED = ["minutes.py"]


def canonical_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode("utf-8")).hexdigest()


def source_hashes(project):
    return {i["path"]: digest(i["text"].encode())
            for i in private_context(Path(project), SELECTED)}


def demo_runner(agent, prompt, schema):
    if schema is PROPOSAL_SCHEMA:
        return {"proposal": DEMO_PATCH}
    if schema is REVIEW_SCHEMA:
        return {"verdict": "APPROVED", "findings": []}
    raise LoopError("Unexpected schema.")


def _validate_review(result, planner):
    if planner not in ("codex", "claude"):
        raise LoopError("Unknown planner.")
    expected_reviewer = "codex" if planner == "claude" else "claude"
    history = result.get("history")
    if (result.get("status") != "REVIEWED" or not isinstance(history, list)
            or len(history) != 1):
        raise LoopError("Independent review did not approve the patch; nothing staged.")
    entry = history[0]
    if (not isinstance(entry, dict) or entry.get("round") != 1 or entry.get("planner") != planner
            or entry.get("reviewer") != expected_reviewer
            or entry.get("verdict") != "APPROVED" or entry.get("findings") != []):
        raise LoopError("Independent review evidence is inconsistent.")
    if result.get("models_called") != 2 or result.get("project_changes") is not False:
        raise LoopError("Unexpected review result or model-call bound.")


def prepare_fixture(project, runner, planner="codex", live=False):
    """Run a bounded review and construct an in-memory approval bundle."""
    project = Path(project)
    if planner not in ("codex", "claude"):
        raise LoopError("Unknown planner.")
    if source_hashes(project) != {"minutes.py": SOURCE}:
        raise LoopError("Fixture differs from the known original.")
    context = private_context(project, SELECTED)
    result = run_loop(TASK, "patch", context, 1, runner, planner)
    _validate_review(result, planner)
    patch = result["proposal"]
    # This first connected smoke test has an exact deterministic oracle.
    # Do NOT silently trim, rewrite, repair or execute a model-proposed patch.
    # It must match the one reviewed fixture correction byte for byte.
    if patch != DEMO_PATCH:
        raise LoopError("Reviewed patch did not match the canonical fixture diff. "
                        "Stopped without staging or automatic retry.")
    if source_hashes(project) != {"minutes.py": SOURCE}:
        raise LoopError("Original fixture changed during the review; stopped.")
    return {
        "version": 1, "task": TASK, "scope": SELECTED.copy(),
        "source_sha256": {"minutes.py": SOURCE}, "patch": patch,
        "patch_sha256": digest(patch.encode()), "history": result["history"],
        "planner": planner, "review_status": "REVIEWED",
        "model_calls": 2 if live else 0, "synthetic_fixture_only": True,
    }


def approval_challenge(bundle):
    # The full digest is displayed; typing the session-specific 12-character
    # prefix is a deliberate interactive acknowledgement, not authorization
    # for any other patch, task, project or later action.
    return "STAGE " + canonical_digest(bundle)[:12]


def approve_fixture(project, bundle, confirmation):
    """Require the exact displayed approval, re-verify the bound inputs, stage."""
    if confirmation != approval_challenge(bundle):
        raise LoopError("Approval declined or does not match; nothing staged.")
    if (bundle.get("version") != 1 or bundle.get("task") != TASK
            or bundle.get("scope") != SELECTED
            or bundle.get("synthetic_fixture_only") is not True
            or bundle.get("patch") != DEMO_PATCH
            or bundle.get("patch_sha256") != digest(DEMO_PATCH.encode())
            or bundle.get("source_sha256") != {"minutes.py": SOURCE}
            or bundle.get("model_calls") not in (0, 2)):
        raise LoopError("Approval bundle failed its fixed-fixture checks.")
    _validate_review({
        "status": bundle.get("review_status"), "history": bundle.get("history"),
        "models_called": 2, "project_changes": False,
    }, bundle.get("planner"))
    if source_hashes(project) != bundle["source_sha256"]:
        raise LoopError("Source changed since review; nothing staged.")
    result = stage_reviewed_patch(project, SELECTED, bundle["patch"], bundle["patch_sha256"])
    if result["staged_hashes"] != {"minutes.py": EXPECTED}:
        raise LoopError("Staged content did not match the expected synthetic correction.")
    if source_hashes(project) != bundle["source_sha256"]:
        raise LoopError("Original source changed; stopped.")
    return {
        **result,
        "status": "CONNECTED_FIXTURE_STAGED",
        "review_status": bundle["review_status"],
        "human_stage_approval": True,
        "approval_bundle_sha256": canonical_digest(bundle),
        "review_model_calls": bundle["model_calls"],
        "staging_model_calls": result["models_called"],
        "fixture_expected_hash_match": True,
        "original_fixture_unchanged": True,
        "synthetic_fixture_only": True,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--demo", action="store_true", help="No model calls.")
    mode.add_argument("--live-fixture", action="store_true",
                      help="Explicitly use two model calls on synthetic data only.")
    parser.add_argument("--planner", choices=("codex", "claude"), default="codex")
    parser.add_argument("--prepare-only", action="store_true",
                        help="Review and display, but do not stage.")
    args = parser.parse_args(argv)
    # A piped answer is not accepted as interactive stage approval.
    if not args.prepare_only and not sys.stdin.isatty():
        print("Duoloop bridge stopped: interactive terminal required for approval.",
              file=sys.stderr)
        return 2
    try:
        runner = (LiveRunner(120, "haiku", "gpt-6.1-terra")
                  if args.live_fixture else demo_runner)
        with tempfile.TemporaryDirectory(prefix="duoloop-bridge-fixture-") as tmp:
            project = Path(tmp)
            (project / "minutes.py").write_text(DEMO_OLD, encoding="utf-8")
            bundle = prepare_fixture(project, runner, args.planner, args.live_fixture)
            print("Independent reviewer approved. Synthetic fixture only.")
            # The fixed canonical fixture patch contains no terminal control codes.
            print(bundle["patch"], end="")
            print("Approval bundle SHA-256:", canonical_digest(bundle))
            print("This stages only a disposable copy. It does NOT run the "
                  "project code, apply to your repository, commit or deploy.")
            if args.prepare_only:
                print("Prepare-only: nothing staged.")
                return 0
            challenge = approval_challenge(bundle)
            confirmation = input(f"Type {challenge} exactly to stage, or Enter to cancel: ")
            result = approve_fixture(project, bundle, confirmation)
            print(json.dumps(result, indent=2))
            return 0
    except (LoopError, OSError, UnicodeError) as error:
        print(f"Duoloop bridge stopped: {error}", file=sys.stderr)
        return 1
    except (EOFError, KeyboardInterrupt):
        print("Duoloop bridge cancelled; nothing applied to a project.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
