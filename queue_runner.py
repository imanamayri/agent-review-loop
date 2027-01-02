#!/usr/bin/env python3
"""Local owner-approved queue for one bounded review per invocation.

No remote ingestion, repository writes, runtime execution or daemon install.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
from types import SimpleNamespace

from duoloop import LoopError, SENSITIVE_TEXT, private_context, reject_duplicate_keys
from job_runner import JOB_ID, LEDGER, MAX_LEDGER_BYTES, atomic_json, execute_job, source_digest

MANIFEST = "review-queue.json"
STATE = "state"
STOP = "STOP"
MANAGED = "managed-controller.json"
MAX_MANIFEST = 64_000
MAX_JOBS = 20
LEGACY_BATCH_CALLS = 6
SCALED_BATCH_CALLS = 12
SHA256 = re.compile(r"[a-f0-9]{64}\Z")
TOP_KEYS = {"version", "enabled", "project", "daily_call_budget", "jobs"}
JOB_KEYS = {"id", "approved", "task", "context", "context_sha256", "planner"}
PATCH_KEYS = JOB_KEYS | {"kind"}
ROUND_KEYS = PATCH_KEYS | {"rounds"}


def job_max_calls(job):
    return 1 if job.get("kind")=="solo_plan" else 2 * job.get("rounds", 1)


def private_dir(path, create=False):
    path = Path(path).expanduser()
    if path.is_symlink():
        raise LoopError("Private queue directory may not be a symlink.")
    if create:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    st = path.stat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) & 0o077:
        raise LoopError("Queue directory must be user-owned and private (0700).")
    return path.resolve(strict=True)


def safe_read(path, limit):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    fd = os.open(path, flags)
    with os.fdopen(fd, "rb") as handle:
        st = os.fstat(handle.fileno())
        if (not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid()
                or stat.S_IMODE(st.st_mode) & 0o077 or st.st_nlink != 1 or st.st_size > limit):
            raise LoopError("Refusing nonprivate, linked, nonregular or oversized queue file.")
        raw = handle.read(limit + 1)
        if len(raw) > limit:
            raise LoopError("Queue input limit exceeded.")
        return raw


def decode(raw):
    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=reject_duplicate_keys)
    except (ValueError, RecursionError, UnicodeError) as e:
        raise LoopError("Invalid queue JSON.") from e


def validate(data):
    if (not isinstance(data, dict) or set(data) != TOP_KEYS
            or type(data["version"]) is not int or data["version"] != 1
            or type(data["enabled"]) is not bool
            or type(data["daily_call_budget"]) is not int or not 2 <= data["daily_call_budget"] <= SCALED_BATCH_CALLS
            or not isinstance(data["project"], str) or not Path(data["project"]).is_absolute()
            or not isinstance(data["jobs"], list) or not 1 <= len(data["jobs"]) <= MAX_JOBS):
        raise LoopError("Invalid queue schema, project path or daily budget (2–12 calls).")
    seen = set()
    for j in data["jobs"]:
        if (not isinstance(j, dict) or set(j) not in (JOB_KEYS, PATCH_KEYS, ROUND_KEYS) or j.get("kind", "plan") not in ("plan", "patch", "solo_plan") or type(j.get("rounds", 1)) is not int or j.get("rounds", 1) not in (1, 2) or (j.get("kind")=="solo_plan" and j.get("rounds",1)!=1) or not isinstance(j["id"], str)
                or not JOB_ID.fullmatch(j["id"]) or j["id"] in seen
                or type(j["approved"]) is not bool or not isinstance(j["task"], str)
                or not j["task"].strip() or len(j["task"].encode()) > 4000
                or SENSITIVE_TEXT.search(j["task"])
                or not isinstance(j["context"], list) or not 1 <= len(j["context"]) <= 8
                or not all(isinstance(x, str) for x in j["context"])
                or not isinstance(j["context_sha256"], str)
                or not SHA256.fullmatch(j["context_sha256"])
                or j["planner"] not in ("claude", "codex")):
            raise LoopError("Invalid or duplicate queue job; no model calls started.")
        if job_max_calls(j) > data["daily_call_budget"]:
            raise LoopError("Job exceeds daily call budget.")
        seen.add(j["id"])
    return data


def prepare(root, project, job_id, task, files, planner="claude", cap=2):
    project = Path(project).expanduser().resolve(strict=True)
    candidate = Path(root).expanduser().resolve()
    if project == candidate or project in candidate.parents or candidate in project.parents:
        raise LoopError("Keep the queue and project in separate directories.")
    root = private_dir(root, create=True)
    if cap > LEGACY_BATCH_CALLS:
        raise LoopError("Larger queues must be prepared as scaled independent batches.")
    if not files:
        raise LoopError("At least one explicitly selected context file is required.")
    context = private_context(project, files)
    data = validate({"version": 1, "enabled": False, "project": str(project),
                     "daily_call_budget": cap, "jobs": [{
                         "id": job_id, "task": task, "approved": False,
                         "context": [c["path"] for c in context],
                         "context_sha256": source_digest(context), "planner": planner}]})
    raw = json.dumps(data, ensure_ascii=False, indent=2).encode() + b"\n"
    if len(raw) > MAX_MANIFEST:
        raise LoopError("Queue file exceeds size limit.")
    # Atomic exclusive creation; never truncate an existing manifest.
    target = root / MANIFEST
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    return {"status": "PREPARED_DISABLED", "job_id": job_id,
            "context_files": len(context), "model_calls_started": 0, "project_changes": False}


def used_jobs(root):
    state = root / STATE
    if not os.path.lexists(state):
        return {}
    state = private_dir(state)
    ledger = state / LEDGER
    if not os.path.lexists(ledger):
        return {}
    data = decode(safe_read(ledger, MAX_LEDGER_BYTES))
    if (not isinstance(data, dict) or data.get("version") != 1
            or not isinstance(data.get("jobs"), dict)
            or not all(isinstance(v, dict) for v in data["jobs"].values())):
        raise LoopError("Invalid execution ledger; do not retry.")
    return data["jobs"]


def choose(root, run=False, runner=None, outer_guard=None, managed=False, *, selected_job_id=None):
    root = private_dir(root)
    if run and os.path.lexists(root / MANAGED) and not managed:
        return {"status": "MANAGED_BY_CONTROLLER", "model_calls_started": 0, "project_changes": False}
    manifest = root / MANIFEST
    raw = safe_read(manifest, MAX_MANIFEST)
    data = validate(decode(raw))
    if run and not managed and any(j.get("kind")=="solo_plan" for j in data["jobs"]):
        return {"status":"MANAGED_CONTROLLER_REQUIRED","model_calls_started":0,"project_changes":False}
    if run and not managed and (data["daily_call_budget"] > LEGACY_BATCH_CALLS or sum(job_max_calls(j) for j in data["jobs"]) > LEGACY_BATCH_CALLS):
        return {"status":"MANAGED_CONTROLLER_REQUIRED","model_calls_started":0,"project_changes":False}
    checksum = hashlib.sha256(raw).digest()

    def guard():
        if outer_guard is not None:
            outer_guard()
        if os.path.lexists(root / STOP):
            raise LoopError("STOP marker present; no next model call is authorized.")
        if hashlib.sha256(safe_read(manifest, MAX_MANIFEST)).digest() != checksum:
            raise LoopError("Queue changed after selection; stop and inspect.")

    if os.path.lexists(root / STOP):
        return {"status": "PAUSED", "model_calls_started": 0, "project_changes": False}
    if run and not data["enabled"]:
        return {"status": "DISABLED", "model_calls_started": 0, "project_changes": False}
    history = used_jobs(root)
    if any(v.get("status") == "RUNNING" for v in history.values()):
        # Do not attempt to recover unattended. Inspect existing process first.
        return {"status": "OCCUPIED_OR_INTERRUPTED", "model_calls_started": 0,
                "project_changes": False}
    eligible = [j for j in data["jobs"] if j["id"] not in history]
    if not eligible:
        return {"status": "NO_NEW_JOB", "model_calls_started": 0, "project_changes": False}
    if selected_job_id is not None:
        if not managed or not run or not all(j["approved"] for j in eligible):
            raise LoopError("Only a managed approved selection can bypass pending order.")
        matches=[j for j in eligible if j["id"]==selected_job_id]
        if len(matches)!=1: raise LoopError("Selected job is not pending.")
        job=matches[0]
    else:
        job = eligible[0]  # legacy ordered approval
    project = Path(data["project"])
    if project.resolve(strict=True) != project or project == root or project in root.parents or root in project.parents:
        raise LoopError("Project directory changed or overlaps the queue.")
    context = private_context(project, job["context"])
    if source_digest(context) != job["context_sha256"]:
        raise LoopError("Context changed since approval; new snapshot required.")
    if not run:
        return {"status": "PREVIEW_READY" if data["enabled"] and job["approved"] else "PREVIEW_DISABLED_OR_UNAPPROVED",
                "job_id": job["id"], "context_files": len(context), "max_model_calls": job_max_calls(job),
                "model_calls_started": 0, "project_changes": False}
    if not job["approved"]:
        return {"status": "AWAITING_APPROVAL", "model_calls_started": 0, "project_changes": False}
    guard()
    args = SimpleNamespace(task=job["task"], demo=False, live=True, project=str(project),
                           context=job["context"], daily_call_budget=data["daily_call_budget"],
                           job_id=job["id"], state_dir=root / STATE, status_dir=None,
                           kind=job.get("kind", "plan"), stage_candidate=job.get("kind") == "patch", planner=job["planner"], rounds=job.get("rounds", 1), timeout=180,
                           independent_timeout=managed and selected_job_id is not None,
                           claude_model="haiku", codex_model="gpt-6.1-terra")
    result = execute_job(args, runner=runner, expected_context_hash=job["context_sha256"], guard=guard)
    return {k: v for k, v in result.items() if k != "private_result"}



def authorize(root, get_answer=None, interactive=None):
    """Review one exact manifest and consent to a *plan* job in a local TTY."""
    if interactive is None:
        interactive = sys.stdin.isatty() and sys.stdout.isatty()
    if not interactive:
        raise LoopError("Interactive owner approval requires a terminal.")
    root = private_dir(root)
    manifest = root / MANIFEST
    raw = safe_read(manifest, MAX_MANIFEST)
    data = validate(decode(raw))
    result = choose(root)
    if result["status"] not in ("PREVIEW_READY", "PREVIEW_DISABLED_OR_UNAPPROVED"):
        raise LoopError("Queue cannot be authorized in its current state.")
    job = next(j for j in data["jobs"] if j["id"] == result["job_id"])
    code = "ENABLE " + hashlib.sha256(raw).hexdigest()[:12]
    # The task and exact paths are displayed locally, never in the status mirror.
    print(json.dumps({"job_id": job["id"], "project": data["project"],
                      "task": job["task"], "context": job["context"],
                      "context_sha256": job["context_sha256"],
                      "max_calls": job_max_calls(job), "daily_call_budget": data["daily_call_budget"],
                      "mode": "private candidate patch; no project writes or execution" if job.get("kind") == "patch" else "read-only review plan; no code execution or edits"}, indent=2))
    answer = (get_answer or input)(f"Type {code} to authorize this job, or Enter to cancel: ")
    if answer != code:
        return {"status": "CANCELLED", "model_calls_started": 0}
    if raw != safe_read(manifest, MAX_MANIFEST) or os.path.lexists(root / STOP):
        raise LoopError("Manifest changed or STOP marker present; approval discarded.")
    if source_digest(private_context(Path(data["project"]), job["context"])) != job["context_sha256"]:
        raise LoopError("Context changed; approval discarded.")
    data["enabled"] = True
    job["approved"] = True
    atomic_json(manifest, data)
    return {"status": "AUTHORIZED", "job_id": job["id"], "model_calls_started": 0}


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--queue-dir", required=True, type=Path)
    sub = p.add_subparsers(dest="command", required=True)
    init = sub.add_parser("prepare", help="Create a disabled, unapproved local manifest.")
    init.add_argument("--project", required=True, type=Path)
    init.add_argument("--job-id", required=True)
    init.add_argument("--context", action="append", required=True)
    init.add_argument("--planner", choices=("claude", "codex"), default="claude")
    init.add_argument("--daily-call-budget", type=int, default=2)
    init.add_argument("task")
    sub.add_parser("preview", help="Read the queue and pinned context without any writes or model calls.")
    sub.add_parser("authorize", help="Interactively authorize the first pending local job.")
    sub.add_parser("run-one", help="Use the local approved manifest to run at most one plan job.")
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        if args.command == "prepare":
            result = prepare(args.queue_dir, args.project, args.job_id, args.task,
                             args.context, args.planner, args.daily_call_budget)
        elif args.command == "authorize":
            result = authorize(args.queue_dir)
        else:
            result = choose(args.queue_dir, run=args.command == "run-one")
        print(json.dumps(result, indent=2))
        return 2 if result["status"] == "CANCELLED" else 0
    except (LoopError, OSError, ValueError, UnicodeError):
        # Do not emit file contents, task text or raw provider errors to a scheduler.
        print("Queue stopped: inspect the private manifest, context and ledger; no automatic retry.",
              file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Queue interrupted; no automatic retry.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
