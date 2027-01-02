#!/usr/bin/env python3
"""Bounded review schedule: prepare a local batch, arm it once, tick safely.

No remote job ingestion, arbitrary commands, daemon installation, or code edits.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import plistlib
import sys

from duoloop import LoopError, private_context
from job_runner import atomic_json, source_digest, now
from queue_runner import (MANIFEST, MAX_MANIFEST, STOP, MANAGED, choose, decode,
                          private_dir, safe_read, used_jobs, validate, job_max_calls,
                          LEGACY_BATCH_CALLS, SCALED_BATCH_CALLS)

ARM = "schedule.json"
HEARTBEAT = "SCHEDULER_STATUS.json"
MAX_BATCH = 3
MAX_SCALED_BATCH = 6
MAX_ARM = 4096


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def prepare_jobs(project, jobs, *, scaled=False):
    if not isinstance(jobs, list) or not 1 <= len(jobs) <= (MAX_SCALED_BATCH if scaled else MAX_BATCH):
        raise LoopError("One to three pilot jobs, or up to six explicitly scaled jobs required.")
    manifest = []
    for j in jobs:
        if not isinstance(j, dict) or set(j) not in ({"id", "task", "context", "planner"}, {"id", "task", "context", "planner", "kind"}, {"id", "task", "context", "planner", "kind", "rounds"}):
            raise LoopError("Unexpected job fields.")
        if not isinstance(j["context"], list) or not 1 <= len(j["context"]) <= 8 or not all(isinstance(s, str) for s in j["context"]):
            raise LoopError("Explicit source files required.")
        ctx = private_context(project, j["context"])
        manifest.append(dict(j, context=[c["path"] for c in ctx], approved=False,
                             context_sha256=source_digest(ctx)))
    return manifest


def batch_prepare(root, project, jobs, cap=2, *, scaled=False):
    if not isinstance(jobs, list) or not 1 <= len(jobs) <= (MAX_SCALED_BATCH if scaled else MAX_BATCH):
        raise LoopError("One to three pilot jobs, or up to six explicitly scaled jobs required.")
    if type(cap) is not int or not 2 <= cap <= (SCALED_BATCH_CALLS if scaled else LEGACY_BATCH_CALLS):
        raise LoopError("Invalid bounded batch cap.")
    project = Path(project).expanduser().resolve(strict=True)
    candidate = Path(root).expanduser().resolve()
    if project == candidate or project in candidate.parents or candidate in project.parents:
        raise LoopError("Project and private queue must be separate.")
    if any(isinstance(j,dict) and j.get("kind")=="solo_plan" for j in jobs) and not scaled:
        raise LoopError("Solo work requires explicit independent controller preparation.")
    manifest = prepare_jobs(project, jobs, scaled=scaled)
    data = validate({"version": 1, "enabled": False, "project": str(project),
                     "daily_call_budget": cap, "jobs": manifest})
    if sum(job_max_calls(j) for j in data["jobs"]) > (cap if scaled else LEGACY_BATCH_CALLS):
        raise LoopError("Batch would exceed its permitted reservations.")
    root = private_dir(root, create=True)
    raw = json.dumps(data, ensure_ascii=False, indent=2).encode()+b"\n"
    if len(raw) > MAX_MANIFEST:
        raise LoopError("Batch too large.")
    fd = os.open(root / MANIFEST, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    return {"status": "PREPARED_DISABLED", "jobs": len(jobs), "model_calls_started": 0}


def extend_batch(root, jobs, cap):
    """Append a bounded explicit job to a completed manual queue; keep its ledger."""
    if type(cap) is not int or not 2 <= cap <= LEGACY_BATCH_CALLS:
        raise LoopError("Manual extension is limited to the pilot cap.")
    root = private_dir(root)
    if os.path.lexists(root / STOP) or os.path.lexists(root / ARM):
        raise LoopError("Do not extend a stopped or scheduled queue.")
    raw = safe_read(root / MANIFEST, MAX_MANIFEST)
    data = validate(decode(raw))
    history = used_jobs(root)
    if (not history or set(history) != {j["id"] for j in data["jobs"]}
            or any(v.get("status") not in ("REVIEWED", "CANDIDATE_STAGED") for v in history.values())):
        raise LoopError("Extension requires completed successful history.")
    project = Path(data["project"])
    if project.resolve(strict=True) != project or project == root or project in root.parents or root in project.parents:
        raise LoopError("Project path changed or overlaps the queue.")
    new = prepare_jobs(project, jobs)
    if len(data["jobs"]) + len(new) > MAX_BATCH:
        raise LoopError("At most three total jobs in this pilot ledger.")
    if safe_read(root / MANIFEST, MAX_MANIFEST) != raw or used_jobs(root) != history or os.path.lexists(root / STOP) or os.path.lexists(root / ARM):
        raise LoopError("Queue changed before extension.")
    data["enabled"] = False
    data["jobs"].extend(new)
    data["daily_call_budget"] = cap
    data = validate(data)
    if sum(job_max_calls(j) for j in data["jobs"]) > 6:
        raise LoopError("Pilot batch may reserve at most six calls.")
    atomic_json(root / MANIFEST, data)
    return {"status": "EXTENDED_DISABLED", "new_jobs": len(new), "previous_jobs_preserved": len(history), "model_calls_started": 0}


def check_snapshots(data, pending=None):
    project = Path(data["project"])
    if project.resolve(strict=True) != project:
        raise LoopError("Project moved.")
    for j in data["jobs"]:
        if pending is not None and j["id"] not in pending:
            continue
        if source_digest(private_context(project, j["context"])) != j["context_sha256"]:
            raise LoopError("A source snapshot changed.")


def arm(root, hours=24, get_answer=None, interactive=None, *, scaled=False):
    if interactive is None:
        interactive = sys.stdin.isatty() and sys.stdout.isatty()
    if not interactive or type(hours) is not int or not 1 <= hours <= 48:
        raise LoopError("Arm requires a terminal and a 1–48 hour expiry.")
    root = private_dir(root)
    if os.path.lexists(root / STOP) or os.path.lexists(root / ARM):
        raise LoopError("A stopped or already scheduled batch cannot be armed.")
    raw = safe_read(root / MANIFEST, MAX_MANIFEST)
    data = validate(decode(raw))
    history = used_jobs(root)
    existing = {j["id"] for j in data["jobs"]}
    pending = existing - set(history)
    if (any(j.get("kind")=="solo_plan" for j in data["jobs"]) and not scaled) or (len(data["jobs"]) > (MAX_SCALED_BATCH if scaled else MAX_BATCH) or data["daily_call_budget"] > (SCALED_BATCH_CALLS if scaled else LEGACY_BATCH_CALLS) or data["enabled"] or not pending
            or not set(history) <= existing
            or any(v.get("status") not in ("REVIEWED", "CANDIDATE_STAGED") for v in history.values())
            or any(j["approved"] for j in data["jobs"] if j["id"] in pending)):
        raise LoopError("Only disabled, unapproved pending jobs can be armed.")
    if sum(job_max_calls(j) for j in data["jobs"]) > (SCALED_BATCH_CALLS if scaled else LEGACY_BATCH_CALLS):
        raise LoopError("Batch exceeds permitted reservations.")
    check_snapshots(data, pending)
    approval = "ARM " + digest(raw + str(hours).encode())[:12]
    print(json.dumps({"mode": "read-only plans or private candidate staging only; no project writes or execution", "expires_in_hours": hours,
                      "max_new_calls": sum(job_max_calls(j) for j in data["jobs"] if j["id"] in pending), "prior_calls_reserved": sum(v["reservation"] for v in history.values()), "daily_call_budget": data["daily_call_budget"],
                      "project": data["project"], "jobs": [j for j in data["jobs"] if j["id"] in pending]}, indent=2))
    if (get_answer or input)(f"Type {approval} to authorize this bounded batch, or Enter to cancel: ") != approval:
        return {"status": "CANCELLED", "model_calls_started": 0}
    if safe_read(root / MANIFEST, MAX_MANIFEST) != raw or os.path.lexists(root / STOP) or os.path.lexists(root / ARM) or used_jobs(root) != history:
        raise LoopError("Batch changed while awaiting approval.")
    check_snapshots(data, pending)
    for job in data["jobs"]:
        job["approved"] = True
    data["enabled"] = True
    atomic_json(root / MANIFEST, data)
    expiry = dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=hours)
    # The arm record pins the exact approved bytes; a subsequent edit cannot
    # silently authorize another task. A missing record blocks scheduled ticks.
    atomic_json(root / ARM, {"version": 1, "manifest_sha256": digest(safe_read(root / MANIFEST, MAX_MANIFEST)),
                             "expires_at": expiry.isoformat(), "max_calls": sum(job_max_calls(j) for j in data["jobs"])})
    return {"status": "ARMED", "jobs": len(data["jobs"]), "expires_at": expiry.isoformat(), "model_calls_started": 0}


def stop(root):
    # Exclusive creation; do not overwrite or follow a pre-existing marker.
    try:
        fd = os.open(root / STOP, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        os.close(fd)
    except FileExistsError:
        pass


def tick(root, runner=None, *, controller_guard=None, independent=False, selected_job_id=None):
    root = private_dir(root)
    def result(status, calls=0):
        return {"status": status, "model_calls_started": calls, "project_changes": False}
    if independent and (controller_guard is None or not os.path.lexists(root / MANAGED)):
        raise LoopError("Independent mode requires the registered controller.")
    if os.path.lexists(root / MANAGED) and controller_guard is None:
        return result("MANAGED_BY_CONTROLLER")
    if os.path.lexists(root / STOP):
        return result("PAUSED")
    if not os.path.lexists(root / ARM):
        return result("NOT_ARMED")
    try:
        arm_data = decode(safe_read(root / ARM, MAX_ARM))
        if not isinstance(arm_data, dict) or set(arm_data) != {"version", "manifest_sha256", "expires_at", "max_calls"} or arm_data["version"] != 1:
            raise LoopError("Invalid schedule record.")
        expiry = dt.datetime.fromisoformat(arm_data["expires_at"])
        if expiry.tzinfo is None:
            raise LoopError("Invalid expiry.")
        if dt.datetime.now(dt.timezone.utc) >= expiry:
            return result("EXPIRED")
        raw = safe_read(root / MANIFEST, MAX_MANIFEST)
        if digest(raw) != arm_data["manifest_sha256"]:
            raise LoopError("Approved batch changed.")
        data = validate(decode(raw))
        if (not data["enabled"] or not 1 <= len(data["jobs"]) <= (MAX_SCALED_BATCH if independent else MAX_BATCH) or data["daily_call_budget"] > (SCALED_BATCH_CALLS if independent else LEGACY_BATCH_CALLS) or not all(j["approved"] for j in data["jobs"])
                or arm_data["max_calls"] != sum(job_max_calls(j) for j in data["jobs"]) or arm_data["max_calls"] > (SCALED_BATCH_CALLS if independent else LEGACY_BATCH_CALLS)):
            raise LoopError("Invalid armed batch.")
        history = used_jobs(root)
        if any(v.get("status") in ({"FAILED","INTERRUPTED","BLOCKED"} if independent else {"FAILED","INTERRUPTED","BLOCKED","ROUND_LIMIT","NEEDS_CLARIFICATION","PROVIDER_LIMIT","QUALITY_LIMIT","TECHNICAL_TIMEOUT"}) for v in history.values()):
            stop(root)
            return result("NEEDS_INSPECTION")
        if any(v.get("status") == "RUNNING" for v in history.values()):
            return result("OCCUPIED_OR_INTERRUPTED")
        if all(j["id"] in history for j in data["jobs"]):
            return result("BATCH_COMPLETE")
        reserve = sum(v["reservation"] for v in history.values() if v["day"] == now()[:10])
        total = sum(v["reservation"] for v in history.values())
        pending=[j for j in data["jobs"] if j["id"] not in history]
        if selected_job_id is not None:
            if not independent: raise LoopError("Selection requires independent batch.")
            matches=[j for j in pending if j["id"]==selected_job_id]
            if len(matches)!=1: raise LoopError("No matching pending job.")
            next_job=matches[0]
        else:
            next_job=pending[0]
        reservation = job_max_calls(next_job)
        if total + reservation > arm_data["max_calls"]:
            raise LoopError("Batch call reservation exhausted.")
        if reserve + reservation > data["daily_call_budget"]:
            return result("WAIT_DAILY_BUDGET")
        # choose() binds its own selected snapshot and ledger lock. Pass an
        # outer guard to ensure that the scheduled authorization remains valid.
        def guard():
            if controller_guard is not None:
                controller_guard()
            if os.path.lexists(root / STOP) or digest(safe_read(root / MANIFEST, MAX_MANIFEST)) != arm_data["manifest_sha256"] or dt.datetime.now(dt.timezone.utc) >= expiry:
                raise LoopError("Scheduled scope changed or expired.")
            if decode(safe_read(root / ARM, MAX_ARM)) != arm_data:
                raise LoopError("Schedule record changed.")
        guard()
        value = choose(root, run=True, runner=runner, outer_guard=guard, managed=controller_guard is not None,selected_job_id=selected_job_id)
        if value["status"] == "BLOCKED" or (value["status"] in {"ROUND_LIMIT","NEEDS_CLARIFICATION","PROVIDER_LIMIT","QUALITY_LIMIT","TECHNICAL_TIMEOUT"} and not independent):
            stop(root)
        return value
    except (LoopError, OSError, ValueError, UnicodeError, KeyError, TypeError):
        stop(root)
        # The authoritative count is recorded in the ledger, not inferred here.
        return {"status": "STOPPED_INSPECT_LEDGER", "project_changes": False}


def tick_with_heartbeat(root, runner=None, *, controller_guard=None, independent=False, selected_job_id=None):
    root = private_dir(root)
    value = tick(root, runner=runner, controller_guard=controller_guard, independent=independent,selected_job_id=selected_job_id)
    # Redacted scheduler heartbeat. No task, code, paths, or provider output.
    atomic_json(root / HEARTBEAT, dict(value, checked_at=now()))
    # Optional one-way projection; failures never trigger a model retry.
    from status_mirror import CONFIG, mirror
    if os.path.lexists(root / CONFIG):
        try:
            mirror(root)
        except (LoopError, OSError, ValueError, TypeError, KeyError):
            print("Status projection stopped; private execution ledger remains current.", file=sys.stderr)
    return value


def plist(root, python, script, interval=900, path_env=None):
    root = private_dir(root)
    python = Path(python).resolve(strict=True)
    script = Path(script).resolve(strict=True)
    if not python.is_file() or not script.is_file() or not 60 <= interval <= 3600:
        raise LoopError("Invalid schedule inputs.")
    if path_env is None:
        path_env = os.environ.get("PATH", "")
    paths = path_env.split(os.pathsep)
    # launchd needs the already authorized CLI executables to be discoverable;
    # reject relative or empty segments rather than execute from the cwd.
    if not paths or any(not p or not Path(p).is_absolute() for p in paths):
        raise LoopError("Use an absolute PATH with no empty entries.")
    label = "org.duoloop.review." + digest(str(root).encode())[:12]
    return plistlib.dumps({"Label": label, "ProgramArguments": [str(python), str(script), "--queue-dir", str(root), "tick"],
                           "RunAtLoad": False, "StartInterval": interval, "ProcessType": "Background",
                           "EnvironmentVariables": {"PATH": path_env}, "WorkingDirectory": str(root)})


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--queue-dir", required=True, type=Path)
    commands = p.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare-batch")
    prepare.add_argument("--project", required=True, type=Path)
    prepare.add_argument("--jobs-file", required=True, type=Path, help="Private owner-authored JSON; never a remote instruction source.")
    prepare.add_argument("--daily-call-budget", type=int, default=2)
    prepare.add_argument("--scaled", action="store_true", help="Prepare up to six disabled jobs for owner-approved independent controller admission only.")
    extend = commands.add_parser("extend-batch")
    extend.add_argument("--jobs-file", required=True, type=Path)
    extend.add_argument("--daily-call-budget", required=True, type=int)
    cmds = commands.add_parser("arm")
    cmds.add_argument("--hours", type=int, default=24)
    commands.add_parser("tick")
    cfg = commands.add_parser("plist-preview")
    cfg.add_argument("--interval", type=int, default=900)
    args = p.parse_args(argv)
    try:
        if args.command == "prepare-batch":
            result = batch_prepare(args.queue_dir, args.project, decode(safe_read(args.jobs_file, MAX_MANIFEST)), args.daily_call_budget, scaled=args.scaled)
        elif args.command == "extend-batch":
            result = extend_batch(args.queue_dir, decode(safe_read(args.jobs_file, MAX_MANIFEST)), args.daily_call_budget)
        elif args.command == "arm":
            result = arm(args.queue_dir, args.hours)
        elif args.command == "tick":
            result = tick_with_heartbeat(args.queue_dir)
        else:
            sys.stdout.buffer.write(plist(args.queue_dir, sys.executable, __file__, args.interval))
            return 0
        print(json.dumps(result, indent=2))
        return 2 if result["status"] == "CANCELLED" else 0
    except (LoopError, OSError, ValueError, UnicodeError, KeyError, TypeError):
        print("Schedule stopped; inspect privately. No automatic retry.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
