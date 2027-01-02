#!/usr/bin/env python3
"""One bounded read-only review job with a durable local execution ledger.

The technical backlog remains in the owner's project tracker. This runner
records execution, prevents duplicate starts, and emits a redacted status
file. It does not write project files, run as a daemon, or upload anything.
"""
import argparse
import datetime as dt
import fcntl
import hashlib
import json
import os
import re
import stat
import sys
import tempfile
from pathlib import Path

from duoloop import LiveRunner, LoopError, ProviderQuotaError, ProviderTimeoutError, JobQualityError, failure_code, demo_runner, private_context, run_loop, run_solo_plan, SENSITIVE_TEXT


JOB_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}\Z")
LEDGER = "ledger.json"
STATUS = "DUOLOOP_STATUS.json"
MAX_LEDGER_BYTES = 2_000_000
MAX_JOBS = 5000


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def atomic_json(path, value):
    path = Path(path)
    if path.is_symlink():
        raise LoopError("Refusing to overwrite a symlink.")
    blob = json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if len(blob.encode()) > MAX_LEDGER_BYTES:
        raise LoopError("Local ledger/output limit reached; archive before continuing.")
    name = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8",
                                         dir=path.parent, delete=False) as handle:
            name = handle.name
            os.fchmod(handle.fileno(), 0o600)
            handle.write(blob)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
        name = None
    finally:
        if name is not None:
            os.unlink(name)


def ensure_private_dir(path):
    path = Path(path).expanduser()
    if path.is_symlink():
        raise LoopError("Ledger directory cannot be a symlink.")
    path.mkdir(parents=True, mode=0o700, exist_ok=True)
    st = path.stat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) & 0o077:
        raise LoopError("Use a private user-owned ledger directory (0700).")
    return path.resolve()


def source_digest(context):
    values = [{"path": c["path"], "sha256": hashlib.sha256(
        c["text"].encode("utf-8")).hexdigest()} for c in context]
    return hashlib.sha256(json.dumps(values, sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()


class Ledger:
    def __init__(self, path, status_dir=None):
        self.root = ensure_private_dir(path)
        self.mirror = None
        if status_dir is not None:
            # Only an explicitly provided existing dedicated folder. No remote
            # upload or account setup; sync must be configured by the owner.
            mirror = Path(status_dir).expanduser()
            if mirror.is_symlink() or not mirror.is_dir():
                raise LoopError("An existing local status-folder path is required.")
            self.mirror = mirror.resolve()
        self.lock = None
        self.data = None

    def __enter__(self):
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
        lock_path = self.root / "worker.lock"
        fd = os.open(lock_path, flags, 0o600)
        self.lock = os.fdopen(fd, "r+")
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise LoopError("Invalid worker lock.")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise LoopError("Another review job is still running.") from e
            path = self.root / LEDGER
            if path.is_symlink():
                raise LoopError("Invalid ledger symlink.")
            if path.exists():
                if path.stat().st_size > MAX_LEDGER_BYTES:
                    raise LoopError("Ledger too large; archive it manually.")
                self.data = json.loads(path.read_text(encoding="utf-8"))
            else:
                self.data = {"version": 1, "jobs": {}}
            if (not isinstance(self.data, dict) or self.data.get("version") != 1
                    or not isinstance(self.data.get("jobs"), dict)
                    or len(self.data["jobs"]) > MAX_JOBS):
                raise LoopError("Invalid or oversized local ledger.")
            for record in self.data["jobs"].values():
                if record["status"] == "RUNNING":
                    # Lock is now ours, so a preceding worker left a stale
                    # reservation. No relaunch or uncertain duplicate billing.
                    record.update(status="INTERRUPTED", phase="needs_new_job",
                                  finished_at=now())
            self.save()
            return self
        except Exception:
            self.lock.close()
            self.lock = None
            raise

    def __exit__(self, *_):
        if self.lock:
            self.lock.close()

    def save(self):
        atomic_json(self.root / LEDGER, self.data)
        public = {"updated_at": now(), "jobs": [
            {"id": k, "status": v["status"], "phase": v["phase"],
             "started_at": v["started_at"], "finished_at": v.get("finished_at"),
             "model_calls_started": v["model_calls_started"]}
            for k, v in self.data["jobs"].items()
        ]}
        # No task text, input paths, code, provider logs, credentials or result
        # contents are mirrored. The destination is local only.
        atomic_json(self.root / STATUS, public)
        if self.mirror and self.mirror != self.root:
            try:
                atomic_json(self.mirror / STATUS, public)
            except OSError:
                print("Status-folder projection unavailable; private ledger remains current.",
                      file=sys.stderr)

    def claim(self, job_id, fingerprint, reservation, daily_cap):
        if not JOB_ID.fullmatch(job_id):
            raise LoopError("Job ID must be short, lowercase and portable.")
        if job_id in self.data["jobs"]:
            raise LoopError("Job ID already exists; not starting a duplicate or retry.")
        if len(self.data["jobs"]) >= MAX_JOBS:
            raise LoopError("Job history full; archive before continuing.")
        if type(reservation) is not int or type(daily_cap) is not int or not (
            0 <= reservation <= 6 and 0 <= daily_cap <= 100
        ):
            raise LoopError("Invalid call budget.")
        day = now()[:10]
        reserved = sum(v["reservation"] for v in self.data["jobs"].values()
                       if v["day"] == day)
        if reservation and reserved + reservation > daily_cap:
            raise LoopError("Daily call reservation exhausted; not starting any model calls.")
        record = {"fingerprint": fingerprint, "day": day, "status": "RUNNING",
                  "phase": "starting", "reservation": reservation,
                  "model_calls_started": 0, "started_at": now(), "finished_at": None}
        self.data["jobs"][job_id] = record
        self.save()
        return record

    def phase(self, record, agent, live):
        if live:
            if record["model_calls_started"] >= record["reservation"]:
                raise LoopError("Reserved model-call limit reached.")
            record["model_calls_started"] += 1
        record["phase"] = f"{agent}_call" if live else f"{agent}_mock"
        self.save()

    def finish(self, record, status):
        record.update(status=status, phase="finished", finished_at=now())
        self.save()


def execute_job(args, runner=None, *, expected_context_hash=None, guard=None):
    if not args.task.strip() or len(args.task.encode()) > 4000 or SENSITIVE_TEXT.search(args.task):
        raise LoopError("Task is empty, oversized, or may contain credentials.")
    if getattr(args, "stage_candidate", False) and (args.kind != "patch" or not args.live or args.rounds not in (1, 2)):
        raise LoopError("Candidate staging requires an explicitly scoped one- or two-round patch job.")
    if args.demo and args.context:
        raise LoopError("Demo does not read a project context.")
    project = Path(args.project).expanduser()
    context = private_context(project, args.context)
    context_hash = source_digest(context)
    if expected_context_hash is not None and context_hash != expected_context_hash:
        raise LoopError("Selected context differs from the approved snapshot.")
    if guard is not None:
        guard()
    fingerprint = hashlib.sha256(json.dumps({
        "task": args.task, "context_hash": context_hash, "kind": args.kind,
        "planner": args.planner, "rounds": args.rounds, "live": args.live,
        "claude_model": args.claude_model, "codex_model": args.codex_model,
        "timeout": args.timeout,
    }, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    if args.live and args.daily_call_budget is None:
        raise LoopError("Explicit daily call budget required; no model calls started.")
    if args.kind=="solo_plan" and args.rounds!=1:
        raise LoopError("Solo plans have one explicitly approved call.")
    # Validate only required CLIs, never require the other provider for solo work.
    agents=(args.planner,) if args.kind=="solo_plan" else ("claude","codex")
    actual_runner = runner or (LiveRunner(args.timeout, args.claude_model, args.codex_model,agents=agents)
                               if args.live else demo_runner)
    with Ledger(args.state_dir, args.status_dir) as ledger:
        if guard is not None:
            guard()
        record = ledger.claim(args.job_id, fingerprint, (1 if args.kind=="solo_plan" else 2 * args.rounds) if args.live else 0,
                              args.daily_call_budget if args.daily_call_budget is not None else 0)
        def logged(agent, prompt, schema):
            if guard is not None:
                guard()
            ledger.phase(record, agent, args.live)
            return actual_runner(agent, prompt, schema)
        try:
            if args.kind=="solo_plan":
                result=run_solo_plan(args.task,context,logged,args.planner)
            elif getattr(args, "stage_candidate", False):
                from structured_patch import run_structured_patch
                result = run_structured_patch(args.task, context, args.rounds, logged, args.planner)
            else:
                result = run_loop(args.task, args.kind, context, args.rounds, logged, args.planner)
            if source_digest(private_context(project, args.context)) != context_hash:
                raise LoopError("Selected context changed during review; discard stale result.")
            result["models_called"] = record["model_calls_started"]
            result["job_id"] = args.job_id
            result["read_only_review"] = True
            result["sync_automatic"] = False
            if getattr(args, "stage_candidate", False) and result["status"] == "REVIEWED":
                from staging import stage_reviewed_patch
                if guard is not None:
                    guard()
                patch = result["proposal"]
                # Review approved this exact string. Never extract, repair or
                # execute model text. Only the preapproved scoped copy changes.
                patch_sha = hashlib.sha256(patch.encode()).hexdigest()
                candidate = ledger.root / (args.job_id + ".candidate")
                if source_digest(private_context(project, args.context)) != context_hash:
                    raise LoopError("Selected context changed before candidate staging.")
                stage = stage_reviewed_patch(project, args.context, patch, patch_sha, candidate_dir=candidate)
                if source_digest(private_context(project, args.context)) != context_hash:
                    raise LoopError("Selected context changed during candidate staging.")
                if guard is not None:
                    guard()
                result["review_status"] = result["status"]
                result["status"] = "CANDIDATE_STAGED"
                result["stage"] = stage
            if guard is not None:
                guard()
            output = ledger.root / (args.job_id + ".result.json")
            atomic_json(output, result)
            ledger.finish(record, result["status"])
            return {"job_id": args.job_id, "status": result["status"],
                    "model_calls_started": record["model_calls_started"],
                    "private_result": str(output), "project_changes": False}
        except JobQualityError as error:
            if source_digest(private_context(project,args.context))!=context_hash:
                ledger.finish(record,"FAILED")
                raise LoopError("Selected context changed during validation.")
            try:
                if guard is not None: guard()
            except Exception as cause:
                record["failure_code"]=failure_code(cause);ledger.finish(record,"FAILED");raise
            result={"job_id":args.job_id,"status":"QUALITY_LIMIT","quality_code":error.code,"models_called":record["model_calls_started"],"project_changes":False,"human_approval_required":True}
            atomic_json(ledger.root/(args.job_id+".result.json"),result)
            ledger.finish(record,"QUALITY_LIMIT")
            return {"job_id":args.job_id,"status":"QUALITY_LIMIT","model_calls_started":record["model_calls_started"],"project_changes":False}
        except ProviderTimeoutError as error:
            # Keep full reserved calls. Never reuse partial model output or retry this job.
            if not getattr(args,"independent_timeout",False):
                record["failure_code"]="PROVIDER_TIMEOUT";ledger.finish(record,"FAILED");raise
            try:
                if source_digest(private_context(project,args.context))!=context_hash or os.path.lexists(ledger.root/(args.job_id+".candidate")):
                    raise LoopError("Selected context changed or candidate exists during timeout.")
                if guard is not None: guard()
            except Exception as cause:
                record["failure_code"]=failure_code(cause);ledger.finish(record,"FAILED");raise
            result={"job_id":args.job_id,"status":"TECHNICAL_TIMEOUT","provider":error.provider,"failure_code":"PROVIDER_TIMEOUT","models_called":record["model_calls_started"],"project_changes":False}
            atomic_json(ledger.root/(args.job_id+".result.json"),result)
            ledger.finish(record,"TECHNICAL_TIMEOUT")
            return {"job_id":args.job_id,"status":"TECHNICAL_TIMEOUT","model_calls_started":record["model_calls_started"],"project_changes":False}
        except ProviderQuotaError as error:
            # Keep the original reservation and never replay an uncertain call.
            result={"job_id":args.job_id,"status":"PROVIDER_LIMIT","provider":error.provider,
                    "window":error.window,"reset_at":error.reset_at,"models_called":record["model_calls_started"],
                    "project_changes":False}
            atomic_json(ledger.root/(args.job_id+".result.json"),result)
            ledger.finish(record,"PROVIDER_LIMIT")
            return {"job_id":args.job_id,"status":"PROVIDER_LIMIT","provider":error.provider,
                    "window":error.window,"reset_at":error.reset_at,"model_calls_started":record["model_calls_started"],"project_changes":False}
        except KeyboardInterrupt:
            ledger.finish(record, "INTERRUPTED")
            raise
        except Exception as error:
            record["failure_code"]=failure_code(error)
            ledger.finish(record, "FAILED")
            raise


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--demo", action="store_true")
    mode.add_argument("--live", action="store_true",
                      help="Explicit consent to use model quota for specified task/context.")
    p.add_argument("--job-id", required=True)
    p.add_argument("--state-dir", type=Path, default=Path.home() / ".duoloop-jobs")
    p.add_argument("--status-dir", type=Path, help="Optional existing local synced folder.")
    p.add_argument("--daily-call-budget", type=int)
    p.add_argument("--project", default=".")
    p.add_argument("--context", action="append", default=[])
    p.add_argument("--planner", choices=("claude", "codex"), default="claude")
    p.add_argument("--kind", choices=("plan", "patch"), default="plan")
    p.add_argument("--rounds", type=int, choices=range(1, 4), default=1)
    p.add_argument("--timeout", type=int, choices=range(10, 181), default=90)
    p.add_argument("--claude-model", default="haiku")
    p.add_argument("--codex-model", default="gpt-6.1-terra")
    p.add_argument("task")
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = execute_job(args)
        print(json.dumps(result, indent=2))
        return 0 if result["status"] == "REVIEWED" else 2
    except (LoopError, OSError, ValueError, UnicodeError) as error:
        print(f"Review job stopped: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Review job interrupted; no automatic retry.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
