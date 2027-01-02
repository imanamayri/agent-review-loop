#!/usr/bin/env python3
"""Persistent local dispatcher for explicitly registered, prearmed review queues.

No model-generated commands, remote intake, repo writes, or deployment.
"""
import argparse
import contextlib
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import plistlib
import stat
import sys

from duoloop import LoopError, SENSITIVE_TEXT, checked_json, REVIEW_SCHEMA, QUALITY_CODES, FAILURE_CODES
from job_runner import atomic_json, now, MAX_LEDGER_BYTES
from queue_runner import (MANIFEST, MAX_MANIFEST, MANAGED, STOP, decode,
                          private_dir, safe_read, used_jobs, validate, job_max_calls, STATE, LEGACY_BATCH_CALLS, SCALED_BATCH_CALLS)
from scheduler import ARM, MAX_ARM, digest, stop, tick_with_heartbeat, plist, arm, check_snapshots, MAX_BATCH, MAX_SCALED_BATCH
import provider_budget as pb

REGISTRY = "controller.json"
HEARTBEAT = "CONTROLLER_STATUS.json"
MAX_REGISTRY = 128000
MAX_QUEUES = 100
MAX_GLOBAL_CALLS = 48
TERMINAL = {"REVIEWED", "CANDIDATE_STAGED", "ROUND_LIMIT", "NEEDS_CLARIFICATION", "SOLO_PROPOSED", "PROVIDER_LIMIT", "QUALITY_LIMIT", "TECHNICAL_TIMEOUT", "BLOCKED", "FAILED", "INTERRUPTED"}
OK = {"REVIEWED", "CANDIDATE_STAGED", "SOLO_PROPOSED"}
ACTIVE = {"active", "active_independent"}


def encoded(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def history_sha(history):
    return digest(encoded(history))


@contextlib.contextmanager
def lock(root):
    fd = os.open(root / "controller.lock", os.O_RDWR | os.O_CREAT |
                 getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) & 0o077:
            raise LoopError("Invalid controller lock.")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def registry(root):
    raw = safe_read(root / REGISTRY, MAX_REGISTRY)
    r = decode(raw)
    if (not isinstance(r, dict) or set(r) != {"version", "daily_call_budget", "queues"}
            or r["version"] != 1 or type(r["daily_call_budget"]) is not int
            or not 2 <= r["daily_call_budget"] <= MAX_GLOBAL_CALLS or not isinstance(r["queues"], list)
            or len(r["queues"]) > MAX_QUEUES):
        raise LoopError("Invalid controller registry.")
    for e in r["queues"]:
        if (not isinstance(e, dict) or set(e) != {"path", "mode", "manifest_sha256", "history_sha256", "arm_sha256"}
                or e["mode"] not in {"history"} | ACTIVE or not Path(e["path"]).is_absolute()):
            raise LoopError("Invalid queue registration.")
    return raw, r


def queue_facts(root, path):
    q = private_dir(path)
    if q == root or q in root.parents or root in q.parents:
        raise LoopError("Controller and queue must be separate.")
    raw = safe_read(q / MANIFEST, MAX_MANIFEST)
    data = validate(decode(raw))
    project = Path(data["project"]).resolve(strict=True)
    if project == root or project in root.parents or root in project.parents:
        raise LoopError("Controller cannot overlap a project.")
    history = used_jobs(q)
    ids = {j["id"] for j in data["jobs"]}
    if not set(history) <= ids:
        raise LoopError("History contains an unregistered job.")
    for record in history.values():
        if (record.get("status") not in TERMINAL | {"RUNNING"} or
                type(record.get("reservation")) is not int or not 0 <= record["reservation"] <= 6 or
                type(record.get("model_calls_started")) is not int or not 0 <= record["model_calls_started"] <= record["reservation"]):
            raise LoopError("Invalid job reservation.")
        dt.date.fromisoformat(record["day"])
    arm_raw = safe_read(q / ARM, MAX_ARM) if os.path.lexists(q / ARM) else None
    return q, raw, data, history, arm_raw


def check_independent(data):
    """Owner opts in; disjoint files are an additional necessary condition."""
    seen=set()
    for j in data["jobs"]:
        paths=set(j["context"])
        if paths & seen:
            raise LoopError("Independent batch source scopes overlap.")
        seen.update(paths)


def normal_rejection(q, job, record):
    """A valid terminal quality rejection or owner question is parked."""
    state=private_dir(q/STATE)
    result=decode(safe_read(state/(job["id"]+".result.json"),MAX_LEDGER_BYTES))
    rounds=job.get("rounds",1)
    status=record.get("status")
    calls=record.get("model_calls_started")
    prechecks=result.get("precheck_failures",0) if isinstance(result,dict) else None
    if (not isinstance(result,dict) or status not in {"ROUND_LIMIT","NEEDS_CLARIFICATION"} or record.get("phase")!="finished"
            or record.get("reservation")!=2*rounds or type(calls) is not int or not 2<=calls<=2*rounds
            or type(prechecks) is not int or not 0<=prechecks<rounds or (calls-prechecks)%2!=0
            or (status=="ROUND_LIMIT" and (calls!=2*rounds or prechecks))
            or result.get("status")!=status or result.get("job_id")!=job["id"]
            or result.get("models_called")!=calls or result.get("project_changes") is not False
            or result.get("read_only_review") is not True
            or result.get("human_approval_required") is not True
            or os.path.lexists(state/(job["id"]+".candidate"))
            or not isinstance(result.get("history"),list) or len(result["history"])!=(calls-prechecks)//2):
        raise LoopError("Unverified rejection; stop and inspect.")
    reviewer="claude" if job["planner"]=="codex" else "codex"
    for i, review in enumerate(result["history"],1):
        if (not isinstance(review,dict) or set(review)!={"round","planner","reviewer","verdict","findings"}
                or review["round"]!=i+prechecks or review["planner"]!=job["planner"] or review["reviewer"]!=reviewer
                or review["verdict"]!=("CLARIFY" if status=="NEEDS_CLARIFICATION" and i==len(result["history"]) else "REVISE")):
            raise LoopError("Unverified review result.")
        checked_json(json.dumps({"verdict":review["verdict"],"findings":review["findings"]}),REVIEW_SCHEMA)
        if any(SENSITIVE_TEXT.search(f) for f in review["findings"]):
            raise LoopError("Unsafe rejection findings.")
    return True


def verify_provider_limit(q,j,record):
    state=private_dir(q/STATE)
    result=decode(safe_read(state/(j["id"]+".result.json"),MAX_LEDGER_BYTES))
    if (not isinstance(result,dict) or set(result)!={"job_id","status","provider","window","reset_at","models_called","project_changes"}
            or result["job_id"]!=j["id"] or result["status"]!="PROVIDER_LIMIT" or result["provider"] not in pb.needed(j)
            or result["window"] not in pb.WINDOWS or result["project_changes"] is not False
            or result["models_called"]!=record["model_calls_started"] or record["reservation"]!=job_max_calls(j)
            or not 1<=record["model_calls_started"]<=record["reservation"] or record["phase"]!="finished"
            or os.path.lexists(state/(j["id"]+".candidate"))):
        raise LoopError("Invalid provider quota outcome.")
    pb.reset(result["reset_at"])
    return result


def verify_quality_limit(q,j,record):
    state=private_dir(q/STATE)
    result=decode(safe_read(state/(j["id"]+".result.json"),MAX_LEDGER_BYTES))
    if (not isinstance(result,dict) or result.get("status")!="QUALITY_LIMIT" or result.get("job_id")!=j["id"]
            or result.get("quality_code") not in QUALITY_CODES or result.get("project_changes") is not False
            or result.get("human_approval_required") is not True or result.get("models_called")!=record["model_calls_started"]
            or record["reservation"]!=job_max_calls(j) or record["phase"]!="finished"
            or not 1<=record["model_calls_started"]<=record["reservation"]
            or os.path.lexists(state/(j["id"]+".candidate"))):
        raise LoopError("Invalid quality-limit outcome.")
    return result


def verify_timeout(q,j,record):
    state=private_dir(q/STATE)
    result=decode(safe_read(state/(j["id"]+".result.json"),MAX_LEDGER_BYTES))
    if (not isinstance(result,dict) or set(result)!={"job_id","status","provider","failure_code","models_called","project_changes"}
            or result["job_id"]!=j["id"] or result["status"]!="TECHNICAL_TIMEOUT" or result["provider"] not in pb.needed(j)
            or result["failure_code"]!="PROVIDER_TIMEOUT" or result["project_changes"] is not False
            or result["models_called"]!=record["model_calls_started"] or record["reservation"]!=job_max_calls(j)
            or not 1<=record["model_calls_started"]<=record["reservation"] or record["phase"]!="finished"
            or os.path.lexists(state/(j["id"]+".candidate"))):
        raise LoopError("Invalid technical-timeout outcome.")
    return result


def check_rejections(e,q,data,history):
    for j in data["jobs"]:
        record=history.get(j["id"])
        if record is None or record.get("status") in OK:
            continue
        if record.get("status")=="TECHNICAL_TIMEOUT" and e["mode"]=="active_independent":
            verify_timeout(q,j,record)
            continue
        if record.get("status")=="QUALITY_LIMIT" and e["mode"]=="active_independent":
            verify_quality_limit(q,j,record)
            continue
        if record.get("status")=="PROVIDER_LIMIT" and e["mode"]=="active_independent":
            verify_provider_limit(q,j,record)
            continue
        if e["mode"]!="active_independent" or not normal_rejection(q,j,record):
            raise LoopError("Active batch needs inspection.")


def entry(root, path, mode):
    q, raw, data, history, arm_raw = queue_facts(root, path)
    if any(v["status"] == "RUNNING" for v in history.values()):
        raise LoopError("Queue still running; do not register or retry.")
    if mode == "history":
        if not history or not (set(history) == {j["id"] for j in data["jobs"]} or os.path.lexists(q / STOP)):
            raise LoopError("History-only registration requires completed or stopped work.")
    else:
        if mode not in ACTIVE:
            raise LoopError("Invalid registration mode.")
        if mode == "active_independent":
            check_independent(data)
        elif any(j.get("kind")=="solo_plan" for j in data["jobs"]) or data["daily_call_budget"] > LEGACY_BATCH_CALLS or len(data["jobs"]) > MAX_BATCH or sum(job_max_calls(j) for j in data["jobs"]) > LEGACY_BATCH_CALLS:
            raise LoopError("Larger batches require independent owner approval.")
        if arm_raw is None or os.path.lexists(q / STOP) or os.path.lexists(q / MANAGED):
            raise LoopError("Active registration requires an unused, locally armed queue.")
        ar = decode(arm_raw)
        if (not data["enabled"] or not all(j["approved"] for j in data["jobs"])
                or ar.get("manifest_sha256") != digest(raw) or
                dt.datetime.fromisoformat(ar["expires_at"]) <= dt.datetime.now(dt.timezone.utc)
                or any(v["status"] not in OK for v in history.values())
                or set(history) == {j["id"] for j in data["jobs"]}):
            raise LoopError("Active queue is not an eligible approved batch.")
    e = dict(path=str(q), mode=mode, manifest_sha256=digest(raw),
             history_sha256=history_sha(history), arm_sha256=digest(arm_raw) if arm_raw else None)
    return e, data, history


def inspect(root, r, *, running_path=None):
    records, ids, paths, facts = {}, set(), set(), []
    for e in r["queues"]:
        q, raw, data, history, arm_raw = queue_facts(root, e["path"])
        if (str(q) != e["path"] or q in paths or
                digest(raw) != e["manifest_sha256"] or
                (digest(arm_raw) if arm_raw else None) != e["arm_sha256"]
                or (str(q) != running_path and history_sha(history) != e["history_sha256"])):
            raise LoopError("Registered queue changed; stop and inspect.")
        if e["mode"] in ACTIVE:
            if e["mode"] == "active_independent":
                check_independent(data)
            marker = decode(safe_read(q / MANAGED, 4096))
            expected={"controller": str(root), "manifest_sha256": e["manifest_sha256"]}
            if e["mode"]=="active_independent":
                expected["mode"]="active_independent"
            if marker != expected:
                raise LoopError("Controller ownership changed.")
        current_ids = {j["id"] for j in data["jobs"]}
        if current_ids & ids:
            raise LoopError("Duplicate job ID across queues.")
        ids.update(current_ids); paths.add(q)
        if str(q) != running_path and any(v["status"] == "RUNNING" for v in history.values()):
            raise LoopError("Unexpected running job.")
        records.update(history)
        facts.append((e, q, data, history, arm_raw))
    # An unexpected mixed pending registry is not valid even if individual markers match.
    unfinished=[e for e,q,data,h,a in facts if e["mode"] in ACTIVE and set(h)!={j["id"] for j in data["jobs"]}]
    if len(unfinished)>1 and any(e["mode"]=="active_independent" for e in unfinished):
        raise LoopError("Independent batch unexpectedly overlaps another pending batch.")
    return facts, records, ids


def check_batch_isolation(facts, independent):
    # A new owner-approved independent batch must not coexist with pending
    # batches that have not been independently scoped. Conversely no later
    # batch is registered while the independent batch has pending work.
    for e,q,data,history,_ in facts:
        if e["mode"] in ACTIVE and set(history)!={j["id"] for j in data["jobs"]}:
            if independent or e["mode"]=="active_independent":
                raise LoopError("Finish or inspect the existing active batch before registering another.")



def exclusive_bytes(path, value):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY |
                 getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "wb") as file:
        file.write(value)
        file.flush()
        os.fsync(file.fileno())


def exclusive_json(path, value):
    exclusive_bytes(path,encoded(value)+b"\n")

def initialize(root, cap, histories=()):
    if type(cap) is not int or not 2 <= cap <= MAX_GLOBAL_CALLS:
        raise LoopError("Use a bounded daily budget (2–48).")
    root = private_dir(root, create=True)
    with lock(root):
        if os.path.lexists(root / STOP) or os.path.lexists(root / REGISTRY):
            raise LoopError("Controller already exists; preserve its history.")
        r = {"version":1,"daily_call_budget":cap,"queues":[]}
        for path in histories:
            e, _, _ = entry(root, path, "history")
            r["queues"].append(e)
        if len(r["queues"]) > MAX_QUEUES:
            raise LoopError("Too many queues.")
        inspect(root,r)
        exclusive_json(root / REGISTRY,r)
    return {"status":"INITIALIZED", "historical_queues":len(r["queues"]), "model_calls_started":0}


def register(root, path, get_answer=None, interactive=None):
    if interactive is None:
        interactive = sys.stdin.isatty() and sys.stdout.isatty()
    if not interactive:
        raise LoopError("Register requires explicit local approval in a terminal.")
    root=private_dir(root)
    with lock(root):
        raw,r=registry(root)
        if os.path.lexists(root / STOP) or len(r["queues"]) >= MAX_QUEUES:
            raise LoopError("Controller stopped or registry full.")
        facts, _, ids=inspect(root,r)
        check_batch_isolation(facts,False)
        e,data,history=entry(root,path,"active")
        if {j["id"] for j in data["jobs"]} & ids or any(x["path"] == e["path"] for x in r["queues"]):
            raise LoopError("Duplicate queue or job IDs.")
        code = "REGISTER " + digest(raw+encoded(e))[:12]
        print(json.dumps({"mode":"local armed batch only; private candidates; no project writes", "project":data["project"],
                          "jobs":[j for j in data["jobs"] if j["id"] not in history],
                          "global_daily_call_budget":r["daily_call_budget"]},indent=2))
        if (get_answer or input)(f"Type {code} to register, or Enter to cancel: ") != code:
            return {"status":"CANCELLED","model_calls_started":0}
        if os.path.lexists(root / STOP) or safe_read(root / REGISTRY,MAX_REGISTRY)!=raw or entry(root,path,"active")[0]!=e:
            raise LoopError("Scope changed during approval.")
        inspect(root,r)
        # Crash between writes leaves a blocked queue, never a self-running registration.
        exclusive_json(Path(e["path"])/MANAGED,{"controller":str(root),"manifest_sha256":e["manifest_sha256"]})
        r["queues"].append(e)
        inspect(root,r)
        atomic_json(root / REGISTRY,r)
    return {"status":"REGISTERED","model_calls_started":0}


def approve_batch(root, path, new_cap, hours=8, get_answer=None, interactive=None, *, independent=False, expected_registry=None):
    """One explicit local approval for a disabled batch and global cap.
    
    This never starts a call itself. The dispatcher alone executes the newly
    pinned, armed batch on a future tick. Every prior ledger is preserved.
    """
    if interactive is None:
        interactive = sys.stdin.isatty() and sys.stdout.isatty()
    if not interactive or type(hours) is not int or not 1 <= hours <= 48:
        raise LoopError("Approval requires local terminal and bounded expiry.")
    if type(new_cap) is not int or not 2 <= new_cap <= MAX_GLOBAL_CALLS:
        raise LoopError("Invalid global cap.")
    root=private_dir(root)
    with lock(root):
        old,r=registry(root)
        if expected_registry is not None and (old != expected_registry or new_cap != r["daily_call_budget"]):
            raise LoopError("Signed intake cannot change the approved registry or daily cap.")
        if os.path.lexists(root/STOP) or len(r["queues"]) >= MAX_QUEUES:
            raise LoopError("Controller stopped or registry full.")
        facts,records,ids=inspect(root,r)
        check_batch_isolation(facts,independent)
        q,raw,data,history,arm_raw=queue_facts(root,path)
        if (data["enabled"] or history or arm_raw is not None or
                os.path.lexists(q/STOP) or os.path.lexists(q/MANAGED) or
                not 1 <= len(data["jobs"]) <= (MAX_SCALED_BATCH if independent else MAX_BATCH) or
                any(j["approved"] for j in data["jobs"]) or
                any(x["path"] == str(q) for x in r["queues"]) or
                {j["id"] for j in data["jobs"]} & ids):
            raise LoopError("Only a new, disabled, unique batch can be approved.")
        if type(independent) is not bool:
            raise LoopError("Invalid independence setting.")
        if independent:
            check_independent(data)
        elif any(j.get("kind")=="solo_plan" for j in data["jobs"]):
            raise LoopError("Solo work requires an explicitly independent controller batch.")
        check_snapshots(data)
        day=now()[:10]
        previous=reserved(records,day)
        planned=sum(job_max_calls(j) for j in data["jobs"])
        if planned>(SCALED_BATCH_CALLS if independent else LEGACY_BATCH_CALLS) or previous+planned>new_cap:
            raise LoopError("Requested batch exceeds today's total reservations.")
        code="APPROVE "+digest(old+raw+encoded({"queue":str(q),"cap":new_cap,"hours":hours,"day":day,"independent":independent}))[:12]
        print(json.dumps({"mode":"local approved plans or private candidate staging only; no project writes, execution or paid overage",
                          "independent_jobs":independent,
                          "on_round_limit":"quarantine this job; continue only independent approved jobs" if independent else "stop all",
                          "previous_global_cap":r["daily_call_budget"],"new_global_cap":new_cap,
                          "prior_calls_reserved_today":previous,"max_new_calls":planned,"expires_in_hours":hours,
                          "project":data["project"],"jobs":data["jobs"]},indent=2))
        if (get_answer or input)(f"Type {code} to authorize this specific batch and cap, or Enter to cancel: ")!=code:
            return {"status":"CANCELLED","model_calls_started":0}
        if (os.path.lexists(root/STOP) or os.path.lexists(q/STOP) or now()[:10]!=day or
                safe_read(root/REGISTRY,MAX_REGISTRY)!=old or safe_read(q/MANIFEST,MAX_MANIFEST)!=raw or
                used_jobs(q) or os.path.lexists(q/ARM) or os.path.lexists(q/MANAGED)):
            raise LoopError("Scope changed during approval.")
        inspect(root,r);check_snapshots(data)
        exact_arm="ARM "+digest(raw+str(hours).encode())[:12]
        result=arm(q,hours,get_answer=lambda _:exact_arm,interactive=True,scaled=independent)
        if result["status"]!="ARMED":
            raise LoopError("Batch not armed.")
        if os.path.lexists(root/STOP) or now()[:10]!=day or safe_read(root/REGISTRY,MAX_REGISTRY)!=old:
            raise LoopError("Controller changed; armed batch not registered.")
        e,_,_=entry(root,q,"active_independent" if independent else "active")
        marker={"controller":str(root),"manifest_sha256":e["manifest_sha256"]}
        if independent:
            marker["mode"]="active_independent"
        exclusive_json(q/MANAGED,marker)
        r["daily_call_budget"]=new_cap;r["queues"].append(e)
        inspect(root,r)
        atomic_json(root/REGISTRY,r)
        return {"status":"REGISTERED","model_calls_started":0,"max_new_calls":planned,
                "daily_call_budget":new_cap,"prior_calls_reserved_today":previous}


def recover_independent(root, path, hours=8, get_answer=None, interactive=None):
    """Explicit local recovery of an old fail-closed, ordinary rejection.

    Never start a model call here. Preserve prior ledgers, failed job IDs,
    STOP markers, original arm and registry in private recovery records.
    """
    if interactive is None:
        interactive=sys.stdin.isatty() and sys.stdout.isatty()
    if not interactive or type(hours) is not int or not 1<=hours<=48:
        raise LoopError("Recovery requires local terminal and bounded expiry.")
    root=private_dir(root)
    q=private_dir(path)
    with lock(root):
        old,r=registry(root)
        # Old releases wrote empty STOP markers for both ordinary and manual
        # halts. Require an affirmative human acknowledgement regardless.
        if safe_read(root/STOP,4096)!=b"" or safe_read(q/STOP,4096)!=b"":
            raise LoopError("Unexpected STOP marker; inspect manually.")
        facts,records,_=inspect(root,r)
        matches=[f for f in facts if f[1]==q]
        if len(matches)!=1:
            raise LoopError("Queue is not registered.")
        e,_,data,h,ar=matches[0]
        if e["mode"]!="active" or any(f[0]["mode"] in ACTIVE and f[1]!=q and
                set(f[3])!={j["id"] for j in f[2]["jobs"]} for f in facts):
            raise LoopError("Recovery only for a single previously active batch.")
        rejected=[j for j in data["jobs"] if h.get(j["id"],{}).get("status")=="ROUND_LIMIT"]
        pending=[j for j in data["jobs"] if j["id"] not in h]
        if len(rejected)!=1 or not pending or any(v["status"] not in OK|{"ROUND_LIMIT"} for v in h.values()):
            raise LoopError("Only one ordinary failed job and untouched pending jobs are eligible.")
        failed=rejected[0]
        # Verify the original scheduling report, not a remote status.
        heartbeat=decode(safe_read(q/"SCHEDULER_STATUS.json",32000))
        if (not isinstance(heartbeat,dict) or heartbeat.get("status")!="ROUND_LIMIT"
                or heartbeat.get("job_id")!=failed["id"] or heartbeat.get("project_changes") is not False):
            raise LoopError("Original scheduler rejection cannot be established.")
        check_independent(data)
        normal_rejection(q,failed,h[failed["id"]])
        check_snapshots(data,{j["id"] for j in pending})
        arm_data=decode(ar)
        if (not isinstance(arm_data,dict) or set(arm_data)!={"version","manifest_sha256","expires_at","max_calls"}
                or arm_data["version"]!=1 or arm_data["manifest_sha256"]!=e["manifest_sha256"]
                or arm_data["max_calls"]!=sum(job_max_calls(j) for j in data["jobs"])
                or sum(v["reservation"] for v in h.values())+sum(job_max_calls(j) for j in pending)>arm_data["max_calls"]):
            raise LoopError("Original arm or reservation is inconsistent.")
        day=now()[:10]
        planned=sum(job_max_calls(j) for j in pending)
        total=reserved(records,day)
        if total+planned>r["daily_call_budget"]:
            raise LoopError("Today's preserved reservations cannot fit recovery.")
        result_raw=safe_read(q/STATE/(failed["id"]+".result.json"),MAX_LEDGER_BYTES)
        marker_raw=safe_read(q/MANAGED,4096)
        heartbeat_raw=safe_read(q/"SCHEDULER_STATUS.json",32000)
        proposal={"queue":str(q),"failed_job":failed["id"],"result_sha256":digest(result_raw),
                  "review_findings":decode(result_raw)["history"][-1]["findings"],
                  "pending_jobs":pending,"original_history_sha256":history_sha(h),
                  "reserved_today":total,"max_new_calls":planned,"cap_unchanged":r["daily_call_budget"],
                  "expires_in_hours":hours,"utc_day":day,
                  "requires_owner_confirmation":"Review the failed job and confirm it is an ordinary quality issue and neither STOP was a safety or manual stop. Remaining jobs must be independent."}
        code="RECOVER "+digest(old+ar+marker_raw+heartbeat_raw+encoded(proposal))[:12]
        print(json.dumps(proposal,indent=2))
        if (get_answer or input)(f"Type {code} to reauthorize ONLY those untouched independent jobs, or Enter to cancel: ")!=code:
            return {"status":"CANCELLED","model_calls_started":0}
        if (now()[:10]!=day or safe_read(root/REGISTRY,MAX_REGISTRY)!=old
                or safe_read(q/ARM,MAX_ARM)!=ar or safe_read(q/MANAGED,4096)!=marker_raw
                or used_jobs(q)!=h or safe_read(q/STOP,4096)!=b"" or safe_read(root/STOP,4096)!=b""
                or safe_read(q/STATE/(failed["id"]+".result.json"),MAX_LEDGER_BYTES)!=result_raw
                or safe_read(q/"SCHEDULER_STATUS.json",32000)!=heartbeat_raw):
            raise LoopError("Recovery scope changed.")
        inspect(root,r)
        check_snapshots(data,{j["id"] for j in pending})
        # Keep root STOP as the last barrier until all other durable records
        # are updated. Any partial failure remains stopped and inspectable.
        name="recovery-"+code.split()[1]
        archive=root/name
        archive.mkdir(mode=0o700)
        queue_archive=q/name
        queue_archive.mkdir(mode=0o700)
        exclusive_json(archive/"reviewed-recovery.json",proposal)
        exclusive_bytes(archive/"previous-registry.json",old)
        exclusive_bytes(queue_archive/"previous-arm.json",ar)
        exclusive_bytes(queue_archive/"previous-marker.json",marker_raw)
        exclusive_bytes(queue_archive/"previous-heartbeat.json",heartbeat_raw)
        # An expiry is a new bounded authorization for the unchanged manifest;
        # the aggregate cap and historical reservations are never reset.
        arm_data["expires_at"]=(dt.datetime.now(dt.timezone.utc)+dt.timedelta(hours=hours)).isoformat()
        atomic_json(q/ARM,arm_data)
        e["mode"]="active_independent"
        e["arm_sha256"]=digest(safe_read(q/ARM,MAX_ARM))
        atomic_json(q/MANAGED,{"controller":str(root),"manifest_sha256":e["manifest_sha256"],"mode":"active_independent"})
        atomic_json(root/REGISTRY,r)
        inspect(root,r)
        check_rejections(e,q,data,h)
        # Both original empty markers are moved, never discarded; any
        # newly created STOP after the move is honored by the next tick.
        os.rename(q/STOP,queue_archive/STOP)
        if os.path.lexists(q/STOP):
            raise LoopError("New local stop requested during recovery.")
        os.rename(root/STOP,archive/STOP)
        return {"status":"RECOVERED","model_calls_started":0,"max_new_calls":planned,
                "reserved_today":total,"daily_call_budget":r["daily_call_budget"],
                "pending_jobs":len(pending)}


def retire_and_approve(root, stopped_path, new_path, new_cap, hours=8,
                       get_answer=None, interactive=None, *, technical=False):
    """Retire an inspected blocked batch unchanged and approve a new one.

    Nothing from the blocked proposal is executed. All unstarted tasks
    transferred to the new batch must retain their exact source snapshot and
    task definition under fresh IDs. Old STOP and every old reservation stay.
    """
    if interactive is None:
        interactive=sys.stdin.isatty() and sys.stdout.isatty()
    if not interactive or type(hours) is not int or not 1<=hours<=48 or type(new_cap) is not int or not 2<=new_cap<=MAX_GLOBAL_CALLS:
        raise LoopError("Explicit local bounded approval required.")
    root=private_dir(root)
    stopped=private_dir(stopped_path)
    with lock(root):
        old,r=registry(root)
        if safe_read(root/STOP,4096)!=b"" or safe_read(stopped/STOP,4096)!=b"" or len(r["queues"])>=MAX_QUEUES:
            raise LoopError("Expected private stop records are missing.")
        facts,records,ids=inspect(root,r)
        found=[f for f in facts if f[1]==stopped]
        if len(found)!=1 or any(f[0]["mode"] in ACTIVE and f[1]!=stopped and set(f[3])!={j["id"] for j in f[2]["jobs"]} for f in facts):
            raise LoopError("Cannot retire while other work is pending.")
        e,_,old_data,h,ar=found[0]
        if e["mode"] not in ACTIVE:
            raise LoopError("Not an active stopped batch.")
        failed_status="FAILED" if technical else "BLOCKED"
        blocked=[j for j in old_data["jobs"] if h.get(j["id"],{}).get("status")==failed_status]
        pending=[j for j in old_data["jobs"] if j["id"] not in h]
        if len(blocked)!=1 or any(v["status"] not in OK|{"ROUND_LIMIT","NEEDS_CLARIFICATION","PROVIDER_LIMIT","QUALITY_LIMIT","TECHNICAL_TIMEOUT",failed_status} for v in h.values()):
            raise LoopError("Unexpected stopped history; manual inspection required.")
        failed=blocked[0]
        heartbeat_raw=safe_read(stopped/"SCHEDULER_STATUS.json",32000)
        heartbeat=decode(heartbeat_raw)
        if not isinstance(heartbeat,dict) or heartbeat.get("project_changes") is not False:
            raise LoopError("Cannot verify stopped outcome.")
        if technical:
            from controller_mirror import events
            if heartbeat.get("status")!="STOPPED_INSPECT_LEDGER" or not any(ev["job_id"]==failed["id"] and ev["status"]=="STOPPED_INSPECT_LEDGER" for ev in events(root)):
                raise LoopError("Technical stop lacks independently recorded local evidence.")
        elif heartbeat.get("status")!="BLOCKED" or heartbeat.get("job_id")!=failed["id"]:
            raise LoopError("Cannot verify blocked outcome.")
        for j in old_data["jobs"]:
            if h.get(j["id"],{}).get("status") in {"ROUND_LIMIT","NEEDS_CLARIFICATION"}:
                normal_rejection(stopped,j,h[j["id"]])
            elif h.get(j["id"],{}).get("status")=="PROVIDER_LIMIT":
                verify_provider_limit(stopped,j,h[j["id"]])
            elif h.get(j["id"],{}).get("status")=="QUALITY_LIMIT":
                verify_quality_limit(stopped,j,h[j["id"]])
            elif h.get(j["id"],{}).get("status")=="TECHNICAL_TIMEOUT":
                verify_timeout(stopped,j,h[j["id"]])
        state=private_dir(stopped/STATE)
        result_path=state/(failed["id"]+".result.json")
        result_raw=safe_read(result_path,MAX_LEDGER_BYTES) if os.path.lexists(result_path) else b""
        if os.path.lexists(state/(failed["id"]+".candidate")):
            raise LoopError("A failed candidate exists; inspect it privately before retirement.")
        if technical:
            # Unknown or partially failed provider work must not be replayed.
            # The operator explicitly closes it; all original selected files
            # must still match. Any unverified mutation stops retirement.
            check_snapshots(old_data)
            findings=["Technical failure recorded; exact underlying cause may be unavailable in the old runner. The failed job will not be retried or applied. Confirm the new work is independent."]
        else:
            result=decode(result_raw)
            if (not isinstance(result,dict) or result.get("status")!="BLOCKED" or result.get("job_id")!=failed["id"]
                    or result.get("project_changes") is not False or not isinstance(result.get("history"),list)
                    or not result["history"] or not isinstance(result["history"][-1],dict) or result["history"][-1].get("verdict")!="BLOCKED"):
                raise LoopError("Blocked result is not verified.")
            findings=result["history"][-1].get("findings")
            checked_json(json.dumps({"verdict":"BLOCKED","findings":findings}),REVIEW_SCHEMA)
            if any(SENSITIVE_TEXT.search(f) for f in findings):
                raise LoopError("Potential secret in blocked findings; inspect separately.")
        q,raw,data,history,arm_raw=queue_facts(root,new_path)
        if (data["enabled"] or history or arm_raw is not None or os.path.lexists(q/STOP) or os.path.lexists(q/MANAGED)
                or not 1<=len(data["jobs"])<=MAX_SCALED_BATCH or any(j["approved"] for j in data["jobs"])
                or any(x["path"]==str(q) for x in r["queues"]) or {j["id"] for j in data["jobs"]}&ids
                or data["project"]!=old_data["project"]):
            raise LoopError("New independent batch must be disabled and unique in the same project.")
        check_independent(data)
        def identity(j):
            return {k:v for k,v in j.items() if k not in {"id","approved"}}
        if any(j["task"]==completed["task"] and j["context_sha256"]==completed["context_sha256"]
               for j in data["jobs"] for completed in old_data["jobs"] if completed["id"] in h):
            raise LoopError("Do not replay a previously started task unchanged.")
        if any(sum(identity(j)==identity(p) for j in data["jobs"])!=1 for p in pending):
            raise LoopError("Untouched jobs must transfer exactly once with unchanged snapshots.")
        check_snapshots(old_data,{j["id"] for j in pending})
        check_snapshots(data)
        day=now()[:10]
        previous=reserved(records,day)
        planned=sum(job_max_calls(j) for j in data["jobs"])
        if planned>SCALED_BATCH_CALLS or previous+planned>new_cap:
            raise LoopError("New batch exceeds aggregate preserved reservations.")
        details={"mode":"Retire old blocked batch; do not retry failed jobs or use their proposals; independent explicitly selected new jobs only",
                 "failed_job":failed["id"],"failed_status":failed_status,"findings":findings,"blocked_result_sha256":digest(result_raw),
                 "old_queue":str(stopped),"new_queue":str(q),"prior_calls_reserved_today":previous,
                 "new_global_cap":new_cap,"max_new_calls":planned,"expires_in_hours":hours,
                 "utc_day":day,"project":data["project"],"jobs":data["jobs"],
                 "owner_confirmation":"The blocked proposal remains rejected and any rights/safety concern unresolved; the stop was inspected and these other jobs are independent. Never authorize a bypass."}
        code="RETIRE-APPROVE "+digest(old+raw+heartbeat_raw+encoded(details))[:12]
        print(json.dumps(details,indent=2))
        if (get_answer or input)(f"Type {code} to retire and approve only these new jobs, or Enter to cancel: ")!=code:
            return {"status":"CANCELLED","model_calls_started":0}
        if (now()[:10]!=day or safe_read(root/REGISTRY,MAX_REGISTRY)!=old or safe_read(stopped/STOP,4096)!=b""
                or safe_read(root/STOP,4096)!=b"" or safe_read(q/MANIFEST,MAX_MANIFEST)!=raw
                or safe_read(stopped/"SCHEDULER_STATUS.json",32000)!=heartbeat_raw
                or (safe_read(result_path,MAX_LEDGER_BYTES) if os.path.lexists(result_path) else b"")!=result_raw
                or used_jobs(q) or os.path.lexists(q/ARM) or os.path.lexists(q/STOP) or os.path.lexists(q/MANAGED)):
            raise LoopError("Scope changed during approval.")
        inspect(root,r);check_snapshots(data)
        archive=root/("retirement-"+code.split()[1])
        archive.mkdir(mode=0o700)
        exclusive_json(archive/"reviewed-retirement.json",details)
        exclusive_bytes(archive/"previous-registry.json",old)
        exact_arm="ARM "+digest(raw+str(hours).encode())[:12]
        if arm(q,hours,get_answer=lambda _:exact_arm,interactive=True,scaled=True)["status"]!="ARMED":
            raise LoopError("New batch not armed.")
        if now()[:10]!=day or safe_read(root/REGISTRY,MAX_REGISTRY)!=old:
            raise LoopError("Controller changed during arming.")
        new_entry,_,_=entry(root,q,"active_independent")
        exclusive_json(q/MANAGED,{"controller":str(root),"manifest_sha256":new_entry["manifest_sha256"],"mode":"active_independent"})
        e["mode"]="history"
        r["queues"].append(new_entry)
        r["daily_call_budget"]=new_cap
        inspect(root,r)
        atomic_json(root/REGISTRY,r)
        inspect(root,r)
        # Original failed queue and its STOP are untouched. Root STOP is
        # retained as evidence and removed from the active name only last.
        os.rename(root/STOP,archive/STOP)
        return {"status":"RETIRED_AND_REGISTERED","model_calls_started":0,"max_new_calls":planned,
                "prior_calls_reserved_today":previous,"daily_call_budget":new_cap,"jobs":len(data["jobs"])}


def reserved(records, day):
    return sum(v["reservation"] for v in records.values() if v["day"]==day)


def reserved_per_provider(facts,day):
    out={p:0 for p in pb.PROVIDERS}
    for _,q,data,history,_ in facts:
        for j in data["jobs"]:
            rec=history.get(j["id"])
            if not rec or rec["day"]!=day:
                continue
            if j.get("kind")=="solo_plan":
                out[j["planner"]]+=rec["reservation"]
            else:
                if rec["reservation"]%2:
                    raise LoopError("Paired reservation is inconsistent.")
                for p in pb.PROVIDERS:
                    out[p]+=rec["reservation"]//2
    return out


def tick(root, runner=None):
    root=private_dir(root)
    def report(status, *, question=None, **extra):
        value={"status":status,"checked_at":now(),"project_changes":False,**extra}
        atomic_json(root/HEARTBEAT,value)
        from controller_mirror import CONFIG as MIRROR_CONFIG, record, mirror
        try:
            record(root,value,question)
            if os.path.lexists(root/MIRROR_CONFIG):
                mirror(root)
        except (LoopError,OSError,ValueError,TypeError,KeyError):
            print("Controller alert projection failed; private ledger remains authoritative.",file=sys.stderr)
        return value
    try:
        with lock(root):
            if os.path.lexists(root/STOP):
                return report("PAUSED")
            raw,r=registry(root)
            facts,records,_=inspect(root,r)
            day=now()[:10]
            total=reserved(records,day)
            provider_blocks=pb.blocked(pb.read(root))
            waiting=[]
            for e,q,data,history,arm_raw in facts:
                if e["mode"]=="history":
                    continue
                if os.path.lexists(q/STOP):
                    raise LoopError("Active batch needs inspection.")
                check_rejections(e,q,data,history)
                if dt.datetime.fromisoformat(decode(arm_raw)["expires_at"]) <= dt.datetime.now(dt.timezone.utc):
                    continue
                pending=[j for j in data["jobs"] if j["id"] not in history]
                if not pending:
                    continue
                independent=e["mode"]=="active_independent"
                eligible=[j for j in pending if not (pb.needed(j)&set(provider_blocks))] if independent else [pending[0]] if not (pb.needed(pending[0])&set(provider_blocks)) else []
                if not eligible:
                    waiting.extend((p,w,v) for j in pending for p in (pb.needed(j)&set(provider_blocks)) for w,v in provider_blocks[p].items())
                    continue
                j=next((x for x in eligible if total+job_max_calls(x)<=r["daily_call_budget"]),eligible[0])
                required=job_max_calls(j)
                if total+required>r["daily_call_budget"]:
                    return report("WAIT_DAILY_BUDGET",reserved_today=total,daily_call_budget=r["daily_call_budget"])
                def guard():
                    if (os.path.lexists(root/STOP) or now()[:10]!=day or safe_read(root/REGISTRY,MAX_REGISTRY)!=raw):
                        raise LoopError("Controller scope, budget day, or stop state changed.")
                    _, current, _=inspect(root,r,running_path=str(q))
                    if e["mode"]=="active_independent":
                        check_rejections(e,q,data,history)
                    if pb.needed(j)&set(pb.blocked(pb.read(root))):
                        raise LoopError("Provider pause changed during job; stop without retry.")
                    if reserved(current,day)>r["daily_call_budget"]:
                        raise LoopError("Global budget exhausted.")
                guard()
                value=tick_with_heartbeat(q,runner,controller_guard=guard,
                                          independent=independent,selected_job_id=j["id"] if independent else None)
                after=used_jobs(q)
                if any(after.get(k)!=v for k,v in history.items()):
                    raise LoopError("Previously completed history changed.")
                if set(after)-set(history) not in (set(),{j["id"]}):
                    raise LoopError("Unexpected new job in ledger.")
                e["history_sha256"]=history_sha(after)
                atomic_json(root/REGISTRY,r)
                _,records,_=inspect(root,r)
                provider_event={}
                if value["status"]=="PROVIDER_LIMIT" and independent:
                    result=verify_provider_limit(q,j,after[j["id"]])
                    pause=pb.pause(root,result["provider"],result["window"],result["reset_at"],"provider_limit")
                    provider_event={"provider":result["provider"],"window":result["window"],"reset_at":pause["reset_at"],"observed_at":pause["observed_at"]}
                elif value["status"] in {"ROUND_LIMIT","NEEDS_CLARIFICATION","QUALITY_LIMIT","TECHNICAL_TIMEOUT"} and independent:
                    if os.path.lexists(root/STOP) or os.path.lexists(q/STOP):
                        raise LoopError("Stop requested during rejection.")
                    check_rejections(e,q,data,after)
                    if value["status"]=="TECHNICAL_TIMEOUT":
                        verify_timeout(q,j,after[j["id"]])
                        provider_event["failure_code"]="PROVIDER_TIMEOUT"
                        # One isolated timeout may park its job; recurring timeout in the same batch stops all.
                        if sum(v.get("status")=="TECHNICAL_TIMEOUT" for v in after.values())>=2: stop(root)
                elif value["status"] not in OK | {"WAIT_DAILY_BUDGET","EXPIRED","BATCH_COMPLETE"}:
                    stop(root)
                question=None
                if value["status"]=="NEEDS_CLARIFICATION":
                    private_result=decode(safe_read(q/STATE/(j["id"]+".result.json"),MAX_LEDGER_BYTES))
                    question=private_result["history"][-1]["findings"][0]
                if value["status"]=="QUALITY_LIMIT":
                    provider_event["quality_code"]=verify_quality_limit(q,j,after[j["id"]])["quality_code"]
                if after.get(j["id"],{}).get("status")=="FAILED":
                    provider_event["failure_code"]=after[j["id"]].get("failure_code","UNKNOWN_LOCAL_FAILURE")
                current_facts,_,_=inspect(root,r)
                return report(value["status"],question=question,job_id=j["id"],reserved_today=reserved(records,day),
                              reserved_by_provider=reserved_per_provider(current_facts,day),daily_call_budget=r["daily_call_budget"],**provider_event)
            if waiting:
                p,w,v=sorted(waiting,key=lambda row:(row[0],row[1]))[0]
                return report("WAIT_PROVIDER_BUDGET",provider=p,window=w,reset_at=v["reset_at"],observed_at=v["observed_at"],reserved_today=total,reserved_by_provider=reserved_per_provider(facts,day),daily_call_budget=r["daily_call_budget"])
            return report("IDLE",reserved_today=total,reserved_by_provider=reserved_per_provider(facts,day),daily_call_budget=r["daily_call_budget"])
    except BlockingIOError:
        # Another controller tick owns the lock; don't overwrite its heartbeat.
        return {"status":"BUSY","project_changes":False}
    except (LoopError,OSError,ValueError,TypeError,KeyError):
        stop(root)
        return report("NEEDS_INSPECTION")


def launch_plist(root, python, script, interval=300, path_env=None):
    value=plistlib.loads(plist(root,python,script,interval,path_env))
    value["Label"]=value["Label"].replace(".review.",".controller.")
    value["ProgramArguments"][2]="--controller-dir"
    value["RunAtLoad"]=True
    return plistlib.dumps(value)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--controller-dir",type=Path,required=True)
    sub=p.add_subparsers(dest="cmd",required=True)
    init=sub.add_parser("init")
    init.add_argument("--daily-call-budget",type=int,required=True)
    init.add_argument("--history",type=Path,action="append",default=[])
    reg=sub.add_parser("register")
    reg.add_argument("--queue-dir",required=True,type=Path)
    approve=sub.add_parser("approve-batch")
    approve.add_argument("--queue-dir",required=True,type=Path)
    approve.add_argument("--daily-call-budget",required=True,type=int)
    approve.add_argument("--hours",type=int,default=8)
    approve.add_argument("--independent",action="store_true",help="Owner confirms tasks are independent and disjoint; ordinary REVISE exhaustion does not stop other jobs.")
    recover=sub.add_parser("recover-independent")
    recover.add_argument("--queue-dir",required=True,type=Path)
    recover.add_argument("--hours",type=int,default=8)
    retire=sub.add_parser("retire-and-approve")
    retire.add_argument("--stopped-queue",required=True,type=Path)
    retire.add_argument("--queue-dir",required=True,type=Path)
    retire.add_argument("--daily-call-budget",required=True,type=int)
    retire.add_argument("--hours",type=int,default=8)
    retire.add_argument("--technical",action="store_true",help="Retire a locally verified unresolved technical failure without retrying it; all original source snapshots must match.")
    pause_p=sub.add_parser("pause-provider")
    pause_p.add_argument("--provider",choices=sorted(pb.PROVIDERS),required=True)
    pause_p.add_argument("--window",choices=sorted(pb.WINDOWS),required=True)
    pause_p.add_argument("--until",help="Exact ISO timestamp with time zone; omit for indefinite pause.")
    resume_p=sub.add_parser("resume-provider")
    resume_p.add_argument("--provider",choices=sorted(pb.PROVIDERS),required=True)
    resume_p.add_argument("--window",choices=sorted(pb.WINDOWS),required=True)
    sub.add_parser("tick"); sub.add_parser("stop")
    preview=sub.add_parser("plist-preview");preview.add_argument("--interval",type=int,default=300)
    args=p.parse_args(argv)
    try:
        root=args.controller_dir
        if args.cmd=="init":
            result=initialize(root,args.daily_call_budget,args.history)
        elif args.cmd=="register":
            result=register(root,args.queue_dir)
        elif args.cmd=="approve-batch":
            result=approve_batch(root,args.queue_dir,args.daily_call_budget,args.hours,independent=args.independent)
        elif args.cmd=="recover-independent":
            result=recover_independent(root,args.queue_dir,args.hours)
        elif args.cmd=="retire-and-approve":
            result=retire_and_approve(root,args.stopped_queue,args.queue_dir,args.daily_call_budget,args.hours,technical=args.technical)
        elif args.cmd=="pause-provider":
            root=private_dir(root)
            with lock(root):
                result={"status":"PROVIDER_PAUSED",**pb.pause(root,args.provider,args.window,args.until)}
        elif args.cmd=="resume-provider":
            root=private_dir(root)
            if not sys.stdin.isatty() or not sys.stdout.isatty(): raise LoopError("Local confirmation required.")
            with lock(root):
                code="RESUME "+args.provider+" "+args.window
                print("Confirm that the provider allowance has actually become available; no paid credits are authorized.")
                if input(f"Type {code}, or Enter to cancel: ")!=code:
                    result={"status":"CANCELLED"}
                else:
                    pb.resume(root,args.provider,args.window);result={"status":"PROVIDER_RESUMED"}
        elif args.cmd=="tick":
            from signed_intake import process as process_inbox
            process_inbox(root)
            result=tick(root)
        elif args.cmd=="stop":
            stop(private_dir(root));result={"status":"PAUSED"}
        else:
            registry(private_dir(root))
            sys.stdout.buffer.write(launch_plist(root,sys.executable,__file__,args.interval))
            return 0
        print(json.dumps(result,indent=2))
        return 2 if result["status"] in {"CANCELLED","NEEDS_INSPECTION"} else 0
    except (LoopError,OSError,ValueError,TypeError,KeyError):
        print("Controller stopped; inspect privately. No automatic retry.",file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
