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

from duoloop import LoopError
from job_runner import atomic_json, now
from queue_runner import (MANIFEST, MAX_MANIFEST, MANAGED, STOP, decode,
                          private_dir, safe_read, used_jobs, validate, job_max_calls)
from scheduler import ARM, MAX_ARM, digest, stop, tick_with_heartbeat, plist

REGISTRY = "controller.json"
HEARTBEAT = "CONTROLLER_STATUS.json"
MAX_REGISTRY = 128000
MAX_QUEUES = 100
TERMINAL = {"REVIEWED", "CANDIDATE_STAGED", "ROUND_LIMIT", "BLOCKED", "FAILED", "INTERRUPTED"}
OK = {"REVIEWED", "CANDIDATE_STAGED"}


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
            or not 2 <= r["daily_call_budget"] <= 6 or not isinstance(r["queues"], list)
            or len(r["queues"]) > MAX_QUEUES):
        raise LoopError("Invalid controller registry.")
    for e in r["queues"]:
        if (not isinstance(e, dict) or set(e) != {"path", "mode", "manifest_sha256", "history_sha256", "arm_sha256"}
                or e["mode"] not in ("history", "active") or not Path(e["path"]).is_absolute()):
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


def entry(root, path, mode):
    q, raw, data, history, arm_raw = queue_facts(root, path)
    if any(v["status"] == "RUNNING" for v in history.values()):
        raise LoopError("Queue still running; do not register or retry.")
    if mode == "history":
        if not history or not (set(history) == {j["id"] for j in data["jobs"]} or os.path.lexists(q / STOP)):
            raise LoopError("History-only registration requires completed or stopped work.")
    else:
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
        if e["mode"] == "active":
            marker = decode(safe_read(q / MANAGED, 4096))
            if marker != {"controller": str(root), "manifest_sha256": e["manifest_sha256"]}:
                raise LoopError("Controller ownership changed.")
        current_ids = {j["id"] for j in data["jobs"]}
        if current_ids & ids:
            raise LoopError("Duplicate job ID across queues.")
        ids.update(current_ids); paths.add(q)
        if str(q) != running_path and any(v["status"] == "RUNNING" for v in history.values()):
            raise LoopError("Unexpected running job.")
        records.update(history)
        facts.append((e, q, data, history, arm_raw))
    return facts, records, ids


def exclusive_json(path, value):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY |
                 getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "wb") as file:
        file.write(encoded(value)+b"\n")
        file.flush()
        os.fsync(file.fileno())


def initialize(root, cap, histories=()):
    if type(cap) is not int or not 2 <= cap <= 6:
        raise LoopError("Use a bounded daily budget (2–6).")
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
        _, _, ids=inspect(root,r)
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


def reserved(records, day):
    return sum(v["reservation"] for v in records.values() if v["day"]==day)


def tick(root, runner=None):
    root=private_dir(root)
    def report(status, **extra):
        value={"status":status,"checked_at":now(),"project_changes":False,**extra}
        atomic_json(root/HEARTBEAT,value)
        return value
    try:
        with lock(root):
            if os.path.lexists(root/STOP):
                return report("PAUSED")
            raw,r=registry(root)
            facts,records,_=inspect(root,r)
            day=now()[:10]
            total=reserved(records,day)
            for e,q,data,history,arm_raw in facts:
                if e["mode"]=="history":
                    continue
                if any(v["status"] not in OK for v in history.values()) or os.path.lexists(q/STOP):
                    raise LoopError("Active batch needs inspection.")
                if dt.datetime.fromisoformat(decode(arm_raw)["expires_at"]) <= dt.datetime.now(dt.timezone.utc):
                    continue
                pending=[j for j in data["jobs"] if j["id"] not in history]
                if not pending:
                    continue
                j=pending[0]
                required=job_max_calls(j)
                if total+required>r["daily_call_budget"]:
                    return report("WAIT_DAILY_BUDGET",reserved_today=total,daily_call_budget=r["daily_call_budget"])
                def guard():
                    if (os.path.lexists(root/STOP) or now()[:10]!=day or safe_read(root/REGISTRY,MAX_REGISTRY)!=raw):
                        raise LoopError("Controller scope, budget day, or stop state changed.")
                    _, current, _=inspect(root,r,running_path=str(q))
                    if reserved(current,day)>r["daily_call_budget"]:
                        raise LoopError("Global budget exhausted.")
                guard()
                value=tick_with_heartbeat(q,runner,controller_guard=guard)
                after=used_jobs(q)
                if any(after.get(k)!=v for k,v in history.items()):
                    raise LoopError("Previously completed history changed.")
                if set(after)-set(history) not in (set(),{j["id"]}):
                    raise LoopError("Unexpected new job in ledger.")
                e["history_sha256"]=history_sha(after)
                atomic_json(root/REGISTRY,r)
                _,records,_=inspect(root,r)
                if value["status"] not in OK | {"WAIT_DAILY_BUDGET","EXPIRED","BATCH_COMPLETE"}:
                    stop(root)
                return report(value["status"],job_id=j["id"],reserved_today=reserved(records,day),
                              daily_call_budget=r["daily_call_budget"])
            return report("IDLE",reserved_today=total,daily_call_budget=r["daily_call_budget"])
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
    sub.add_parser("tick"); sub.add_parser("stop")
    preview=sub.add_parser("plist-preview");preview.add_argument("--interval",type=int,default=300)
    args=p.parse_args(argv)
    try:
        root=args.controller_dir
        if args.cmd=="init":
            result=initialize(root,args.daily_call_budget,args.history)
        elif args.cmd=="register":
            result=register(root,args.queue_dir)
        elif args.cmd=="tick":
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
