#!/usr/bin/env python3
"""One-way, redacted projection from a private queue into an explicit status folder."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import tempfile

from duoloop import LoopError
from job_runner import STATUS, atomic_json, JOB_ID
from queue_runner import STATE, MANIFEST, MAX_MANIFEST, safe_read, private_dir, decode, validate

CONFIG = "status-mirror.json"
OUTPUT = "DUOLOOP_STATUS.json"
MAX_BYTES = 64_000
JOB_STATES = {"RUNNING", "REVIEWED", "CANDIDATE_STAGED", "ROUND_LIMIT", "NEEDS_CLARIFICATION", "SOLO_PROPOSED", "PROVIDER_LIMIT", "QUALITY_LIMIT", "TECHNICAL_TIMEOUT", "BLOCKED", "FAILED", "INTERRUPTED"}
PHASES = {"starting", "finished", "needs_new_job", "claude_call", "codex_call", "claude_mock", "codex_mock"}
JOB_KEYS = {"id", "status", "phase", "started_at", "finished_at", "model_calls_started"}
HEARTBEAT_STATES = JOB_STATES | {"PAUSED", "NOT_ARMED", "EXPIRED", "WAIT_DAILY_BUDGET", "BATCH_COMPLETE",
                                  "STOPPED_INSPECT_LEDGER", "NEEDS_INSPECTION", "OCCUPIED_OR_INTERRUPTED",
                                  "NO_NEW_JOB", "DISABLED", "AWAITING_APPROVAL", "MANAGED_BY_CONTROLLER"}


def timestamp(value, optional=False):
    if optional and value is None:
        return None
    if not isinstance(value, str) or len(value) > 40:
        raise LoopError("Invalid status timestamp.")
    date=dt.datetime.fromisoformat(value)
    if date.tzinfo is None:
        raise LoopError("Status timestamp must identify a time zone.")
    return date.astimezone(dt.timezone.utc).isoformat(timespec="seconds")


def projection(root, allow_empty=False):
    root=private_dir(root)
    if not os.path.lexists(root/STATE):
        if not allow_empty:
            raise LoopError("Expected private execution state is missing.")
        # A newly prepared/armed queue has not run yet. Pin its empty projection
        # to its validated manifest timestamp, rather than inventing a job.
        validate(decode(safe_read(root/MANIFEST,MAX_MANIFEST)))
        stamp=dt.datetime.fromtimestamp((root/MANIFEST).stat().st_mtime,dt.timezone.utc).isoformat(timespec="seconds")
        raw={"updated_at":stamp,"jobs":[]}
    else:
        state=private_dir(root/STATE)
        raw=decode(safe_read(state/STATUS, MAX_BYTES))
    if not isinstance(raw,dict) or set(raw)!={"updated_at","jobs"} or not isinstance(raw["jobs"],list) or len(raw["jobs"])>20:
        raise LoopError("Unexpected status structure.")
    jobs=[]
    seen=set()
    for j in raw["jobs"]:
        if (not isinstance(j,dict) or set(j)!=JOB_KEYS or not isinstance(j["id"],str) or not JOB_ID.fullmatch(j["id"])
                or j["id"] in seen or j["status"] not in JOB_STATES or j["phase"] not in PHASES
                or type(j["model_calls_started"]) is not int or not 0<=j["model_calls_started"]<=6):
            raise LoopError("Invalid or nonredacted local status.")
        seen.add(j["id"])
        jobs.append({"id":j["id"],"status":j["status"],"phase":j["phase"],
                     "started_at":timestamp(j["started_at"]),"finished_at":timestamp(j["finished_at"],True),
                     "model_calls_started":j["model_calls_started"]})
    data={"version":1,"updated_at":timestamp(raw["updated_at"]),"jobs":jobs,
          "model_calls_started_total":sum(j["model_calls_started"] for j in jobs)}
    heartbeat=root/"SCHEDULER_STATUS.json"
    if os.path.lexists(heartbeat):
        hb=decode(safe_read(heartbeat,MAX_BYTES))
        if not isinstance(hb,dict) or hb.get("status") not in HEARTBEAT_STATES or hb.get("project_changes") is not False:
            raise LoopError("Unexpected scheduler status.")
        data["scheduler"]={"status":hb["status"],"checked_at":timestamp(hb.get("checked_at"))}
    return data


def hash_bytes(raw):
    return hashlib.sha256(raw).hexdigest()


def target_dir(root, destination):
    destination=Path(destination).expanduser()
    if destination.is_symlink() or not destination.is_dir():
        raise LoopError("Explicit existing nonsymlink status folder required.")
    target=destination.resolve(strict=True)
    if target==root or root in target.parents or target in root.parents:
        raise LoopError("Status folder cannot overlap the private queue.")
    data=validate(decode(safe_read(root/MANIFEST,MAX_MANIFEST)))
    project=Path(data["project"]).resolve(strict=True)
    if target==project or project in target.parents or target in project.parents:
        raise LoopError("Status folder cannot overlap the project.")
    st=target.stat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid!=os.getuid():
        raise LoopError("Status folder must be local and user-owned.")
    return target


def configure(root,destination):
    root=private_dir(root)
    target=target_dir(root,destination)
    config=root/CONFIG
    if os.path.lexists(config) or os.path.lexists(target/OUTPUT):
        raise LoopError("A mirror or destination file already exists; inspect instead of overwriting.")
    # Validate that the only source is the dedicated redacted status.
    initial_empty=not os.path.lexists(root/STATE)
    projection(root,allow_empty=initial_empty)
    fd=os.open(config,os.O_CREAT|os.O_EXCL|os.O_WRONLY|getattr(os,"O_NOFOLLOW",0),0o600)
    with os.fdopen(fd,"w",encoding="utf-8") as handle:
        json.dump({"version":1,"destination":str(target),"last_sha256":None,"initial_empty":initial_empty},handle)
    return mirror(root)


def mirror(root):
    root=private_dir(root)
    config=root/CONFIG
    config_raw=safe_read(config,4096)
    conf=decode(config_raw)
    if (not isinstance(conf,dict) or set(conf) not in ({"version","destination","last_sha256"},{"version","destination","last_sha256","initial_empty"}) or conf["version"]!=1
            or type(conf.get("initial_empty",False)) is not bool):
        raise LoopError("Invalid mirror config.")
    target=target_dir(root,conf["destination"])
    if str(target)!=conf["destination"]:
        raise LoopError("Destination moved.")
    path=target/OUTPUT
    data=projection(root,allow_empty=conf.get("initial_empty",False))
    had_empty=conf.get("initial_empty",False)
    if had_empty and os.path.lexists(root/STATE):
        conf["initial_empty"]=False
    raw=(json.dumps(data,ensure_ascii=True,sort_keys=True,indent=2)+"\n").encode()
    sha=hash_bytes(raw)
    if len(raw)>MAX_BYTES:
        raise LoopError("Status too large.")
    if os.path.lexists(path):
        if path.is_symlink() or not path.is_file() or path.stat().st_size>MAX_BYTES:
            raise LoopError("Refusing nonregular destination.")
        # Destination content is untrusted. Compare bytes only, never parse or follow instructions.
        current=path.read_bytes()
        if current==raw:
            if conf["last_sha256"]!=sha or had_empty!=conf.get("initial_empty",False):
                conf["last_sha256"]=sha
                atomic_json(config,conf)
            return {"status":"UNCHANGED","sha256":sha}
        if conf["last_sha256"] is None or hash_bytes(current)!=conf["last_sha256"]:
            raise LoopError("Destination changed outside mirror; no overwrite.")
    elif conf["last_sha256"] is not None:
        raise LoopError("Status file removed externally; no recreation without inspection.")
    if safe_read(config,4096)!=config_raw:
        raise LoopError("Mirror configuration changed.")
    # Exclusive initial creation, then replace only our previously verified status.
    tmp=None
    try:
        with tempfile.NamedTemporaryFile(dir=target,delete=False) as handle:
            tmp=Path(handle.name)
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        if conf["last_sha256"] is None:
            fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY|getattr(os,"O_NOFOLLOW",0),0o600)
            with os.fdopen(fd,"wb") as handle:
                handle.write(raw)
        else:
            if path.is_symlink() or hash_bytes(path.read_bytes())!=conf["last_sha256"]:
                raise LoopError("Destination changed during projection.")
            os.replace(tmp,path)
            tmp=None
        conf["last_sha256"]=sha
        atomic_json(config,conf)
        if path.read_bytes()!=raw:
            raise LoopError("Status readback differed.")
        return {"status":"PROJECTED","sha256":sha}
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--queue-dir",required=True,type=Path)
    sub=p.add_subparsers(dest="command",required=True)
    cfg=sub.add_parser("configure")
    cfg.add_argument("--destination",required=True,type=Path)
    sub.add_parser("sync")
    args=p.parse_args(argv)
    try:
        result=configure(args.queue_dir,args.destination) if args.command=="configure" else mirror(args.queue_dir)
        print(json.dumps(result,indent=2))
        return 0
    except (LoopError,OSError,ValueError,TypeError,KeyError):
        print("Status projection stopped; inspect privately. No project data or raw model output uploaded.",file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
