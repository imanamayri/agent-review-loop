#!/usr/bin/env python3
"""Private controller status projection. Never imports remote instructions."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import sys

from duoloop import LoopError, safe_question, QUALITY_CODES, FAILURE_CODES
from job_runner import atomic_json, now, JOB_ID, MAX_LEDGER_BYTES
from queue_runner import private_dir, safe_read, decode, STOP, STATE
import provider_budget as pb

CONFIG="controller-mirror.json"
EVENTS="controller-events.json"
OUTPUT="DUOLOOP_CONTROLLER.json"
MAX_BYTES=128000
STOPS={"BLOCKED","NEEDS_INSPECTION","STOPPED_INSPECT_LEDGER","ROUND_LIMIT","NEEDS_CLARIFICATION",
       "WAIT_DAILY_BUDGET","WAIT_PROVIDER_BUDGET","PROVIDER_LIMIT","QUALITY_LIMIT","TECHNICAL_TIMEOUT","PAUSED","OCCUPIED_OR_INTERRUPTED","FAILED","INTERRUPTED"}
STATES=STOPS|{"IDLE","REVIEWED","CANDIDATE_STAGED","SOLO_PROPOSED","EXPIRED","BATCH_COMPLETE"}

def sha(raw): return hashlib.sha256(raw).hexdigest()

def events(root):
    p=root/EVENTS
    if not os.path.lexists(p):
        return []
    value=decode(safe_read(p,MAX_BYTES))
    if not isinstance(value,list) or len(value)>100:
        raise LoopError("Invalid local event history.")
    seen=set()
    for e in value:
        if (not isinstance(e,dict) or not {"event_id","status","at","job_id"}<=set(e) or not set(e)<={"event_id","status","at","job_id","question","provider","window","reset_at","observed_at","quality_code","failure_code"}
                or not isinstance(e["event_id"],str) or len(e["event_id"])!=64
                or any(c not in "0123456789abcdef" for c in e["event_id"]) or e["event_id"] in seen
                or e["status"] not in STOPS or not isinstance(e["at"],str) or len(e["at"])>40
                or (e["job_id"] is not None and (not isinstance(e["job_id"],str) or not JOB_ID.fullmatch(e["job_id"])))
                or ("question" in e and (e["status"]!="NEEDS_CLARIFICATION" or not safe_question(e["question"])))):
            raise LoopError("Invalid event record.")
        if "quality_code" in e and e["quality_code"] not in QUALITY_CODES: raise LoopError("Unknown quality category.")
        if "failure_code" in e and e["failure_code"] not in FAILURE_CODES: raise LoopError("Unknown failure category.")
        if "provider" in e:
            if e["status"] not in {"WAIT_PROVIDER_BUDGET","PROVIDER_LIMIT"} or e["provider"] not in pb.PROVIDERS or e.get("window") not in pb.WINDOWS:
                raise LoopError("Invalid provider event.")
            pb.reset(e.get("reset_at"));pb.aware(e.get("observed_at"))
        seen.add(e["event_id"])
    return value

def record(root,value,question=None):
    if value["status"] not in STOPS:
        return
    job=value.get("job_id")
    if job is not None and (not isinstance(job,str) or not JOB_ID.fullmatch(job)):
        raise LoopError("Invalid event job ID.")
    if os.path.lexists(root/STOP):
        if safe_read(root/STOP,4096)!=b"":
            raise LoopError("Invalid local stop marker.")
        marker=(root/STOP).stat()
        key=f"stop:{marker.st_ino}:{marker.st_mtime_ns}"
    elif value["status"] in {"WAIT_PROVIDER_BUDGET","PROVIDER_LIMIT"}:
        if value.get("provider") not in pb.PROVIDERS or value.get("window") not in pb.WINDOWS:
            raise LoopError("Invalid provider event.")
        pb.reset(value.get("reset_at"));pb.aware(value.get("observed_at"))
        key=f"provider:{value['provider']}:{value['window']}:{value['observed_at']}"
    elif value["status"]=="WAIT_DAILY_BUDGET":
        key=f"budget:{value['checked_at'][:10]}"
    elif job:
        key=f"job:{job}:{value['status']}"
    else:
        key=f"controller:{value['status']}:{value['checked_at'][:10]}"
    digest=sha(key.encode())
    previous=events(root)
    if any(e["event_id"]==digest for e in previous):
        return
    event={"event_id":digest,"status":value["status"],"at":value["checked_at"],"job_id":job}
    for k,allowed in (("quality_code",QUALITY_CODES),("failure_code",FAILURE_CODES)):
        if k in value:
            if value[k] not in allowed: raise LoopError("Unknown diagnostic category.")
            event[k]=value[k]
    if value.get("provider") is not None:
        for k in ("provider","window","reset_at","observed_at"): event[k]=value[k]
    if value["status"]=="NEEDS_CLARIFICATION" and safe_question(question):
        event["question"]=question
    # Retain the latest 100 distinct events; capacity is well above the
    # maximum permitted daily reservations. No raw model output is exported.
    atomic_json(root/EVENTS,(previous+[event])[-100:])

def destination(root,path):
    from controller import registry, inspect
    path=Path(path).expanduser()
    if path.is_symlink() or not path.is_dir() or path.stat().st_uid!=os.getuid():
        raise LoopError("Dedicated user-owned status folder required.")
    target=path.resolve(strict=True)
    _,r=registry(root)
    facts,_,_=inspect(root,r)
    forbidden=[root]+[p for e,q,data,h,a in facts for p in (q,Path(data["project"]).resolve())]
    if any(target==p or p in target.parents or target in p.parents for p in forbidden):
        raise LoopError("Status folder overlaps private controller, queue or project.")
    return target

def project(root,include_questions=False):
    hb=decode(safe_read(root/"CONTROLLER_STATUS.json",32000))
    if (not isinstance(hb,dict) or hb.get("status") not in STATES or hb.get("project_changes") is not False
            or not isinstance(hb.get("checked_at"),str) or len(hb["checked_at"])>40):
        raise LoopError("Invalid controller heartbeat.")
    out={"version":1,"checked_at":hb["checked_at"],"status":hb["status"],"project_changes":False}
    for k in ("reserved_today","daily_call_budget"):
        if k in hb:
            if type(hb[k]) is not int or not 0<=hb[k]<=100:
                raise LoopError("Invalid budget status.")
            out[k]=hb[k]
    if "job_id" in hb:
        if not isinstance(hb["job_id"],str) or not JOB_ID.fullmatch(hb["job_id"]):
            raise LoopError("Invalid heartbeat ID.")
        out["job_id"]=hb["job_id"]
    if "reserved_by_provider" in hb:
        counts=hb["reserved_by_provider"]
        if not isinstance(counts,dict) or set(counts)!=pb.PROVIDERS or any(type(v) is not int or not 0<=v<=100 for v in counts.values()):
            raise LoopError("Invalid provider accounting.")
        out["reserved_by_provider"]=counts
    for k,allowed in (("quality_code",QUALITY_CODES),("failure_code",FAILURE_CODES)):
        if k in hb:
            if hb[k] not in allowed: raise LoopError("Invalid diagnostic category.")
            out[k]=hb[k]
    if "provider" in hb:
        if hb["provider"] not in pb.PROVIDERS or hb.get("window") not in pb.WINDOWS: raise LoopError("Invalid provider heartbeat.")
        pb.reset(hb.get("reset_at"));pb.aware(hb.get("observed_at"))
        for k in ("provider","window","reset_at","observed_at"): out[k]=hb[k]
    out["events"]=[{k:v for k,v in e.items() if k!="question" or include_questions} for e in events(root)]
    return out

def configure(root,target,include_questions=False):
    root=private_dir(root)
    target=destination(root,target)
    if os.path.lexists(root/CONFIG) or os.path.lexists(target/OUTPUT):
        raise LoopError("Mirror already configured; inspect instead of replacing it.")
    if type(include_questions) is not bool:
        raise LoopError("Invalid question projection setting.")
    fd=os.open(root/CONFIG,os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,"O_NOFOLLOW",0),0o600)
    with os.fdopen(fd,"w") as f:
        json.dump({"version":1,"destination":str(target),"last_sha256":None,"include_questions":include_questions},f)
    return mirror(root)

def mirror(root):
    root=private_dir(root)
    conf=decode(safe_read(root/CONFIG,4096))
    if (not isinstance(conf,dict) or set(conf)!={"version","destination","last_sha256","include_questions"}
            or conf["version"]!=1 or type(conf["include_questions"]) is not bool):
        raise LoopError("Invalid controller mirror config.")
    # The destination was explicitly validated at configuration. A broken
    # execution registry must not prevent a redacted safety-stop alert.
    p=Path(conf["destination"])
    if p.is_symlink() or not p.is_dir() or p.stat().st_uid!=os.getuid():
        raise LoopError("Invalid pinned controller mirror destination.")
    target=p.resolve(strict=True)
    if target==root or root in target.parents or target in root.parents or str(target)!=conf["destination"]:
        raise LoopError("Mirror target moved.")
    path=target/OUTPUT
    data=project(root,conf["include_questions"])
    raw=(json.dumps(data,ensure_ascii=False,indent=2,sort_keys=True)+"\n").encode()
    if len(raw)>MAX_BYTES:
        raise LoopError("Controller projection too large.")
    if os.path.lexists(path):
        if path.is_symlink() or not path.is_file() or path.stat().st_size>MAX_BYTES:
            raise LoopError("Unexpected projection file.")
        old=path.read_bytes()
        if old==raw:
            if conf["last_sha256"]!=sha(raw):
                conf["last_sha256"]=sha(raw);atomic_json(root/CONFIG,conf)
            return {"status":"UNCHANGED"}
        if conf["last_sha256"]!=sha(old):
            raise LoopError("External projection change; do not overwrite.")
        atomic_json(path,data)
    else:
        if conf["last_sha256"] is not None:
            raise LoopError("Projection removed externally; inspect.")
        fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY|getattr(os,"O_NOFOLLOW",0),0o600)
        with os.fdopen(fd,"wb") as f: f.write(raw)
    if path.read_bytes()!=raw:
        raise LoopError("Projection readback differs.")
    conf["last_sha256"]=sha(raw)
    atomic_json(root/CONFIG,conf)
    return {"status":"PROJECTED"}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--controller-dir",type=Path,required=True)
    cmds=p.add_subparsers(dest="cmd",required=True)
    c=cmds.add_parser("configure")
    c.add_argument("--destination",type=Path,required=True)
    c.add_argument("--include-questions",action="store_true")
    cmds.add_parser("sync")
    args=p.parse_args()
    try:
        r=configure(args.controller_dir,args.destination,args.include_questions) if args.cmd=="configure" else mirror(args.controller_dir)
        print(json.dumps(r))
        return 0
    except (LoopError,OSError,ValueError,TypeError,KeyError):
        print("Controller projection stopped; inspect privately.",file=sys.stderr)
        return 1

if __name__=="__main__":
    sys.exit(main())
