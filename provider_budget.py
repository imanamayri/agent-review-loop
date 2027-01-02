"""Conservative per-provider availability state; no billing or quota probing."""
import datetime as dt
import json
import os

from duoloop import LoopError
from job_runner import atomic_json, now
from queue_runner import safe_read, decode, private_dir

FILENAME="provider-windows.json"
PROVIDERS={"claude","codex"}
WINDOWS={"session","weekly","model","unknown"}

def aware(value):
    if not isinstance(value,str) or len(value)>40:
        raise LoopError("Expected an exact timezone-aware reset timestamp.")
    date=dt.datetime.fromisoformat(value)
    if date.tzinfo is None:
        raise LoopError("Reset timestamp must include time zone.")
    return date.astimezone(dt.timezone.utc)

def reset(value):
    if value is None:
        return None
    return aware(value).isoformat(timespec="seconds")

def read(root):
    root=private_dir(root)
    if not os.path.lexists(root/FILENAME):
        return {"version":1,"providers":{}}
    value=decode(safe_read(root/FILENAME,16000))
    if not isinstance(value,dict) or set(value)!={"version","providers"} or value["version"]!=1 or not isinstance(value["providers"],dict):
        raise LoopError("Invalid provider state.")
    for provider,windows in value["providers"].items():
        if provider not in PROVIDERS or not isinstance(windows,dict):
            raise LoopError("Invalid provider availability.")
        for window,entry in windows.items():
            if window not in WINDOWS or not isinstance(entry,dict) or set(entry)!={"reset_at","observed_at","reason"} or entry["reason"] not in {"operator","provider_limit"}:
                raise LoopError("Invalid window state.")
            reset(entry["reset_at"]);aware(entry["observed_at"])
    return value

def pause(root,provider,window,reset_at=None,reason="operator"):
    if provider not in PROVIDERS or window not in WINDOWS or reason not in {"operator","provider_limit"}:
        raise LoopError("Invalid provider budget window.")
    root=private_dir(root)
    value=read(root)
    windows=value["providers"].setdefault(provider,{})
    old=windows.get(window)
    until=reset(reset_at)
    # A provider report cannot shorten an operator-imposed pause, or replace
    # a known longer reset by a shorter one. No guessed reset.
    if reason=="provider_limit" and old:
        if old["reason"]=="operator" and (old["reset_at"] is None or aware(old["reset_at"])>dt.datetime.now(dt.timezone.utc)):
            return old
        if old["reset_at"] and until and aware(old["reset_at"])>aware(until):
            until=old["reset_at"]
    entry={"reset_at":until,"observed_at":now(),"reason":reason}
    windows[window]=entry
    atomic_json(root/FILENAME,value)
    return entry

def resume(root,provider,window):
    if provider not in PROVIDERS or window not in WINDOWS:
        raise LoopError("Unknown budget window.")
    root=private_dir(root)
    value=read(root)
    if window not in value["providers"].get(provider,{}):
        raise LoopError("No matching provider pause.")
    del value["providers"][provider][window]
    atomic_json(root/FILENAME,value)

def blocked(value,at=None):
    if at is None: at=dt.datetime.now(dt.timezone.utc)
    return {p:{w:e for w,e in windows.items() if e["reset_at"] is None or aware(e["reset_at"])>at}
            for p,windows in value["providers"].items()
            if any(e["reset_at"] is None or aware(e["reset_at"])>at for e in windows.values())}

def needed(job):
    return {job["planner"]} if job.get("kind")=="solo_plan" else PROVIDERS
