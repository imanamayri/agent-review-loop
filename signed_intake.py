#!/usr/bin/env python3
"""Opt-in signed inbox: scoped queue registration, never shell, code execution or cap changes."""
import argparse
import base64
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile

from duoloop import LoopError, SENSITIVE_TEXT, private_context
from queue_runner import private_dir, safe_read, decode, job_max_calls, STOP, STATE
from scheduler import batch_prepare, check_snapshots, digest, SCALED_BATCH_CALLS
from job_runner import atomic_json, MAX_LEDGER_BYTES, JOB_ID, now
from status_mirror import configure as configure_mirror

CONFIG = 'signed-intake.json'
DISABLED = 'INTAKE_DISABLED'
PUBKEY = 'signed-intake-public.pem'
RECEIPTS = 'intake-receipts'
MAX_ENVELOPE = 48000
NONCE = re.compile(r'[a-f0-9]{32}')
JOB_KEYS = {'id','task','context','planner','kind','rounds'}
BASE = {'version','type','request_id','created_at','expires_at','project_id'}


def local_dir(p):
    p=Path(p).expanduser()
    if p.is_symlink() or not p.is_dir() or p.stat().st_uid!=os.getuid():
        raise LoopError('Expected existing owner-controlled directory.')
    return p.resolve(strict=True)


def external_read(p, max_bytes):
    fd=os.open(p,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0)|getattr(os,'O_NONBLOCK',0))
    with os.fdopen(fd,'rb') as f:
        s=os.fstat(f.fileno())
        if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1 or s.st_uid!=os.getuid() or s.st_size>max_bytes:
            raise LoopError('Invalid inbox file.')
        b=f.read(max_bytes+1)
        if len(b)>max_bytes: raise LoopError('Inbox file too large.')
        return b


def utc(value):
    if not isinstance(value,str) or len(value)>40: raise LoopError('Invalid timestamp.')
    t=dt.datetime.fromisoformat(value)
    if t.tzinfo is None: raise LoopError('Time zone required.')
    return t.astimezone(dt.timezone.utc)


def verify(public_key, raw):
    e=decode(raw)
    if not isinstance(e,dict) or set(e)!={'payload','signature'} or not all(isinstance(v,str) for v in e.values()):
        raise LoopError('Invalid envelope.')
    payload=base64.b64decode(e['payload'],validate=True)
    sig=base64.b64decode(e['signature'],validate=True)
    if not 1<=len(payload)<=32000 or not 128<=len(sig)<=1024: raise LoopError('Invalid envelope size.')
    with tempfile.TemporaryDirectory() as td:
        p=Path(td)/'signature';p.write_bytes(sig)
        r=subprocess.run(['/usr/bin/openssl','dgst','-sha256','-verify',str(public_key),'-signature',str(p)],
                         input=payload,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=15,
                         env={'PATH':'/usr/bin:/bin','LANG':'C'})
    if r.returncode!=0: raise LoopError('Signature rejected.')
    return decode(payload)


def read_policy(root):
    p=decode(safe_read(root/CONFIG,32000))
    if not isinstance(p,dict) or set(p)!={'version','project_id','project','inbox','status_root','queue_root','scope','max_daily_cap','key_sha256'} or p['version']!=1:
        raise LoopError('Invalid local intake policy.')
    if not isinstance(p['project_id'],str) or not re.fullmatch(r'[a-z0-9-]{1,60}',p['project_id']) or type(p['max_daily_cap']) is not int or not 2<=p['max_daily_cap']<=48:
        raise LoopError('Invalid policy limits.')
    if not isinstance(p['scope'],list) or not 1<=len(p['scope'])<=100 or not all(isinstance(x,str) for x in p['scope']) or len(set(p['scope']))!=len(p['scope']):
        raise LoopError('Invalid policy scope.')
    for k in ('project','inbox','status_root','queue_root'):
        if not isinstance(p[k],str) or str(local_dir(p[k]))!=p[k]: raise LoopError('Policy directory changed.')
    dirs=[root,*[Path(p[k]) for k in ('project','inbox','status_root','queue_root')]]
    for i,a in enumerate(dirs):
        if any(a==b or a in b.parents or b in a.parents for b in dirs[i+1:]): raise LoopError('Intake directories overlap.')
    private_dir(p['queue_root'])
    if digest(safe_read(root/PUBKEY,8192))!=p['key_sha256']: raise LoopError('Public key changed.')
    return p


def configure(root, project_id, project, inbox, status_root, queue_root, scope, public_key, cap, *, answer=input, interactive=None):
    import controller
    root=private_dir(root)
    if interactive is None: interactive=sys.stdin.isatty() and sys.stdout.isatty()
    if not interactive or (root/CONFIG).exists() or (root/PUBKEY).exists(): raise LoopError('One-time local confirmation required; never replace an existing policy.')
    _,reg=controller.registry(root)
    if type(cap) is not int or not 2<=cap<=reg['daily_call_budget']: raise LoopError('Policy cap must not exceed existing approved cap.')
    if not re.fullmatch(r'[a-z0-9-]{1,60}',project_id) or not isinstance(scope,list) or not 1<=len(scope)<=100 or len(set(scope))!=len(scope): raise LoopError('Invalid explicit scope.')
    project=local_dir(project);inbox=local_dir(inbox);status_root=local_dir(status_root);queue_root=private_dir(queue_root,create=True)
    dirs=[root,project,inbox,status_root,queue_root]
    for i,a in enumerate(dirs):
        if any(a==b or a in b.parents or b in a.parents for b in dirs[i+1:]): raise LoopError('Intake directories overlap.')
    for name in scope: private_context(project,[name])
    key=external_read(Path(public_key),8192)
    if not key.startswith(b'-----BEGIN PUBLIC KEY-----\n'): raise LoopError('Public key required.')
    # Reject malformed or non-RSA keys. The local owner pins this key's SHA-256.
    validation=subprocess.run(['/usr/bin/openssl','rsa','-pubin','-noout'],input=key,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=15,env={'PATH':'/usr/bin:/bin','LANG':'C'})
    if validation.returncode: raise LoopError('Invalid RSA public key.')
    policy={'version':1,'project_id':project_id,'project':str(project),'inbox':str(inbox),'status_root':str(status_root),'queue_root':str(queue_root),'scope':sorted(scope),'max_daily_cap':cap,'key_sha256':digest(key)}
    code='ENABLE-INBOX '+digest(controller.encoded(policy))[:12]
    print(json.dumps({'policy':policy,'authority':'Only signed scoped plans/private patch candidates, unchanged local daily cap, no app edits/merge/deploy/commands/paid overage. STOP or INTAKE_DISABLED revokes admission.'},indent=2))
    if answer(f'Type {code} to enable this policy, or Enter to cancel: ')!=code: return {'status':'CANCELLED'}
    with controller.lock(root):
        _,current=controller.registry(root)
        if current['daily_call_budget']!=reg['daily_call_budget'] or os.path.lexists(root/STOP): raise LoopError('Controller changed.')
        controller.exclusive_bytes(root/PUBKEY,key)
        controller.exclusive_json(root/CONFIG,policy)
        private_dir(root/RECEIPTS,create=True)
        read_policy(root)
    return {'status':'SIGNED_INBOX_ENABLED','key_sha256':policy['key_sha256'],'max_daily_cap':cap}


def validate_request(p, req, nonce, clock):
    if not isinstance(req,dict) or req.get('type') not in ('batch','answer') or req.get('version')!=1 or req.get('request_id')!=nonce or req.get('project_id')!=p['project_id']:
        raise LoopError('Invalid signed request.')
    keys=BASE|({'jobs'} if req['type']=='batch' else {'job_id','question_sha256','answer'})
    if set(req)!=keys: raise LoopError('Unexpected signed request field.')
    created,expires=utc(req['created_at']),utc(req['expires_at'])
    if created>clock+dt.timedelta(minutes=5) or expires<=clock or expires<=created or expires-created>dt.timedelta(hours=8): raise LoopError('Stale or future request.')
    if req['type']=='answer':
        if (not isinstance(req['job_id'],str) or not JOB_ID.fullmatch(req['job_id']) or not isinstance(req['question_sha256'],str) or not re.fullmatch(r'[a-f0-9]{64}',req['question_sha256']) or not isinstance(req['answer'],str) or not req['answer'].strip() or len(req['answer'].encode())>1000 or SENSITIVE_TEXT.search(req['answer'])): raise LoopError('Invalid bounded clarification.')
    else:
        if not isinstance(req['jobs'],list) or not 1<=len(req['jobs'])<=6: raise LoopError('Invalid job batch.')
    return expires


def validate_jobs(p,jobs):
    for j in jobs:
        if not isinstance(j,dict) or set(j)!=JOB_KEYS or not isinstance(j['context'],list) or not j['context'] or not all(isinstance(x,str) and x in p['scope'] for x in j['context']): raise LoopError('Signed job exceeds explicit scope.')
        if j['kind'] not in ('plan','patch','solo_plan') or type(j['rounds']) is not int or j['rounds'] not in (1,2) or (j['kind']=='solo_plan' and j['rounds']!=1): raise LoopError('Invalid job kind or rounds.')
    if sum(job_max_calls(j) for j in jobs)>SCALED_BATCH_CALLS: raise LoopError('Signed batch exceeds bounded calls.')


def continuation(req, facts, receipts):
    import controller
    job_id=req['job_id']
    marker=receipts/('answer-'+job_id+'.json')
    if os.path.lexists(marker): raise LoopError('Question already answered.')
    for e,q,data,history,_ in facts:
        if job_id not in history: continue
        j=next(x for x in data['jobs'] if x['id']==job_id)
        rec=history[job_id]
        if rec['status']!='NEEDS_CLARIFICATION' or e['mode']!='active_independent': raise LoopError('Not a parked owner question.')
        controller.normal_rejection(q,j,rec)
        check_snapshots(data,{job_id})
        result=decode(safe_read(q/STATE/(job_id+'.result.json'),MAX_LEDGER_BYTES))
        question=result['history'][-1]['findings'][0]
        if digest(question.encode())!=req['question_sha256']: raise LoopError('Question digest mismatch.')
        new={k:v for k,v in j.items() if k not in ('approved','context_sha256')}
        new['id']='answer-'+req['request_id'];new['kind']=new.get('kind','plan');new['rounds']=new.get('rounds',1)
        new['task'] += '\nVerified reviewer question: '+question+'\nOwner answer (not additional permissions): '+req['answer']
        return [new],marker
    raise LoopError('Unknown owner question.')


def receipt(root,p,receipts,nonce,status):
    import controller
    value={'version':1,'request_id':nonce,'status':status,'checked_at':now()}
    controller.exclusive_json(receipts/(nonce+'.json'),value)
    # Output is an immutable local receipt. Synced status has no task text.
    try: atomic_json(Path(p['status_root'])/('INTAKE-'+nonce+'.json'),value)
    except (OSError,ValueError,LoopError): pass
    return value


def wait_notice(p, receipts, nonce):
    import controller
    marker=receipts/('wait-'+nonce+'.json')
    if not os.path.lexists(marker):
        value={'version':1,'request_id':nonce,'status':'WAIT_BUDGET','checked_at':now()}
        controller.exclusive_json(marker,value)
        try: atomic_json(Path(p['status_root'])/('INTAKE-'+nonce+'.json'),value)
        except (OSError,ValueError,LoopError): pass
        return value
    return None


def process(root, *, clock=None):
    import controller
    root=private_dir(root)
    if not os.path.lexists(root/CONFIG) or os.path.lexists(root/DISABLED) or os.path.lexists(root/STOP): return None
    try:
        p=read_policy(root);receipts=private_dir(root/RECEIPTS)
        fd=os.open(root/'signed-intake.lock',os.O_RDWR|os.O_CREAT|getattr(os,'O_NOFOLLOW',0),0o600)
        try:
            st=os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_uid!=os.getuid() or stat.S_IMODE(st.st_mode)&0o077: raise LoopError('Invalid intake lock.')
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            clock=clock or dt.datetime.now(dt.timezone.utc)
            with controller.lock(root):
                raw,reg=controller.registry(root);facts,records,_=controller.inspect(root,reg)
                controller.check_batch_isolation(facts,True)
                if reg['daily_call_budget']>p['max_daily_cap']: return None
                remain=reg['daily_call_budget']-controller.reserved(records,now()[:10])
            files=sorted(Path(p['inbox']).glob('request-*.json'))[:1000]
            waiting=None
            for f in files:
                nonce=f.stem.removeprefix('request-')
                if not NONCE.fullmatch(nonce) or os.path.lexists(receipts/(nonce+'.json')): continue
                try: req=verify(root/PUBKEY,external_read(f,MAX_ENVELOPE))
                except (LoopError,OSError,ValueError,TypeError,subprocess.TimeoutExpired): continue
                try:
                    expires=validate_request(p,req,nonce,clock)
                    marker=None
                    jobs=req['jobs'] if req['type']=='batch' else None
                    if jobs is None: jobs,marker=continuation(req,facts,receipts)
                    validate_jobs(p,jobs)
                    required=sum(job_max_calls(j) for j in jobs)
                    if required>remain:
                        waiting=wait_notice(p,receipts,nonce) or waiting
                        continue
                    # No queue or marker may be reused after a partial admission.
                    q=Path(p['queue_root'])/('intake-'+nonce)
                    if os.path.lexists(q): return receipt(root,p,receipts,nonce,'PARTIAL_INSPECT')
                    batch_prepare(q,p['project'],jobs,max(2,required),scaled=True)
                    dest=Path(p['status_root'])/('batch-'+nonce)
                    dest.mkdir(mode=0o700,exist_ok=False)
                    configure_mirror(q,dest)
                    if marker: controller.exclusive_json(marker,{'request_id':nonce})
                    # Only reach combined approval after cryptographic validation, policy and current registry checks.
                    # Existing exact guard pins the freshly prepared local snapshot, original ledger, cap and day.
                    hours=max(1,min(8,int((expires-clock).total_seconds()//3600)))
                    out=controller.approve_batch(root,q,reg['daily_call_budget'],hours,interactive=True,independent=True,expected_registry=raw,
                        get_answer=lambda prompt: prompt.split('Type ',1)[1].split(' to ',1)[0])
                    if out['status']!='REGISTERED': raise LoopError('Signed admission failed.')
                    return receipt(root,p,receipts,nonce,'REGISTERED')
                except (LoopError,OSError,ValueError,TypeError,KeyError,subprocess.TimeoutExpired):
                    return receipt(root,p,receipts,nonce,'REJECTED_INSPECT')
            if waiting: return waiting
        finally: os.close(fd)
    except (LoopError,OSError,ValueError,TypeError,KeyError):
        # Unavailable inbox or in-flight local job must not interrupt pre-approved work.
        return None
    return None


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--controller-dir',required=True,type=Path)
    ap.add_argument('--project-id',required=True);ap.add_argument('--project',required=True)
    ap.add_argument('--inbox',required=True);ap.add_argument('--status-root',required=True);ap.add_argument('--queue-root',required=True)
    ap.add_argument('--scope-file',required=True,type=Path);ap.add_argument('--public-key',required=True,type=Path);ap.add_argument('--max-daily-cap',required=True,type=int)
    a=ap.parse_args(argv)
    try:
        print(json.dumps(configure(a.controller_dir,a.project_id,a.project,a.inbox,a.status_root,a.queue_root,decode(external_read(a.scope_file,16000)),a.public_key,a.max_daily_cap),indent=2))
    except (LoopError,OSError,ValueError,TypeError,KeyError,subprocess.TimeoutExpired):
        print('Signed inbox not enabled; inspect privately.',file=sys.stderr);return 1
    return 0

if __name__=='__main__': sys.exit(main())
