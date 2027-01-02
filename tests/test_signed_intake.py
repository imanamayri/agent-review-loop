import base64
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO

import controller
import signed_intake as si
from duoloop import PROPOSAL_SCHEMA, ProviderTimeoutError, demo_runner
from queue_runner import STATE, STOP, used_jobs
from scheduler import batch_prepare


class SignedIntakeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.keydir=tempfile.TemporaryDirectory()
        cls.key=Path(cls.keydir.name)/'private.pem'
        cls.pub=Path(cls.keydir.name)/'public.pem'
        subprocess.run(['/usr/bin/openssl','genpkey','-algorithm','RSA','-pkeyopt','rsa_keygen_bits:2048','-out',str(cls.key)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        subprocess.run(['/usr/bin/openssl','pkey','-in',str(cls.key),'-pubout','-out',str(cls.pub)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    @classmethod
    def tearDownClass(cls): cls.keydir.cleanup()
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.base=Path(self.tmp.name)
        self.root=self.base/'control';self.project=self.base/'project';self.inbox=self.base/'inbox';self.status=self.base/'status';self.queues=self.base/'queues'
        for p in (self.project,self.inbox,self.status): p.mkdir()
        (self.project/'a.py').write_text('def a(): return 1\n');(self.project/'b.py').write_text('def b(): return 2\n')
        (self.project/'c.py').write_text('def c(): return 3\n')
        controller.initialize(self.root,12)
        with redirect_stdout(StringIO()):
            r=si.configure(self.root,'test',self.project,self.inbox,self.status,self.queues,['a.py','b.py'],self.pub,12,answer=lambda p:p.split('Type ')[1].split(' to ')[0],interactive=True)
        self.assertEqual(r['status'],'SIGNED_INBOX_ENABLED')
    def tearDown(self): self.tmp.cleanup()
    def job(self,id='sample-job',context=None,kind='plan',rounds=1):
        return {'id':id,'task':'Review only this test file','context':context or ['a.py'],'planner':'codex','kind':kind,'rounds':rounds}
    def request(self,n=1,jobs=None,**extra):
        ts=dt.datetime.now(dt.timezone.utc)
        r={'version':1,'type':'batch','project_id':'test','request_id':f'{n:032x}','created_at':ts.isoformat(),'expires_at':(ts+dt.timedelta(hours=4)).isoformat(),'jobs':jobs or [self.job()]}
        r.update(extra);return r
    def sign(self,request,tamper=False):
        raw=json.dumps(request,separators=(',',':'),sort_keys=True).encode()
        sig=subprocess.run(['/usr/bin/openssl','dgst','-sha256','-sign',str(self.key)],input=raw,check=True,capture_output=True).stdout
        if tamper: raw=raw.replace(b'Review only',b'Change scope')
        f=self.inbox/('request-'+request['request_id']+'.json')
        f.write_text(json.dumps({'payload':base64.b64encode(raw).decode(),'signature':base64.b64encode(sig).decode()}));return f
    def process(self):
        with redirect_stdout(StringIO()): return si.process(self.root)
    def test_signed_batch_registers_but_no_calls_and_replay_ignored(self):
        self.sign(self.request());r=self.process();self.assertEqual(r['status'],'REGISTERED')
        _,reg=controller.registry(self.root);self.assertEqual(reg['daily_call_budget'],12);self.assertEqual(len(reg['queues']),1)
        q=Path(reg['queues'][0]['path']);self.assertFalse(used_jobs(q));self.assertIsNone(self.process())
        self.assertEqual(controller.tick(self.root,demo_runner)['status'],'REVIEWED')
        self.assertIsNone(self.process());self.assertEqual(len(controller.registry(self.root)[1]['queues']),1)
        self.assertEqual((self.project/'a.py').read_text(),'def a(): return 1\n')
    def test_tampered_signature_no_queue_or_receipt(self):
        self.sign(self.request(),tamper=True);self.assertIsNone(self.process());self.assertEqual(controller.registry(self.root)[1]['queues'],[])
        self.assertEqual(list((self.root/si.RECEIPTS).iterdir()),[])
    def test_signed_outside_scope_is_rejected(self):
        self.sign(self.request(jobs=[self.job(context=['c.py'])]));self.assertEqual(self.process()['status'],'REJECTED_INSPECT');self.assertEqual(controller.registry(self.root)[1]['queues'],[])
    def test_expired_signed_request_is_not_run(self):
        past=dt.datetime.now(dt.timezone.utc)-dt.timedelta(hours=1)
        self.sign(self.request(created_at=(past-dt.timedelta(hours=1)).isoformat(),expires_at=past.isoformat()));self.assertEqual(self.process()['status'],'REJECTED_INSPECT')
    def test_manual_stop_blocks_intake(self):
        self.sign(self.request());(self.root/STOP).touch();self.assertIsNone(self.process());self.assertEqual(controller.registry(self.root)[1]['queues'],[])
    def test_disable_blocks_intake(self):
        self.sign(self.request());(self.root/si.DISABLED).touch();self.assertIsNone(self.process())
    def test_budget_not_raised(self):
        self.sign(self.request(jobs=[self.job(rounds=2),self.job('other-job',['b.py'],rounds=2)]));self.assertEqual(self.process()['status'],'REGISTERED')
        controller.tick(self.root,demo_runner);controller.tick(self.root,demo_runner)
        self.sign(self.request(2,jobs=[self.job('another',rounds=2),self.job('last-job',['b.py'],rounds=2)]));self.assertEqual(self.process()['status'],'WAIT_BUDGET');self.assertEqual(controller.registry(self.root)[1]['daily_call_budget'],12)
    def test_answer_verified_question_only_and_once(self):
        self.sign(self.request());self.assertEqual(self.process()['status'],'REGISTERED')
        def clarify(agent,prompt,schema):
            return {'proposal':'Test proposal'} if schema is PROPOSAL_SCHEMA else {'verdict':'CLARIFY','findings':['Which order should be used?']}
        self.assertEqual(controller.tick(self.root,clarify)['status'],'NEEDS_CLARIFICATION')
        req=self.request(2,type='answer',job_id='sample-job',question_sha256=hashlib.sha256(b'Which order should be used?').hexdigest(),answer='Keep original order.');req.pop('jobs')
        self.sign(req);self.assertEqual(self.process()['status'],'REGISTERED');self.assertEqual(controller.registry(self.root)[1]['daily_call_budget'],12)
        self.assertEqual(controller.tick(self.root,demo_runner)['status'],'REVIEWED')
        req['request_id']=f'{3:032x}';self.sign(req);self.assertEqual(self.process()['status'],'REJECTED_INSPECT')
    def test_timeout_parks_one_job_and_continues(self):
        self.sign(self.request(jobs=[self.job(),self.job('other-job',['b.py'])]));self.assertEqual(self.process()['status'],'REGISTERED')
        def timeout(agent,prompt,schema): raise ProviderTimeoutError(agent)
        r=controller.tick(self.root,timeout);self.assertEqual(r['status'],'TECHNICAL_TIMEOUT');self.assertFalse((self.root/STOP).exists())
        self.assertEqual(controller.tick(self.root,demo_runner)['status'],'REVIEWED')
    def test_repeated_timeout_stops_without_retry(self):
        self.sign(self.request(jobs=[self.job(),self.job('other-job',['b.py'])]));self.assertEqual(self.process()['status'],'REGISTERED')
        def timeout(agent,prompt,schema): raise ProviderTimeoutError(agent)
        self.assertEqual(controller.tick(self.root,timeout)['status'],'TECHNICAL_TIMEOUT')
        self.assertEqual(controller.tick(self.root,timeout)['status'],'TECHNICAL_TIMEOUT')
        self.assertTrue((self.root/STOP).exists());self.assertEqual(controller.tick(self.root,self.fail)['status'],'PAUSED')
    def test_signed_extra_cap_field_refused(self):
        self.sign(self.request(daily_call_budget=48));self.assertEqual(self.process()['status'],'REJECTED_INSPECT');self.assertEqual(controller.registry(self.root)[1]['daily_call_budget'],12)
    def test_answer_on_changed_context_refused(self):
        self.sign(self.request());self.assertEqual(self.process()['status'],'REGISTERED')
        def clarify(agent,prompt,schema):
            return {'proposal':'Test proposal'} if schema is PROPOSAL_SCHEMA else {'verdict':'CLARIFY','findings':['Which order should be used?']}
        self.assertEqual(controller.tick(self.root,clarify)['status'],'NEEDS_CLARIFICATION')
        (self.project/'a.py').write_text('def a(): return 42\n')
        req=self.request(2,type='answer',job_id='sample-job',question_sha256=hashlib.sha256(b'Which order should be used?').hexdigest(),answer='Keep original order.');req.pop('jobs')
        self.sign(req);self.assertEqual(self.process()['status'],'REJECTED_INSPECT')
        self.assertEqual(len(controller.registry(self.root)[1]['queues']),1)
    def test_wait_receipt_is_not_terminal_and_not_repeated(self):
        self.sign(self.request(jobs=[self.job(rounds=2),self.job('other-job',['b.py'],rounds=2)]));self.assertEqual(self.process()['status'],'REGISTERED')
        controller.tick(self.root,demo_runner);controller.tick(self.root,demo_runner)
        req=self.request(2,jobs=[self.job('another',rounds=2),self.job('last-job',['b.py'],rounds=2)]);self.sign(req)
        self.assertEqual(self.process()['status'],'WAIT_BUDGET');self.assertIsNone(self.process())
        self.assertFalse((self.root/si.RECEIPTS/(req['request_id']+'.json')).exists())
        self.assertTrue((self.root/si.RECEIPTS/('wait-'+req['request_id']+'.json')).exists())
