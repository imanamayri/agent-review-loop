import hashlib
import json
from pathlib import Path
import plistlib
import sys
import tempfile
import unittest

from controller import initialize, register, approve_batch, tick, launch_plist, registry, REGISTRY
from duoloop import LoopError, demo_runner, PROPOSAL_SCHEMA
from queue_runner import MANIFEST, MANAGED, STOP, choose, STATE, used_jobs
from scheduler import batch_prepare, arm, tick as standalone_tick
from job_runner import atomic_json, LEDGER

class ControllerTest(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.base=Path(self.tmp.name)
        self.root=self.base/"control"
        self.project=self.base/"project"
        self.project.mkdir()
        (self.project/"one.py").write_text("def one(): return 1\n")

    def tearDown(self):
        self.tmp.cleanup()

    def queue(self,name,id=None,rounds=1):
        q=self.base/name
        j={"id":id or name,"task":"Review sample source","context":["one.py"],"planner":"codex"}
        if rounds==2:
            j.update(kind="patch",rounds=2)
        batch_prepare(q,self.project,[j],4)
        code="ARM "+hashlib.sha256((q/MANIFEST).read_bytes()+b"24").hexdigest()[:12]
        arm(q,24,get_answer=lambda _:code,interactive=True)
        return q

    def add(self,q):
        return register(self.root,q,get_answer=lambda prompt:prompt.split("Type ")[1].split(" to")[0],interactive=True)

    def test_idle_import_preserves_history_and_never_calls(self):
        q=self.queue("old")
        standalone_tick(q,demo_runner)
        before=(q/STATE/LEDGER).read_bytes()
        initialize(self.root,4,[q])
        out=tick(self.root,self.fail)
        self.assertEqual(out["status"],"IDLE")
        self.assertEqual(out["reserved_today"],2)
        self.assertEqual((q/STATE/LEDGER).read_bytes(),before)
        self.assertFalse((q/MANAGED).exists())

    def test_global_budget_and_duplicate_ownership(self):
        q1=self.queue("q1"); q2=self.queue("q2"); q3=self.queue("q3")
        initialize(self.root,4)
        self.add(q1);self.add(q2);self.add(q3)
        self.assertEqual(standalone_tick(q1,self.fail)["status"],"MANAGED_BY_CONTROLLER")
        self.assertEqual(choose(q1,run=True,runner=self.fail)["status"],"MANAGED_BY_CONTROLLER")
        self.assertEqual(tick(self.root,demo_runner)["status"],"REVIEWED")
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],4)
        self.assertEqual(tick(self.root,self.fail)["status"],"WAIT_DAILY_BUDGET")
        self.assertFalse(used_jobs(q3))
        self.assertEqual((self.project/"one.py").read_text(),"def one(): return 1\n")

    def test_prior_reservation_counts_even_when_only_two_calls_used(self):
        q=self.queue("reviewed",rounds=2)
        def mock(agent,prompt,schema):
            return {"proposal":json.dumps({"edits":[{"path":"one.py","old":"return 1","new":"return 2"}]})} if schema is PROPOSAL_SCHEMA else {"verdict":"APPROVED","findings":[]}
        self.assertEqual(standalone_tick(q,mock)["status"],"CANDIDATE_STAGED")
        self.assertEqual(used_jobs(q)["reviewed"]["model_calls_started"],2)
        initialize(self.root,4,[q]);new=self.queue("next");self.add(new)
        self.assertEqual(tick(self.root,self.fail)["status"],"WAIT_DAILY_BUDGET")
        self.assertFalse(used_jobs(new))

    def test_duplicate_job_rejected(self):
        q1=self.queue("q1","same");q2=self.queue("q2","same")
        initialize(self.root,4);self.add(q1)
        with self.assertRaises(LoopError):
            self.add(q2)
        self.assertFalse((q2/MANAGED).exists())

    def test_history_tamper_stops_before_new_call(self):
        q=self.queue("old");standalone_tick(q,demo_runner)
        initialize(self.root,4,[q]);new=self.queue("next");self.add(new)
        data=json.loads((q/STATE/LEDGER).read_text());data["jobs"].clear()
        atomic_json(q/STATE/LEDGER,data)
        self.assertEqual(tick(self.root,self.fail)["status"],"NEEDS_INSPECTION")
        self.assertTrue((self.root/STOP).exists())

    def test_stop_and_empty_or_cancelled_register(self):
        initialize(self.root,4)
        q=self.queue("new")
        self.assertEqual(register(self.root,q,get_answer=lambda _:"",interactive=True)["status"],"CANCELLED")
        self.assertFalse((q/MANAGED).exists())
        self.add(q);(self.root/STOP).touch()
        self.assertEqual(tick(self.root,self.fail)["status"],"PAUSED")

    def test_unarmed_and_history_incomplete_refused(self):
        q=self.base/"unarmed"
        batch_prepare(q,self.project,[{"id":"job","task":"Review sample","context":["one.py"],"planner":"codex"}],4)
        initialize(self.root,4)
        with self.assertRaises(LoopError):self.add(q)
        with self.assertRaises(LoopError):initialize(self.base/"other",4,[q])

    def test_blocked_job_globally_stops_and_does_not_run_second(self):
        q1=self.queue("q1");q2=self.queue("q2")
        initialize(self.root,4);self.add(q1);self.add(q2)
        def mock(agent,prompt,schema):
            return {"proposal":"Review plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"BLOCKED","findings":["Stop."]}
        out=tick(self.root,mock)
        self.assertEqual(out["status"],"BLOCKED")
        self.assertTrue((self.root/STOP).exists())
        self.assertEqual(tick(self.root,self.fail)["status"],"PAUSED")
        self.assertFalse(used_jobs(q2))

    def test_plist_preview_only_and_pinned_local_command(self):
        initialize(self.root,4)
        r=plistlib.loads(launch_plist(self.root,sys.executable,Path(__file__).parent.parent/"controller.py",300,"/usr/bin:/bin"))
        self.assertTrue(r["RunAtLoad"])
        self.assertEqual(r["ProgramArguments"][2:],[ "--controller-dir",str(self.root),"tick"])
        self.assertEqual(r["StartInterval"],300)
        self.assertNotIn("KeepAlive",r)
        self.assertTrue(r["Label"].startswith("org.duoloop.controller."))

    def test_stop_between_calls_prevents_second_model(self):
        q=self.queue("q1");initialize(self.root,4);self.add(q)
        calls=[]
        def mock(agent,prompt,schema):
            calls.append(agent)
            (self.root/STOP).touch()
            return {"proposal":"Plan"}
        self.assertEqual(tick(self.root,mock)["status"],"STOPPED_INSPECT_LEDGER")
        self.assertEqual(len(calls),1)

    def test_one_approval_raises_cap_and_registers_three_job_batch(self):
        old=self.queue("old",rounds=2)
        def mock(agent,prompt,schema):
            return {"proposal":json.dumps({"edits":[{"path":"one.py","old":"return 1","new":"return 2"}]})} if schema is PROPOSAL_SCHEMA else {"verdict":"APPROVED","findings":[]}
        self.assertEqual(standalone_tick(old,mock)["status"],"CANDIDATE_STAGED")
        original=(old/STATE/LEDGER).read_bytes()
        initialize(self.root,4,[old])
        q=self.base/"night"
        jobs=[{"id":f"night-{i}","task":"Review sample source","context":["one.py"],"planner":"codex"} for i in range(3)]
        batch_prepare(q,self.project,jobs,6)
        approvals=[]
        def yes(prompt):
            approvals.append(prompt)
            return prompt.split("Type ")[1].split(" to")[0]
        self.assertEqual(approve_batch(self.root,q,10,8,get_answer=yes,interactive=True)["status"],"REGISTERED")
        self.assertEqual(len(approvals),1)
        self.assertEqual(registry(self.root)[1]["daily_call_budget"],10)
        self.assertEqual([tick(self.root,demo_runner)["reserved_today"] for _ in range(3)],[6,8,10])
        self.assertEqual(tick(self.root,self.fail)["status"],"IDLE")
        self.assertEqual((old/STATE/LEDGER).read_bytes(),original)

    def test_combined_approval_cancellation_no_changes(self):
        initialize(self.root,4)
        q=self.base/"night"
        batch_prepare(q,self.project,[{"id":"night","task":"Review sample","context":["one.py"],"planner":"codex"}],2)
        self.assertEqual(approve_batch(self.root,q,10,get_answer=lambda _:"",interactive=True)["status"],"CANCELLED")
        self.assertEqual(registry(self.root)[1]["daily_call_budget"],4)
        self.assertFalse((q/MANAGED).exists())
        self.assertFalse((q/"schedule.json").exists())
        self.assertFalse(used_jobs(q))

    def test_combined_approval_refuses_overbudget_and_stale_scope(self):
        initialize(self.root,4)
        q=self.base/"night"
        jobs=[{"id":f"night-{i}","task":"Review sample","context":["one.py"],"planner":"codex"} for i in range(3)]
        batch_prepare(q,self.project,jobs,6)
        with self.assertRaises(LoopError):
            approve_batch(self.root,q,4,get_answer=self.fail,interactive=True)
        def change(prompt):
            (self.project/"one.py").write_text("def one(): return 2\n")
            return prompt.split("Type ")[1].split(" to")[0]
        with self.assertRaises(LoopError):
            approve_batch(self.root,q,10,get_answer=change,interactive=True)
        self.assertEqual(registry(self.root)[1]["daily_call_budget"],4)
        self.assertFalse((q/MANAGED).exists())

    def independent_batch(self, cap=6):
        initialize(self.root,cap)
        q=self.base/"independent"
        jobs=[]
        for i in range(3):
            path=f"independent{i}.py"
            (self.project/path).write_text(f"value = {i}\n")
            jobs.append({"id":f"independent-{i}","task":"Review sample source","context":[path],"planner":"codex"})
        batch_prepare(q,self.project,jobs,6)
        approve_batch(self.root,q,cap,8,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True,independent=True)
        return q

    def test_independent_rejection_quarantined_then_next_jobs(self):
        q=self.independent_batch()
        def revise(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"REVISE","findings":["Ordinary correctness issue."]}
        self.assertEqual(tick(self.root,revise)["status"],"ROUND_LIMIT")
        first=used_jobs(q)["independent-0"]
        self.assertFalse((q/STOP).exists())
        self.assertFalse((self.root/STOP).exists())
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],4)
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],6)
        self.assertEqual(tick(self.root,self.fail)["status"],"IDLE")
        self.assertEqual(used_jobs(q)["independent-0"],first)
        self.assertFalse((q/STATE/"independent-0.candidate").exists())

    def test_independent_blocked_still_stops_globally(self):
        q=self.independent_batch()
        def blocked(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"BLOCKED","findings":["Unsafe context."]}
        self.assertEqual(tick(self.root,blocked)["status"],"BLOCKED")
        self.assertTrue((self.root/STOP).exists())
        self.assertEqual(tick(self.root,self.fail)["status"],"PAUSED")
        self.assertEqual(len(used_jobs(q)),1)

    def test_independent_rejects_overlap_before_approval(self):
        initialize(self.root,6)
        q=self.base/"overlap"
        batch_prepare(q,self.project,[{"id":f"overlap-{i}","task":"Review sample","context":["one.py"],"planner":"codex"} for i in range(2)],6)
        with self.assertRaises(LoopError):
            approve_batch(self.root,q,6,get_answer=self.fail,interactive=True,independent=True)
        self.assertFalse((q/MANAGED).exists())

    def test_independent_missing_rejection_result_stops(self):
        q=self.independent_batch()
        def revise(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"REVISE","findings":["Ordinary problem."]}
        self.assertEqual(tick(self.root,revise)["status"],"ROUND_LIMIT")
        (q/STATE/"independent-0.result.json").unlink()
        self.assertEqual(tick(self.root,self.fail)["status"],"NEEDS_INSPECTION")
        self.assertTrue((self.root/STOP).exists())

    def test_old_approved_round_limit_still_stops(self):
        q=self.queue("old")
        initialize(self.root,4);self.add(q)
        def revise(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"REVISE","findings":["Ordinary issue."]}
        self.assertEqual(tick(self.root,revise)["status"],"ROUND_LIMIT")
        self.assertTrue((self.root/STOP).exists())
        self.assertEqual(tick(self.root,self.fail)["status"],"PAUSED")

    def test_independent_provider_error_still_stops(self):
        q=self.independent_batch()
        def broken(*args):
            raise LoopError("provider failed")
        self.assertEqual(tick(self.root,broken)["status"],"STOPPED_INSPECT_LEDGER")
        self.assertTrue((self.root/STOP).exists())
        self.assertEqual(tick(self.root,self.fail)["status"],"PAUSED")
        self.assertEqual(len(used_jobs(q)),1)

    def test_independent_explicit_stop_between_jobs(self):
        q=self.independent_batch()
        self.assertEqual(tick(self.root,demo_runner)["status"],"REVIEWED")
        (q/STOP).touch()
        self.assertEqual(tick(self.root,self.fail)["status"],"NEEDS_INSPECTION")
        self.assertEqual(len(used_jobs(q)),1)

    def test_independent_stale_next_context_stops(self):
        q=self.independent_batch()
        self.assertEqual(tick(self.root,demo_runner)["status"],"REVIEWED")
        (self.project/"independent1.py").write_text("value = 99\n")
        self.assertEqual(tick(self.root,self.fail)["status"],"STOPPED_INSPECT_LEDGER")
        self.assertTrue((self.root/STOP).exists())
        self.assertEqual(len(used_jobs(q)),1)

    def test_independent_batch_cannot_coexist_with_pending_batch(self):
        q=self.independent_batch()
        new=self.queue("other")
        with self.assertRaises(LoopError):
            self.add(new)
        self.assertFalse((new/MANAGED).exists())

    def test_existing_mode_cannot_be_changed_in_registry(self):
        q=self.queue("old")
        initialize(self.root,4);self.add(q)
        r=registry(self.root)[1]
        r["queues"][0]["mode"]="active_independent"
        atomic_json(self.root/REGISTRY,r)
        self.assertEqual(tick(self.root,self.fail)["status"],"NEEDS_INSPECTION")
        self.assertTrue((self.root/STOP).exists())
        self.assertFalse(used_jobs(q))

if __name__=="__main__":unittest.main()
