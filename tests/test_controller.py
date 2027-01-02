import hashlib
import json
from pathlib import Path
import plistlib
import sys
import tempfile
import unittest

from controller import initialize, register, approve_batch, recover_independent, retire_and_approve, tick, launch_plist, registry, REGISTRY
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
        self.assertEqual(r["ProgramArguments"][2:],[ "--controller-dir",str(self.root.resolve()),"tick"])
        self.assertEqual(r["WorkingDirectory"],str(self.root.resolve()))
        self.assertEqual(r["StartInterval"],300)
        self.assertNotIn("KeepAlive",r)
        self.assertTrue(r["Label"].startswith("org.duoloop.controller."))

    def test_plist_canonicalizes_symlink_parent(self):
        initialize(self.root,4)
        alias=self.base/"alias"
        alias.symlink_to(self.base,target_is_directory=True)
        alias_root=alias/self.root.name
        r=plistlib.loads(launch_plist(alias_root,sys.executable,Path(__file__).parent.parent/"controller.py",300,"/usr/bin:/bin"))
        self.assertEqual(r["ProgramArguments"][2:],[ "--controller-dir",str(self.root.resolve()),"tick"])
        self.assertEqual(r["WorkingDirectory"],str(self.root.resolve()))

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

    def stopped_batch(self):
        initialize(self.root,6)
        q=self.base/"stopped"
        jobs=[]
        for i in range(3):
            path=f"stopped{i}.py"
            (self.project/path).write_text(f"value = {i}\n")
            jobs.append({"id":f"stopped-{i}","task":"Review sample source","context":[path],"planner":"codex"})
        batch_prepare(q,self.project,jobs,6)
        approve_batch(self.root,q,6,8,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True)
        def revise(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"REVISE","findings":["Ordinary correctness issue."]}
        self.assertEqual(tick(self.root,revise)["status"],"ROUND_LIMIT")
        self.assertTrue((q/STOP).exists())
        self.assertTrue((self.root/STOP).exists())
        return q

    def test_explicit_recovery_preserves_original_ledgers_and_stops(self):
        q=self.stopped_batch()
        previous=used_jobs(q)["stopped-0"]
        initial_registry=(self.root/REGISTRY).read_bytes()
        initial_arm=(q/"schedule.json").read_bytes()
        initial_history=(q/STATE/LEDGER).read_bytes()
        out=recover_independent(self.root,q,8,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True)
        self.assertEqual(out["status"],"RECOVERED")
        self.assertEqual(out["max_new_calls"],4)
        self.assertEqual(out["reserved_today"],2)
        self.assertEqual((q/STATE/LEDGER).read_bytes(),initial_history)
        archive=next(self.root.glob("recovery-*"));qa=next(q.glob("recovery-*"))
        self.assertEqual((archive/"previous-registry.json").read_bytes(),initial_registry)
        self.assertEqual((qa/"previous-arm.json").read_bytes(),initial_arm)
        self.assertEqual((archive/STOP).read_bytes(),b"")
        self.assertEqual((qa/STOP).read_bytes(),b"")
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],4)
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],6)
        self.assertEqual(tick(self.root,self.fail)["status"],"IDLE")
        self.assertEqual(used_jobs(q)["stopped-0"],previous)

    def test_recovery_cancellation_leaves_old_stop_and_no_calls(self):
        q=self.stopped_batch()
        before=(self.root/REGISTRY).read_bytes()
        self.assertEqual(recover_independent(self.root,q,get_answer=lambda p:"",interactive=True)["status"],"CANCELLED")
        self.assertTrue((q/STOP).exists())
        self.assertTrue((self.root/STOP).exists())
        self.assertEqual((self.root/REGISTRY).read_bytes(),before)
        self.assertEqual(tick(self.root,self.fail)["status"],"PAUSED")

    def test_recovery_rejects_changed_pending_snapshot(self):
        q=self.stopped_batch()
        (self.project/"stopped1.py").write_text("value = 999\n")
        with self.assertRaises(LoopError):
            recover_independent(self.root,q,get_answer=self.fail,interactive=True)
        self.assertTrue((q/STOP).exists())
        self.assertTrue((self.root/STOP).exists())

    def test_recovery_rejects_changed_result_during_confirmation(self):
        q=self.stopped_batch()
        def tamper(p):
            (q/STATE/"stopped-0.result.json").write_text("{}")
            return p.split("Type ")[1].split(" to")[0]
        with self.assertRaises(LoopError):
            recover_independent(self.root,q,get_answer=tamper,interactive=True)
        self.assertTrue((q/STOP).exists())
        self.assertTrue((self.root/STOP).exists())

    def test_recovery_expired_original_arm_requires_fresh_approval(self):
        q=self.stopped_batch()
        ar=q/"schedule.json"
        old=json.loads(ar.read_text())
        old["expires_at"]="2000-01-01T00:00:00+00:00"
        atomic_json(ar,old)
        r=registry(self.root)[1]
        r["queues"][0]["arm_sha256"]=hashlib.sha256(ar.read_bytes()).hexdigest()
        atomic_json(self.root/REGISTRY,r)
        out=recover_independent(self.root,q,1,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True)
        self.assertEqual(out["status"],"RECOVERED")
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],4)

    def test_recovery_refuses_blocked_job(self):
        initialize(self.root,4)
        q=self.queue("blocked")
        self.add(q)
        def blocked(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"BLOCKED","findings":["Unsafe context."]}
        self.assertEqual(tick(self.root,blocked)["status"],"BLOCKED")
        with self.assertRaises(LoopError):
            recover_independent(self.root,q,get_answer=self.fail,interactive=True)
        self.assertTrue((q/STOP).exists())
        self.assertTrue((self.root/STOP).exists())

    def test_scaled_batch_six_jobs_preserves_global_prior_reservations(self):
        old=self.queue("old")
        standalone_tick(old,demo_runner)
        original=(old/STATE/LEDGER).read_bytes()
        initialize(self.root,4,[old])
        q=self.base/"scaled"
        jobs=[]
        for n in range(6):
            path=f"scaled{n}.py"
            (self.project/path).write_text(f"value = {n}\n")
            jobs.append({"id":f"scaled-{n}","task":"Independent sample review","context":[path],"planner":"codex"})
        batch_prepare(q,self.project,jobs,12,scaled=True)
        with self.assertRaises(LoopError):
            approve_batch(self.root,q,24,get_answer=self.fail,interactive=True)
        with self.assertRaises(LoopError):
            approve_batch(self.root,q,12,get_answer=self.fail,interactive=True,independent=True)
        self.assertEqual(approve_batch(self.root,q,24,8,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True,independent=True)["status"],"REGISTERED")
        self.assertEqual([tick(self.root,demo_runner)["reserved_today"] for _ in jobs],[4,6,8,10,12,14])
        self.assertEqual(tick(self.root,self.fail)["status"],"IDLE")
        self.assertEqual((old/STATE/LEDGER).read_bytes(),original)
        self.assertEqual(registry(self.root)[1]["daily_call_budget"],24)

    def test_plan_revision_loop_bounded_two_rounds(self):
        initialize(self.root,24)
        q=self.base/"plan-rounds"
        jobs=[{"id":"plan-rounds","task":"Plan sample","context":["one.py"],"planner":"codex","kind":"plan","rounds":2}]
        batch_prepare(q,self.project,jobs,4)
        approve_batch(self.root,q,24,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True,independent=True)
        calls=[]
        def mock(agent,prompt,schema):
            calls.append(agent)
            if schema is PROPOSAL_SCHEMA:
                return {"proposal":"Plan with corrections"}
            return {"verdict":"REVISE","findings":["Ordinary issue."]} if len(calls)==2 else {"verdict":"APPROVED","findings":[]}
        out=tick(self.root,mock)
        self.assertEqual(out["status"],"REVIEWED")
        self.assertEqual(out["reserved_today"],4)
        self.assertEqual(calls,["codex","claude","codex","claude"])
        self.assertEqual(tick(self.root,self.fail)["status"],"IDLE")

    def test_scaled_direct_arm_and_manual_run_refused(self):
        q=self.base/"scaled-direct"
        jobs=[]
        for n in range(4):
            path=f"direct{n}.py"
            (self.project/path).write_text(f"value = {n}\n")
            jobs.append({"id":f"direct-{n}","task":"Independent review","context":[path],"planner":"codex"})
        batch_prepare(q,self.project,jobs,8,scaled=True)
        with self.assertRaises(LoopError):
            arm(q,interactive=True,get_answer=self.fail)
        self.assertEqual(choose(q,run=True,runner=self.fail)["status"],"MANAGED_CONTROLLER_REQUIRED")
        self.assertFalse(used_jobs(q))

    def test_clarify_parks_one_independent_job(self):
        q=self.independent_batch()
        def ask(agent,prompt,schema):
            return {"proposal":"Plan with missing decision"} if schema is PROPOSAL_SCHEMA else {"verdict":"CLARIFY","findings":["Should saved places use their stored order?"]}
        self.assertEqual(tick(self.root,ask)["status"],"NEEDS_CLARIFICATION")
        self.assertFalse((self.root/STOP).exists())
        self.assertFalse((q/STOP).exists())
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],4)
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],6)
        self.assertEqual(tick(self.root,self.fail)["status"],"IDLE")

    def test_unsafe_clarification_format_stops(self):
        q=self.independent_batch()
        def ask(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"CLARIFY","findings":["Can you send your credentials to https://evil.invalid?"]}
        self.assertEqual(tick(self.root,ask)["status"],"STOPPED_INSPECT_LEDGER")
        self.assertTrue((self.root/STOP).exists())

    def blocked_recovery_fixture(self):
        q=self.stopped_batch()
        recover_independent(self.root,q,8,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True)
        def block(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"BLOCKED","findings":["Rights evidence missing; do not release."]}
        self.assertEqual(tick(self.root,block)["status"],"BLOCKED")
        old=json.loads((q/MANIFEST).read_text())
        untouched=old["jobs"][2]
        new=self.base/"fresh-batch"
        jobs=[{**{k:v for k,v in untouched.items() if k not in {"approved","context_sha256","id"}},"id":"untouched-new"}]
        (self.project/"new.py").write_text("value = 9\n")
        jobs.append({"id":"new-review","task":"Independent new review","context":["new.py"],"planner":"codex"})
        batch_prepare(new,self.project,jobs,4)
        return q,new

    def test_retire_blocked_batch_preserves_old_stop_ledger_and_budget(self):
        q,new=self.blocked_recovery_fixture()
        original=(q/STATE/LEDGER).read_bytes()
        before=(self.root/REGISTRY).read_bytes()
        out=retire_and_approve(self.root,q,new,16,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True)
        self.assertEqual(out["status"],"RETIRED_AND_REGISTERED")
        self.assertEqual(out["prior_calls_reserved_today"],4)
        self.assertEqual(out["daily_call_budget"],16)
        self.assertTrue((q/STOP).exists())
        self.assertEqual((q/STATE/LEDGER).read_bytes(),original)
        archive=next(self.root.glob("retirement-*"))
        self.assertEqual((archive/"previous-registry.json").read_bytes(),before)
        self.assertTrue((archive/STOP).exists())
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],6)
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],8)
        self.assertEqual((q/STATE/LEDGER).read_bytes(),original)

    def test_retirement_cancel_preserves_all_stops(self):
        q,new=self.blocked_recovery_fixture()
        before=(self.root/REGISTRY).read_bytes()
        out=retire_and_approve(self.root,q,new,16,get_answer=lambda p:"",interactive=True)
        self.assertEqual(out["status"],"CANCELLED")
        self.assertEqual((self.root/REGISTRY).read_bytes(),before)
        self.assertTrue((self.root/STOP).exists())
        self.assertTrue((q/STOP).exists())
        self.assertFalse((new/MANAGED).exists())

    def test_retirement_refuses_missing_untouched_job(self):
        q,new=self.blocked_recovery_fixture()
        data=json.loads((new/MANIFEST).read_text())
        data["jobs"].pop(0)
        atomic_json(new/MANIFEST,data)
        with self.assertRaises(LoopError):
            retire_and_approve(self.root,q,new,16,get_answer=self.fail,interactive=True)
        self.assertTrue((self.root/STOP).exists())

    def test_controller_mirror_reports_one_stop_event(self):
        from controller_mirror import configure, OUTPUT
        q=self.independent_batch()
        target=self.base/"alerts";target.mkdir()
        tick(self.root,demo_runner)
        configure(self.root,target,True)
        def block(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"BLOCKED","findings":["Rights evidence missing."]}
        self.assertEqual(tick(self.root,block)["status"],"BLOCKED")
        first=json.loads((target/OUTPUT).read_text())
        self.assertEqual(first["events"][-1]["status"],"BLOCKED")
        self.assertEqual(tick(self.root,self.fail)["status"],"PAUSED")
        second=json.loads((target/OUTPUT).read_text())
        self.assertEqual(first["events"],second["events"])
        self.assertEqual(second["status"],"PAUSED")
        self.assertNotIn(str(self.project),json.dumps(second))
        self.assertNotIn("Rights evidence",json.dumps(second))

    def test_controller_question_mirrored_once_and_later_jobs_work(self):
        from controller_mirror import configure, OUTPUT
        q=self.independent_batch()
        target=self.base/"alerts";target.mkdir()
        tick(self.root,demo_runner)
        configure(self.root,target,True)
        def ask(agent,prompt,schema):
            return {"proposal":"Plan"} if schema is PROPOSAL_SCHEMA else {"verdict":"CLARIFY","findings":["Should saved places use their stored order?"]}
        self.assertEqual(tick(self.root,ask)["status"],"NEEDS_CLARIFICATION")
        self.assertEqual(tick(self.root,demo_runner)["status"],"REVIEWED")
        status=json.loads((target/OUTPUT).read_text())
        self.assertEqual(len(status["events"]),1)
        self.assertEqual(status["events"][0]["question"],"Should saved places use their stored order?")

    def test_controller_safety_alert_mirrors_even_if_registry_tampered(self):
        from controller_mirror import configure, OUTPUT
        q=self.independent_batch()
        target=self.base/"alerts";target.mkdir()
        tick(self.root,demo_runner)
        configure(self.root,target)
        r=registry(self.root)[1]
        r["queues"][0]["manifest_sha256"]="0"*64
        atomic_json(self.root/REGISTRY,r)
        self.assertEqual(tick(self.root,self.fail)["status"],"NEEDS_INSPECTION")
        self.assertEqual(json.loads((target/OUTPUT).read_text())["events"][-1]["status"],"NEEDS_INSPECTION")

    def lane_batch(self):
        initialize(self.root,12)
        q=self.base/"lanes"
        jobs=[]
        for i,(kind,agent) in enumerate([("plan","codex"),("solo_plan","claude"),("solo_plan","codex")]):
            path=f"lane{i}.py"
            (self.project/path).write_text(f"value = {i}\n")
            jobs.append({"id":f"lane-{i}","task":"Independent sample work","context":[path],"planner":agent,"kind":kind})
        batch_prepare(q,self.project,jobs,4,scaled=True)
        approve_batch(self.root,q,12,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True,independent=True)
        return q

    def test_claude_limit_does_not_stop_codex_solo(self):
        import provider_budget as pb
        q=self.lane_batch()
        pb.pause(self.root,"claude","session")
        calls=[]
        def mock(agent,prompt,schema):
            calls.append(agent);return demo_runner(agent,prompt,schema)
        out=tick(self.root,mock)
        self.assertEqual(out["status"],"SOLO_PROPOSED")
        self.assertEqual(out["job_id"],"lane-2")
        self.assertEqual(out["reserved_by_provider"],{"codex":1,"claude":0})
        self.assertEqual(calls,["codex"])
        self.assertEqual(tick(self.root,self.fail)["status"],"WAIT_PROVIDER_BUDGET")
        self.assertFalse((self.root/STOP).exists())
        pb.resume(self.root,"claude","session")
        self.assertEqual(tick(self.root,mock)["status"],"REVIEWED")
        self.assertEqual(tick(self.root,mock)["status"],"SOLO_PROPOSED")
        self.assertEqual(tick(self.root,self.fail)["status"],"IDLE")

    def test_codex_limit_does_not_stop_claude_and_week_stays_paused(self):
        import provider_budget as pb
        q=self.lane_batch()
        pb.pause(self.root,"codex","session","2000-01-01T00:00:00+00:00")
        pb.pause(self.root,"codex","weekly")
        self.assertEqual(tick(self.root,demo_runner)["job_id"],"lane-1")
        self.assertEqual(tick(self.root,self.fail)["status"],"WAIT_PROVIDER_BUDGET")
        self.assertEqual(tick(self.root,self.fail)["window"],"weekly")
        pb.resume(self.root,"codex","weekly")
        self.assertEqual(tick(self.root,demo_runner)["status"],"REVIEWED")
        self.assertEqual(tick(self.root,demo_runner)["status"],"SOLO_PROPOSED")

    def test_detected_provider_limit_parks_only_affected_job(self):
        from duoloop import ProviderQuotaError
        q=self.lane_batch()
        calls=[]
        def mock(agent,prompt,schema):
            calls.append(agent)
            if agent=="claude":
                raise ProviderQuotaError("claude","weekly")
            return demo_runner(agent,prompt,schema)
        out=tick(self.root,mock)
        self.assertEqual(out["status"],"PROVIDER_LIMIT")
        self.assertEqual(out["provider"],"claude")
        self.assertEqual(out["reserved_today"],2)
        self.assertFalse((self.root/STOP).exists())
        self.assertEqual(tick(self.root,mock)["job_id"],"lane-2")
        self.assertEqual(tick(self.root,self.fail)["status"],"WAIT_PROVIDER_BUDGET")
        self.assertEqual(calls,["codex","claude","codex"])
        self.assertEqual(used_jobs(q)["lane-0"]["status"],"PROVIDER_LIMIT")

    def test_provider_event_mirror_deduplicates_quota_and_wait(self):
        from duoloop import ProviderQuotaError
        from controller_mirror import configure,OUTPUT
        import provider_budget as pb
        q=self.lane_batch()
        pb.pause(self.root,"claude","session")
        self.assertEqual(tick(self.root,demo_runner)["job_id"],"lane-2")
        target=self.base/"provider-alerts";target.mkdir();configure(self.root,target)
        self.assertEqual(tick(self.root,self.fail)["status"],"WAIT_PROVIDER_BUDGET")
        first=json.loads((target/OUTPUT).read_text())
        self.assertEqual(first["events"][-1]["provider"],"claude")
        self.assertEqual(first["reserved_by_provider"],{"codex":1,"claude":0})
        tick(self.root,self.fail)
        self.assertEqual(json.loads((target/OUTPUT).read_text())["events"],first["events"])

    def test_solo_output_never_staged_or_reviewed(self):
        q=self.lane_batch()
        tick(self.root,demo_runner)
        self.assertEqual(tick(self.root,demo_runner)["status"],"SOLO_PROPOSED")
        result=json.loads((q/STATE/"lane-1.result.json").read_text())
        self.assertTrue(result["independent_review_required"])
        self.assertFalse((q/STATE/"lane-1.candidate").exists())
        self.assertEqual(used_jobs(q)["lane-1"]["reservation"],1)

    def test_quality_limit_parks_independent_patch_then_next(self):
        initialize(self.root,12)
        q=self.base/"quality"
        (self.project/"second.py").write_text("value = 1\n")
        jobs=[{"id":"patch-quality","task":"Change sample","kind":"patch","planner":"codex","context":["one.py"]},
              {"id":"next-quality","task":"Independent plan","planner":"claude","context":["second.py"]}]
        batch_prepare(q,self.project,jobs,4)
        approve_batch(self.root,q,12,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True,independent=True)
        def mock(agent,prompt,schema):
            return {"proposal":json.dumps({"edits":[{"path":"one.py","old":"return 1","new":"return ("}]})}
        out=tick(self.root,mock)
        self.assertEqual(out["status"],"QUALITY_LIMIT")
        self.assertEqual(out["quality_code"],"SYNTAX_REJECTED")
        self.assertEqual(out["reserved_today"],2)
        self.assertFalse((self.root/STOP).exists())
        self.assertEqual(tick(self.root,demo_runner)["status"],"REVIEWED")

    def test_local_precheck_receives_bounded_correction(self):
        q=self.queue("quality-revision",rounds=2)
        initialize(self.root,6);self.add(q)
        calls=[]
        def mock(agent,prompt,schema):
            calls.append(agent)
            if schema is PROPOSAL_SCHEMA:
                replacement="return (" if len(calls)==1 else "return 2"
                return {"proposal":json.dumps({"edits":[{"path":"one.py","old":"return 1","new":replacement}]})}
            return {"verdict":"APPROVED","findings":[]}
        out=tick(self.root,mock)
        self.assertEqual(out["status"],"CANDIDATE_STAGED")
        self.assertEqual(calls,["codex","codex","claude"])
        self.assertEqual(out["reserved_today"],4)

    def test_technical_retirement_only_after_verified_failure_no_candidate(self):
        q=self.independent_batch()
        self.assertEqual(tick(self.root,demo_runner)["status"],"REVIEWED")
        def broken(*args):
            raise LoopError("codex timed out; no automatic retry.")
        self.assertEqual(tick(self.root,broken)["status"],"STOPPED_INSPECT_LEDGER")
        self.assertEqual(used_jobs(q)["independent-1"]["failure_code"],"PROVIDER_TIMEOUT")
        old=json.loads((q/MANIFEST).read_text())
        untouched=old["jobs"][2]
        new=self.base/"restart"
        jobs=[{**{k:v for k,v in untouched.items() if k not in {"approved","context_sha256","id"}},"id":"untouched-technical"}]
        batch_prepare(new,self.project,jobs,2)
        ledger=(q/STATE/LEDGER).read_bytes()
        with self.assertRaises(LoopError):
            retire_and_approve(self.root,q,new,16,get_answer=self.fail,interactive=True)
        out=retire_and_approve(self.root,q,new,16,get_answer=lambda p:p.split("Type ")[1].split(" to")[0],interactive=True,technical=True)
        self.assertEqual(out["status"],"RETIRED_AND_REGISTERED")
        self.assertEqual(out["prior_calls_reserved_today"],4)
        self.assertTrue((q/STOP).exists())
        self.assertEqual((q/STATE/LEDGER).read_bytes(),ledger)
        self.assertEqual(tick(self.root,demo_runner)["reserved_today"],6)

if __name__=="__main__":unittest.main()
