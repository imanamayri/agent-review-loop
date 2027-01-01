import json
import tempfile
import unittest
from pathlib import Path
from duoloop import LoopError, PROPOSAL_SCHEMA
from structured_patch import compile_edits, run_structured_patch
from staging import stage_reviewed_patch, digest

class StructuredTest(unittest.TestCase):
    def setUp(self):
        self.text = "def one():\n    return 1\n"
        self.context = [{"path":"one.py","text":self.text}]
    def proposal(self, old, new, path="one.py"):
        return json.dumps({"edits":[{"path":path,"old":old,"new":new}]})
    def test_patch_deterministic_applies_with_index(self):
        patch=compile_edits(self.context,self.proposal("return 1","return 2"))
        self.assertIn("index ",patch)
        self.assertEqual(patch,compile_edits(self.context,self.proposal("return 1","return 2")))
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); (root/"one.py").write_text(self.text)
            result=stage_reviewed_patch(root,["one.py"],patch,digest(patch.encode()))
            self.assertEqual(result["status"],"STAGED_OFFLINE")
            self.assertEqual((root/"one.py").read_text(),self.text)
    def test_scope_and_nonunique_anchors(self):
        for proposal in (self.proposal("return 1","return 2","other.py"),self.proposal("e","E"),self.proposal("not present","x")):
            with self.assertRaises(LoopError):
                compile_edits(self.context,proposal)
    def test_overlap_rejected(self):
        edits=json.dumps({"edits":[{"path":"one.py","old":"return 1","new":"return 2"},{"path":"one.py","old":"1","new":"3"}]})
        with self.assertRaises(LoopError): compile_edits(self.context,edits)
    def test_second_round_is_recomputed_from_original(self):
        calls=[]
        def runner(agent,prompt,schema):
            calls.append(agent)
            if schema is PROPOSAL_SCHEMA:
                return {"proposal": self.proposal("return 1","return 2" if len(calls)==1 else "return 3")}
            if len(calls)==2:
                return {"verdict":"REVISE","findings":["Use value 3."]}
            self.assertIn("+    return 3",json.loads(prompt.split("INPUT DATA:\n",1)[1])["proposal"])
            return {"verdict":"APPROVED","findings":[]}
        result=run_structured_patch("Use proper value",self.context,2,runner,"codex")
        self.assertEqual(result["status"],"REVIEWED")
        self.assertEqual(calls,["codex","claude","codex","claude"])
        self.assertIn("+    return 3",result["proposal"])
        self.assertNotIn("+    return 2",result["proposal"])
    def test_invalid_proposal_stops_before_review(self):
        calls=[]
        def runner(agent,prompt,schema):
            calls.append(agent)
            return {"proposal":"invalid"}
        with self.assertRaises(LoopError): run_structured_patch("Change",self.context,2,runner)
        self.assertEqual(len(calls),1)
    def test_one_round_rejection_does_not_retry(self):
        calls=[]
        def runner(agent,prompt,schema):
            calls.append(agent)
            return {"proposal":self.proposal("return 1","return 2")} if schema is PROPOSAL_SCHEMA else {"verdict":"REVISE","findings":["Not enough."]}
        self.assertEqual(run_structured_patch("Change",self.context,1,runner)["status"],"ROUND_LIMIT")
        self.assertEqual(len(calls),2)
