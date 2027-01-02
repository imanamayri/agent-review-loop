import json
import unittest
from duoloop import quota_error

class ProviderDetectionTest(unittest.TestCase):
    def test_provider_message_not_draft(self):
        self.assertIsNone(quota_error("claude",json.dumps({"result":"You've hit your weekly limit","is_error":False}),0))
        self.assertIsNone(quota_error("codex",json.dumps({"type":"item.completed","item":{"text":"You’ve hit your usage limit."}}),0))
    def test_claude_session_week_distinct(self):
        for kind in ("session","weekly"):
            err=quota_error("claude",json.dumps({"is_error":True,"result":f"You've hit your {kind} limit · resets 3:45pm"}),1)
            self.assertEqual(err.window,kind)
            self.assertIsNone(err.reset_at)
    def test_codex_terminal_error_only(self):
        err=quota_error("codex",json.dumps({"type":"turn.failed","error":{"code":"usage_limit_reached","limit_window_minutes":10080}}),1)
        self.assertEqual(err.window,"weekly")
        self.assertIsNone(quota_error("codex",json.dumps({"type":"turn.failed","error":{"message":"Sandbox error"}}),1))
    def test_claude_security_or_other_error_not_quota(self):
        self.assertIsNone(quota_error("claude",json.dumps({"is_error":True,"result":"A hook changed this call's input after review"}),1))
