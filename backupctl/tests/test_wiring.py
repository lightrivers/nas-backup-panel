"""真实接线测试：用 backupctl.Agent 自己的组装方式创建请求处理器。

背景：NAS 上实测 `run_path_check` 回执 "执行出错：'dict' object has no attribute
'submit_tree_scan'"——`Agent` 传给 `RequestProcessor` 的 hooks 是 dict，而
`bc_requests` 按对象属性调用。这个文件不走测试里手搓的 hooks，直接走
`helpers.make_agent`（= `backupctl.Agent`），把四个一期动作都提交一遍。
"""
import json
import os
import shutil
import tempfile
import unittest

import helpers


class RealWiringTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)
        self.agent, self.runner, self.paths = helpers.make_agent(
            self.layout, phase=1, notify=True)
        self.counter = 0

    def tearDown(self):
        self.agent.stop_event.set()
        for name in ("tree_thread", "cookie_thread"):
            thread = getattr(self.agent, name, None)
            if thread is not None and thread.is_alive():
                thread.join(timeout=30)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def send(self, action, params=None):
        self.counter += 1
        request_id = "20261123-1500%02d-%08x" % (self.counter % 60, self.counter)
        helpers.write_request(self.paths.requests_dir, request_id, action,
                              params or {})
        # 关键：用 Agent 自己构造的处理器（hooks 来自 backupctl.py 的 dict）
        self.agent.request_processor.scan_once()
        path = os.path.join(self.paths.done_dir, request_id + ".result.json")
        with open(path, "r", encoding="utf-8") as fh:
            return request_id, json.load(fh)

    def wait_tree(self):
        thread = getattr(self.agent, "tree_thread", None)
        if thread is not None:
            thread.join(timeout=30)
            self.assertFalse(thread.is_alive(), "树扫描没有在 30 秒内结束")

    def wait_cookie(self):
        thread = getattr(self.agent, "cookie_thread", None)
        if thread is not None:
            thread.join(timeout=30)
            self.assertFalse(thread.is_alive(), "cookie 预检没有在 30 秒内结束")

    def receipt(self, request_id):
        path = os.path.join(self.paths.done_dir, request_id + ".result.json")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def test_all_four_phase1_actions_via_agent_hooks(self):
        # 1) ack_alert：同步动作，直接 done
        _rid, receipt = self.send("ack_alert", {"alert_id": "disk_low", "hours": 1})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("静音", receipt["message"])

        # 2) test_notify：走真实 Notifier（队列 + synowebapi）
        _rid, receipt = self.send("test_notify")
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(len(self.runner.notifications), 1)

        # 3) run_path_check：先 accepted，树扫描完成后 done
        request_id, receipt = self.send("run_path_check")
        self.assertIn(receipt["status"], ("accepted", "done"), receipt)
        self.wait_tree()
        receipt = self.receipt(request_id)
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("扫描完成", receipt["message"])
        self.assertTrue(os.path.exists(
            os.path.join(self.paths.status_dir, "tree.json")))

        # 4) run_cookie_check：先 accepted，预检完成后 done
        request_id, receipt = self.send("run_cookie_check")
        self.assertIn(receipt["status"], ("accepted", "done"), receipt)
        self.wait_cookie()
        receipt = self.receipt(request_id)
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("预检", receipt["message"])

    def test_no_dict_attribute_errors_in_receipts(self):
        for action in ("ack_alert", "test_notify", "run_path_check",
                       "run_cookie_check"):
            params = {"alert_id": "x", "hours": 1} if action == "ack_alert" else {}
            _rid, receipt = self.send(action, params)
            self.assertNotEqual(receipt["status"], "failed", (action, receipt))
            self.assertNotIn("has no attribute", receipt["message"], action)


if __name__ == "__main__":
    unittest.main()
