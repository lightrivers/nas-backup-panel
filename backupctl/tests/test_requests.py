import json
import logging
import os
import shutil
import tempfile
import time
import unittest

import helpers

import bc_requests
import backupctl


class Hooks:
    def __init__(self):
        self.acked = []
        self.tree_submitted = []
        self.cookie_submitted = []
        self.services = {}
        self.test_notify_result = (True, None)
        self.notify_count = 0

    def ack_alert(self, alert_id, hours):
        self.acked.append((alert_id, hours))
        return "2026-11-24T16:00:00+08:00"

    def test_notify(self):
        self.notify_count += 1
        return self.test_notify_result

    def running_services(self):
        return self.services

    def submit_tree_scan(self, callback):
        self.tree_submitted.append(callback)
        return True

    def submit_cookie_check(self, callback):
        self.cookie_submitted.append(callback)
        return True


class RequestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.paths = backupctl.AgentPaths(self.tmp)
        self.paths.ensure()
        self.hooks = Hooks()
        cfg = helpers.write_config(self.tmp, {
            "root": self.tmp, "volume": os.path.join(self.tmp, "volume1"),
            "nasbackup": self.tmp, "packer": self.tmp, "backupctl": self.tmp,
        })
        cfg.raw["phase"] = 1
        logger = logging.getLogger("requests-test")
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
        self.processor = bc_requests.RequestProcessor(
            cfg, self.paths, logger, self.hooks, now_fn=lambda: helpers.FIXED_NOW)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _receipt(self, request_id):
        path = os.path.join(self.paths.done_dir, request_id + ".result.json")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def test_ack_alert(self):
        request_id = "20261123-140501-a1b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "ack_alert",
                              {"alert_id": "disk_low", "hours": 24})
        self.assertEqual(self.processor.scan_once(), 1)
        self.assertEqual(self.hooks.acked, [("disk_low", 24)])
        self.assertFalse(os.path.exists(os.path.join(self.paths.requests_dir,
                                                     request_id + ".json")))
        self.assertTrue(os.path.exists(os.path.join(self.paths.done_dir,
                                                    request_id + ".json")))
        receipt = self._receipt(request_id)
        self.assertEqual(receipt["status"], "done")
        self.assertEqual(receipt["action"], "ack_alert")
        self.assertIn("静音", receipt["message"])

    def test_ack_hours_out_of_range(self):
        request_id = "20261123-140501-b1b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "ack_alert",
                              {"alert_id": "x", "hours": 0})
        self.processor.scan_once()
        self.assertEqual(self._receipt(request_id)["status"], "rejected")

    def test_ack_extra_params(self):
        request_id = "20261123-140501-c1b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "ack_alert",
                              {"alert_id": "x", "hours": 1, "extra": 1})
        self.processor.scan_once()
        self.assertEqual(self._receipt(request_id)["status"], "rejected")

    def test_test_notify_ok_and_failed(self):
        request_id = "20261123-140501-d1b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "test_notify")
        self.processor.scan_once()
        self.assertEqual(self._receipt(request_id)["status"], "done")
        self.assertEqual(self.hooks.notify_count, 1)
        self.hooks.test_notify_result = (False, "notify failed")
        request_id2 = "20261123-140502-e1b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id2, "test_notify")
        self.processor.scan_once()
        self.assertEqual(self._receipt(request_id2)["status"], "failed")

    def test_invalid_json(self):
        request_id = "20261123-140503-f1b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, None, raw="{不是 json")
        self.processor.scan_once()
        receipt = self._receipt(request_id)
        self.assertEqual(receipt["status"], "rejected")
        self.assertIn("JSON", receipt["message"])

    def test_oversize(self):
        request_id = "20261123-140504-a2b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, None,
                              raw="x" * (256 * 1024 + 10))
        self.processor.scan_once()
        receipt = self._receipt(request_id)
        self.assertEqual(receipt["status"], "rejected")
        self.assertIn("256 KiB", receipt["message"])

    def test_id_mismatch(self):
        request_id = "20261123-140505-b2b2c3d4"
        body = {"schema": 1, "id": "20261123-140505-ffffffff", "action": "test_notify",
                "params": {}}
        helpers.write_request(self.paths.requests_dir, request_id, None,
                              raw=json.dumps(body))
        self.processor.scan_once()
        receipt = self._receipt("20261123-140505-ffffffff")
        self.assertEqual(receipt["status"], "rejected")
        self.assertIn("不一致", receipt["message"])

    def test_unknown_action(self):
        request_id = "20261123-140506-c2b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "rm_rf")
        self.processor.scan_once()
        self.assertEqual(self._receipt(request_id)["status"], "rejected")

    def test_future_phase_action_rejected(self):
        request_id = "20261123-140507-d2b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "set_schedule",
                              {"schedule": {}})
        self.processor.scan_once()
        receipt = self._receipt(request_id)
        self.assertEqual(receipt["status"], "rejected")
        self.assertIn("未启用", receipt["message"])

    def test_phase2_action_rejected_in_phase1(self):
        request_id = "20261123-140508-e2b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "skip_package",
                              {"package": "full-photo-04", "skip": True})
        self.processor.scan_once()
        self.assertEqual(self._receipt(request_id)["status"], "rejected")

    def test_run_path_check_async_receipt(self):
        request_id = "20261123-140509-f2b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "run_path_check")
        self.processor.scan_once()
        self.assertEqual(len(self.hooks.tree_submitted), 1)
        self.assertEqual(self._receipt(request_id)["status"], "accepted")
        self.hooks.tree_submitted[0](True, "扫描完成：6 个共享，用时 2 秒")
        receipt = self._receipt(request_id)
        self.assertEqual(receipt["status"], "done")
        self.assertIn("6 个共享", receipt["message"])

    def test_run_cookie_check_busy_rejected(self):
        self.hooks.services = {"packer": True}
        request_id = "20261123-140510-a3b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "run_cookie_check")
        self.processor.scan_once()
        receipt = self._receipt(request_id)
        self.assertEqual(receipt["status"], "rejected")
        self.assertIn("packer", receipt["message"])
        self.assertEqual(self.hooks.cookie_submitted, [])

    def test_run_cookie_check_async(self):
        request_id = "20261123-140511-b3b2c3d4"
        helpers.write_request(self.paths.requests_dir, request_id, "run_cookie_check")
        self.processor.scan_once()
        self.assertEqual(len(self.hooks.cookie_submitted), 1)
        self.assertEqual(self._receipt(request_id)["status"], "accepted")
        self.hooks.cookie_submitted[0](False, "预检失败：401")
        self.assertEqual(self._receipt(request_id)["status"], "failed")

    def test_done_retention_500(self):
        for index in range(510):
            request_id = "20260101-0000%02d-%08x" % (index % 60, index)
            path = os.path.join(self.paths.done_dir, request_id + ".json")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("{}")
            receipt = os.path.join(self.paths.done_dir, request_id + ".result.json")
            with open(receipt, "w", encoding="utf-8") as fh:
                fh.write("{}")
            stamp = time.time() - (10000 - index)
            os.utime(path, (stamp, stamp))
            os.utime(receipt, (stamp, stamp))
        self.processor.scan_once()
        request_files = [name for name in os.listdir(self.paths.done_dir)
                         if name.endswith(".json") and not name.endswith(".result.json")]
        self.assertEqual(len(request_files), 500)
        self.assertFalse(os.path.exists(
            os.path.join(self.paths.done_dir, "20260101-000000-00000000.json")))

    def test_tmp_files_ignored(self):
        request_id = "20261123-140512-c3b2c3d4"
        path = os.path.join(self.paths.requests_dir, request_id + ".json.tmp")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("{}")
        self.assertEqual(self.processor.scan_once(), 0)
        self.assertTrue(os.path.exists(path))


if __name__ == "__main__":
    unittest.main()
