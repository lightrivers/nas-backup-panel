"""二期请求的分发、参数校验、回执附加字段与 audit.jsonl。"""
import json
import logging
import os
import shutil
import tempfile
import unittest

import helpers

import backupctl
import bc_collect
import bc_requests


def done_result(message="已执行", **extra):
    return {"status": "done", "message": message, "extra": extra}


class OpsStub:
    def __init__(self):
        self.calls = []
        self.result = done_result()

    def _record(self, name, *args):
        self.calls.append((name,) + args)
        return self.result

    def validate_batches(self, batches):
        return self._record("validate_batches", batches)

    def apply_batches(self, batches, base_version):
        return self._record("apply_batches", batches, base_version)

    def rollback_batches(self, version):
        return self._record("rollback_batches", version)

    def set_share_mounted(self, share, mounted):
        return self._record("set_share_mounted", share, mounted)

    def set_excluded(self, path, excluded):
        return self._record("set_excluded", path, excluded)

    def skip_package(self, package, skip):
        return self._record("skip_package", package, skip)


class RequestHooks:
    def __init__(self, ops):
        self.ops = ops
        self.services = {}

    def ack_alert(self, alert_id, hours):
        return "2026-11-24T16:00:00+08:00"

    def test_notify(self):
        return True, None

    def running_services(self):
        return self.services

    def submit_tree_scan(self, callback):
        return True

    def submit_cookie_check(self, callback):
        return True

    @property
    def batches_ops(self):
        return self.ops


class M2RequestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.paths = backupctl.AgentPaths(self.tmp)
        self.paths.ensure()
        self.cfg = helpers.write_config(self.tmp, {
            "root": self.tmp, "volume": os.path.join(self.tmp, "volume1"),
            "nasbackup": self.tmp, "packer": self.tmp, "backupctl": self.tmp,
        }, phase=2)
        self.ops = OpsStub()
        self.hooks = RequestHooks(self.ops)
        self.logger = logging.getLogger("m2-requests-test")
        self.logger.handlers = []
        self.logger.addHandler(logging.NullHandler())
        self.logger.propagate = False
        self.processor = bc_requests.RequestProcessor(
            self.cfg, self.paths, self.logger, self.hooks,
            now_fn=lambda: helpers.FIXED_NOW)
        self.counter = 0

    def new_id(self):
        self.counter += 1
        return "20261123-1406%02d-%08x" % (self.counter % 60, self.counter)

    def send(self, action, params=None):
        request_id = self.new_id()
        helpers.write_request(self.paths.requests_dir, request_id, action, params)
        self.processor.scan_once()
        return request_id, self.receipt(request_id)

    def receipt(self, request_id):
        path = os.path.join(self.paths.done_dir, request_id + ".result.json")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def batches(self):
        return {"shares": ["photo"], "full": {"full-photo-01": ["photo/album_a"]}}

    def audit_lines(self):
        with open(self.paths.audit_log, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]

    # -- 正常分发 --------------------------------------------------------
    def test_validate_dispatches_without_audit(self):
        self.ops.result = done_result("校验通过", problems=[], output="plan ok")
        _request_id, receipt = self.send("validate_batches",
                                         {"batches": self.batches()})
        self.assertEqual(receipt["status"], "done")
        self.assertEqual(receipt["problems"], [])
        self.assertEqual(receipt["output"], "plan ok")
        self.assertEqual(self.ops.calls[0][0], "validate_batches")
        self.assertEqual(self.ops.calls[0][1], self.batches())
        # validate 不写 audit.jsonl
        self.assertFalse(os.path.exists(self.paths.audit_log))

    def test_apply_dispatches_and_writes_audit(self):
        self.ops.result = done_result("已应用", version="20261123-140001",
                                      summary="full-photo-05 增 1 项")
        request_id, receipt = self.send(
            "apply_batches",
            {"batches": self.batches(), "base_version": "20261123-140000"})
        self.assertEqual(receipt["status"], "done")
        self.assertEqual(receipt["version"], "20261123-140001")
        self.assertEqual(self.ops.calls[0],
                         ("apply_batches", self.batches(), "20261123-140000"))
        lines = self.audit_lines()
        self.assertEqual(len(lines), 1)
        entry = lines[0]
        self.assertEqual(entry["at"], receipt["finished_at"])
        self.assertEqual(entry["action"], "apply_batches")
        self.assertEqual(entry["from_ip"], "192.168.2.168")
        self.assertEqual(entry["status"], "done")
        self.assertEqual(entry["message"], "已应用")
        self.assertTrue(os.path.exists(os.path.join(
            self.paths.done_dir, request_id + ".json")))

    def test_audit_dedupes_with_log_tail(self):
        self.ops.result = done_result("已应用")
        self.send("apply_batches",
                  {"batches": self.batches(), "base_version": "20261123-140000"})
        collectors = bc_collect.Collectors(
            self.cfg, helpers.FakeRunner(), self.paths, logger=self.logger,
            now_fn=lambda: helpers.FIXED_NOW)
        entries = collectors.collect_audit(100)
        matching = [item for item in entries if item["action"] == "apply_batches"]
        self.assertEqual(len(matching), 1, entries)

    def test_rejected_write_action_is_audited(self):
        self.ops.result = {"status": "rejected", "message": "打包正在进行",
                           "extra": {}}
        _request_id, receipt = self.send(
            "set_excluded", {"path": "photo/x", "excluded": True})
        self.assertEqual(receipt["status"], "rejected")
        lines = self.audit_lines()
        self.assertEqual(lines[0]["status"], "rejected")
        self.assertEqual(lines[0]["message"], "打包正在进行")

    def test_dispatch_exception_failed_and_audited(self):
        def boom(*_args):
            raise RuntimeError("炸了")
        self.ops.skip_package = boom
        _request_id, receipt = self.send(
            "skip_package", {"package": "full-photo-01", "skip": True})
        self.assertEqual(receipt["status"], "failed")
        self.assertIn("炸了", receipt["message"])
        lines = self.audit_lines()
        self.assertEqual(lines[0]["status"], "failed")

    def test_share_excluded_skip_dispatch(self):
        self.send("set_share_mounted", {"share": "homes", "mounted": True})
        self.send("set_excluded", {"path": "photo/gallery", "excluded": True})
        self.send("skip_package", {"package": "full-data-03", "skip": True})
        self.assertEqual([call[0] for call in self.ops.calls],
                         ["set_share_mounted", "set_excluded", "skip_package"])
        lines = self.audit_lines()
        self.assertEqual(len(lines), 3)

    # -- 参数校验 --------------------------------------------------------
    def _expect_rejected(self, action, params, needle=None):
        request_id, receipt = self.send(action, params)
        self.assertEqual(receipt["status"], "rejected", (action, params, receipt))
        if needle:
            self.assertIn(needle, receipt["message"])
        self.assertEqual(self.ops.calls, [], action)
        return request_id

    def test_missing_params(self):
        for action in ("validate_batches", "apply_batches", "rollback_batches",
                       "set_share_mounted", "set_excluded", "skip_package"):
            self._expect_rejected(action, {}, "缺少参数")

    def test_extra_params(self):
        cases = [
            ("validate_batches", {"batches": self.batches(), "x": 1}),
            ("apply_batches", {"batches": self.batches(),
                               "base_version": "20261123-140000", "x": 1}),
            ("rollback_batches", {"version": "20261123-140000", "x": 1}),
            ("set_share_mounted", {"share": "homes", "mounted": True, "x": 1}),
            ("set_excluded", {"path": "photo", "excluded": True, "x": 1}),
            ("skip_package", {"package": "full-photo-01", "skip": True, "x": 1}),
        ]
        for action, params in cases:
            self._expect_rejected(action, params, "不接受参数")

    def test_wrong_types(self):
        cases = [
            ("validate_batches", {"batches": []}, "batches"),
            ("apply_batches", {"batches": self.batches(), "base_version": "v1"},
             "base_version"),
            ("rollback_batches", {"version": "latest"}, "version"),
            ("set_share_mounted", {"share": "a/b", "mounted": True}, "斜杠"),
            ("set_share_mounted", {"share": "homes", "mounted": "yes"}, "mounted"),
            ("set_excluded", {"path": "/photo", "excluded": True}, "path"),
            ("set_excluded", {"path": "photo", "excluded": 1}, "excluded"),
            ("skip_package", {"package": "photo-01", "skip": True}, "package"),
            ("skip_package", {"package": "full-photo-01", "skip": 1}, "skip"),
        ]
        for action, params, needle in cases:
            self._expect_rejected(action, params, needle)

    def test_phase1_rejects_even_with_valid_params(self):
        self.cfg.raw["phase"] = 1
        _request_id, receipt = self.send(
            "validate_batches", {"batches": self.batches()})
        self.assertEqual(receipt["status"], "rejected")
        self.assertIn("未启用", receipt["message"])
        self.assertEqual(self.ops.calls, [])

    # -- hooks 为 dict 时也能分发（修复一期的 dict/对象不一致） -----------
    def test_dict_hooks(self):
        ops = OpsStub()
        processor = bc_requests.RequestProcessor(
            self.cfg, self.paths, self.logger,
            {
                "ack_alert": lambda alert_id, hours: "x",
                "test_notify": lambda: (True, None),
                "running_services": lambda: {},
                "submit_tree_scan": lambda callback=None: True,
                "submit_cookie_check": lambda callback=None: True,
                "batches_ops": ops,
            },
            now_fn=lambda: helpers.FIXED_NOW)
        request_id = self.new_id()
        helpers.write_request(self.paths.requests_dir, request_id,
                              "validate_batches", {"batches": self.batches()})
        processor.scan_once()
        self.assertEqual(ops.calls[0][0], "validate_batches")
        self.assertEqual(self.receipt(request_id)["status"], "done")

    def test_dict_hooks_legacy_action(self):
        processor = bc_requests.RequestProcessor(
            self.cfg, self.paths, self.logger,
            {
                "ack_alert": lambda alert_id, hours: "2026-11-24T16:00:00+08:00",
                "test_notify": lambda: (True, None),
                "running_services": lambda: {},
                "submit_tree_scan": lambda callback=None: True,
                "submit_cookie_check": lambda callback=None: True,
                "batches_ops": OpsStub(),
            },
            now_fn=lambda: helpers.FIXED_NOW)
        request_id = self.new_id()
        helpers.write_request(self.paths.requests_dir, request_id, "test_notify")
        processor.scan_once()
        self.assertEqual(self.receipt(request_id)["status"], "done")


if __name__ == "__main__":
    unittest.main()
