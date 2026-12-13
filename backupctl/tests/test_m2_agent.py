"""二期动作经 Agent 的端到端测试：请求 → 文件 → 状态刷新 → 审计。"""
import json
import os
import shutil
import tempfile
import unittest

import helpers

import bc_batches
import bc_versions
from bc_util import read_json


def read_bytes(path):
    with open(path, "rb") as fh:
        return fh.read()


class M2AgentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)
        self.agent, self.runner, self.paths = helpers.make_agent(
            self.layout, phase=2, notify=False)
        errors = self.agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(errors, [])
        self.counter = 0
        self.batches_path = os.path.join(self.layout["packer"], "batches.json")

    def tearDown(self):
        self.agent.stop_event.set()
        thread = getattr(self.agent, "tree_thread", None)
        if thread is not None and thread.is_alive():
            thread.join(timeout=30)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def wait_tree(self):
        thread = getattr(self.agent, "tree_thread", None)
        if thread is not None:
            thread.join(timeout=30)
            self.assertFalse(thread.is_alive(), "目录树扫描没有在 30 秒内结束")

    def send(self, action, params):
        self.counter += 1
        request_id = "20261123-1415%02d-%08x" % (self.counter % 60, self.counter)
        helpers.write_request(self.paths.requests_dir, request_id, action, params)
        self.agent.request_processor.scan_once()
        path = os.path.join(self.paths.done_dir, request_id + ".result.json")
        with open(path, "r", encoding="utf-8") as fh:
            return request_id, json.load(fh)

    def add_existing_entry(self):
        os.makedirs(os.path.join(self.layout["volume"], "photo", "端到端目录"))
        with open(os.path.join(self.layout["volume"], "photo", "端到端目录", "a.jpg"),
                  "wb") as fh:
            fh.write(b"x")
        batches = read_json(self.batches_path)
        batches["full"]["full-photo-05"].append("photo/端到端目录")
        return batches

    # -- apply -----------------------------------------------------------
    def test_apply_through_agent(self):
        version = bc_batches.current_version_id(self.paths)
        self.assertEqual(version, "20261123-140000")
        new = self.add_existing_entry()
        _request_id, receipt = self.send(
            "apply_batches", {"batches": new, "base_version": version})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(receipt["version"], "20261123-140001")

        formal = read_json(self.batches_path)
        self.assertIn("photo/端到端目录", formal["full"]["full-photo-05"])
        # status/batches.json 与正式文件逐字节相同
        status_batches = os.path.join(self.paths.status_dir, "batches.json")
        self.assertEqual(read_bytes(status_batches), read_bytes(self.batches_path))
        versions = read_json(os.path.join(self.paths.status_dir,
                                          "batches_versions.json"))
        ids = [item["id"] for item in versions["versions"]]
        self.assertEqual(ids, ["20261123-140001", "20261123-140000"])
        newest = versions["versions"][0]
        self.assertEqual(newest["summary"], "full-photo-05 增 1 项")
        self.assertEqual(newest["by"], "agent")
        # 回执与审计
        with open(self.paths.audit_log, "r", encoding="utf-8") as fh:
            audit = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(audit[-1]["action"], "apply_batches")
        self.assertEqual(audit[-1]["at"], receipt["finished_at"])
        # 未上传的包逐个 dry-run 校验过
        plan_calls = [call for call in self.runner.calls
                      if "pack.py" in " ".join(call["args"])]
        self.assertGreaterEqual(len(plan_calls), 1)
        self.assertEqual(plan_calls[0]["cwd"], self.layout["nasbackup"])
        self.assertIn("--dry-run", plan_calls[0]["args"])
        self.assertIn("--allow-pending", plan_calls[0]["args"])
        # packages.json 里 full-photo-05 的条目也更新了
        packages = read_json(os.path.join(self.paths.status_dir, "packages.json"))
        entry = [item for item in packages["packages"]
                 if item["name"] == "full-photo-05"][0]
        self.assertIn("photo/端到端目录", entry["entries"])
        self.wait_tree()
        tree = read_json(os.path.join(self.paths.status_dir, "tree.json"))
        self.assertIn("shares", tree)

    def test_apply_rejected_when_packer_running(self):
        version = bc_batches.current_version_id(self.paths)
        new = self.add_existing_entry()
        before = read_bytes(self.batches_path)
        self.runner.docker_ps = helpers.DOCKER_PS_OUTPUT + (
            "nasbackup-packer-1|Up 2 minutes|"
            "com.docker.compose.project=nasbackup,"
            "com.docker.compose.service=packer,"
            "com.docker.compose.oneoff=False\n")
        _request_id, receipt = self.send(
            "apply_batches", {"batches": new, "base_version": version})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("打包正在", receipt["message"])
        self.assertEqual(read_bytes(self.batches_path), before)
        self.assertEqual(bc_batches.current_version_id(self.paths), version)

    def test_rollback_through_agent(self):
        version = bc_batches.current_version_id(self.paths)
        original = read_json(self.batches_path)
        new = self.add_existing_entry()
        _request_id, receipt = self.send(
            "apply_batches", {"batches": new, "base_version": version})
        self.assertEqual(receipt["status"], "done", receipt)
        target = receipt["version"]
        _request_id, receipt = self.send(
            "rollback_batches", {"version": target})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("回滚到 %s" % target, receipt["message"])
        self.assertEqual(read_json(self.batches_path), original)

    def test_apply_rejected_when_overview_says_pack(self):
        version = bc_batches.current_version_id(self.paths)
        new = self.add_existing_entry()
        before = read_bytes(self.batches_path)
        self.agent.m["running"] = {"kind": "pack"}
        try:
            _request_id, receipt = self.send(
                "apply_batches", {"batches": new, "base_version": version})
        finally:
            self.agent.m["running"] = None
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("打包正在", receipt["message"])
        self.assertEqual(read_bytes(self.batches_path), before)

    # -- 共享 / 排除 / 跳过 ----------------------------------------------
    def test_set_share_mounted_through_agent(self):
        before_shares = read_json(self.batches_path)["shares"]
        _request_id, receipt = self.send(
            "set_share_mounted", {"share": "homes", "mounted": True})
        self.assertEqual(receipt["status"], "done", receipt)
        with open(self.layout["compose"], "r", encoding="utf-8") as fh:
            compose = fh.read()
        self.assertIn("/homes:/data/homes:ro", compose)
        after = read_json(self.batches_path)
        self.assertIn("homes", after["shares"])
        self.assertEqual(len(after["shares"]), len(before_shares) + 1)
        # compose 备份留在 backups 里
        names = os.listdir(self.paths.backups_dir)
        self.assertTrue(any(name.startswith("compose.yaml.") for name in names))
        # docker compose config -q 跑过
        config_calls = [call for call in self.runner.calls
                        if call["args"][1:3] == ["compose", "config"]]
        self.assertEqual(len(config_calls), 1)
        self.assertEqual(config_calls[0]["cwd"], self.layout["nasbackup"])
        self.wait_tree()

    def test_set_excluded_through_agent(self):
        _request_id, receipt = self.send(
            "set_excluded", {"path": "photo/gallery/2026_new", "excluded": True})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(read_json(os.path.join(self.paths.state_dir,
                                                "excluded.json")),
                         {"paths": ["photo/gallery/2026_new"]})
        self.agent.m["excluded_paths"]  # 采集输入在下次 overview 时会刷新
        self.agent.refresh_overview(notify=False)
        self.assertIn("photo/gallery/2026_new", self.agent.m["excluded_paths"])
        self.wait_tree()
        tree = read_json(os.path.join(self.paths.status_dir, "tree.json"))
        self.assertTrue(tree["shares"])

    def test_skip_package_through_agent(self):
        _request_id, receipt = self.send(
            "skip_package", {"package": "full-data-03", "skip": True})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(read_json(os.path.join(self.paths.state_dir,
                                                "skipped.json")),
                         {"packages": ["full-data-03"]})
        packages = read_json(os.path.join(self.paths.status_dir, "packages.json"))
        entry = [item for item in packages["packages"]
                 if item["name"] == "full-data-03"][0]
        self.assertEqual(entry["state"], "skipped")

    def test_validate_through_agent(self):
        version = bc_batches.current_version_id(self.paths)
        batches = read_json(self.batches_path)
        _request_id, receipt = self.send(
            "validate_batches", {"batches": batches})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(receipt["problems"], [])
        self.assertIn("校验通过", receipt["message"])
        self.assertEqual(bc_batches.current_version_id(self.paths), version)
        # 版本列表没变
        versions = read_json(os.path.join(self.paths.status_dir,
                                          "batches_versions.json"))
        self.assertEqual(len(versions["versions"]), 1)


if __name__ == "__main__":
    unittest.main()
