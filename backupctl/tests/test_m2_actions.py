"""二期动作（BatchesOps）：校验/应用/回滚、共享挂载、不备份、跳过包。"""
import json
import logging
import os
import shutil
import tempfile
import unittest

import helpers

import backupctl
import bc_batches
import bc_versions
from bc_runner import CommandResult
from bc_util import read_json

FIXED = helpers.FIXED_NOW


def read_bytes(path):
    with open(path, "rb") as fh:
        return fh.read()


class OpsHooks:
    def __init__(self):
        self.services = {}
        self.batches_changed = 0
        self.excluded_changed = 0
        self.skip_changed = 0
        self.tree_scans = 0

    def running(self):
        return self.services

    def on_batches(self):
        self.batches_changed += 1

    def on_excluded(self):
        self.excluded_changed += 1

    def on_skip(self):
        self.skip_changed += 1

    def tree_scan(self, callback=None):
        self.tree_scans += 1
        return True


class TimeoutRunner(helpers.FakeRunner):
    def run(self, args, cwd=None, timeout=None, ok_codes=(0,), input_text=None):
        if any("pack.py" in str(item) for item in args):
            return CommandResult(args, -1, "", "命令超时", timed_out=True)
        return super().run(args, cwd=cwd, timeout=timeout, ok_codes=ok_codes,
                           input_text=input_text)


class OpsTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.layout = helpers.build_fake_nas(self.tmp)
        self.cfg = helpers.write_config(self.tmp, self.layout, phase=2)
        self.cfg.raw["paths"]["backupctl"] = self.layout["backupctl"]
        self.paths = backupctl.AgentPaths(self.layout["backupctl"])
        self.paths.ensure()
        self.runner = helpers.FakeRunner()
        self.hooks = OpsHooks()
        self.logger = logging.getLogger("m2-ops-test")
        self.logger.handlers = []
        self.logger.addHandler(logging.NullHandler())
        self.logger.propagate = False
        bc_versions.BatchesVersions(
            self.cfg, self.paths, logger=self.logger,
            now_fn=lambda: FIXED).ensure()
        self.ops = bc_batches.BatchesOps(
            self.cfg, self.paths, self.runner, logger=self.logger,
            now_fn=lambda: FIXED,
            running_services=self.hooks.running,
            pack_running=lambda: getattr(self, "pack_running_value", False),
            on_batches_changed=self.hooks.on_batches,
            on_excluded_changed=self.hooks.on_excluded,
            on_skip_changed=self.hooks.on_skip,
            tree_scan=self.hooks.tree_scan)
        self.batches_path = os.path.join(self.layout["packer"], "batches.json")
        self.current = read_json(self.batches_path)
        self.version = self.ops.current_version()
        self.assertEqual(self.version, "20261123-140000")

    def reload(self):
        self.current = read_json(self.batches_path)
        return self.current

    def backup_files(self):
        return sorted(
            name for name in os.listdir(self.paths.backups_dir)
            if name.startswith("batches.json."))

    def add_existing_entry(self, batches=None):
        """在假 NAS 上造一个真实存在的新目录，加到 full-photo-05。"""
        os.makedirs(os.path.join(self.layout["volume"], "photo", "new_added_dir"))
        with open(os.path.join(self.layout["volume"], "photo", "new_added_dir", "a.jpg"),
                  "wb") as fh:
            fh.write(b"x")
        batches = json.loads(json.dumps(batches or self.current))
        batches["full"]["full-photo-05"].append("photo/new_added_dir")
        return batches


class ValidateTests(OpsTestBase):
    def test_validate_passes_and_runs_plan(self):
        result = self.ops.validate_batches(self.current)
        self.assertEqual(result["status"], "done", result)
        self.assertEqual(result["extra"]["problems"], [])
        self.assertIn("dry-run 通过", result["message"])
        self.assertIn("8 个待打包包", result["message"])
        self.assertEqual(result["extra"]["output"].strip(), "plan ok: 10 packages")
        plan_calls = [call for call in self.runner.calls
                      if "pack.py" in " ".join(call["args"])]
        self.assertEqual(len(plan_calls), 8)  # 11 个包 - 3 个已上传
        uploaded = {"full-photo-01", "full-photo-02", "full-photo-03"}
        seen_packages = set()
        for call in plan_calls:
            self.assertEqual(call["cwd"], self.layout["nasbackup"])
            args = call["args"]
            for needle in ("compose", "run", "--rm", "-T", "packer", "python3",
                           "/app/pack.py", "full", "--dry-run", "--allow-pending",
                           "--batches", "/secrets/packer/batches.draft.json"):
                self.assertIn(needle, args)
            package = args[-1]  # 包名放在最后（与 NAS 实测命令一致）
            self.assertNotIn(package, uploaded)
            seen_packages.add(package)
        self.assertEqual(seen_packages, set(self.current["full"]) - uploaded)
        # 草稿用完就删
        self.assertFalse(os.path.exists(
            os.path.join(self.layout["packer"], "batches.draft.json")))

    def test_validate_uploaded_package_with_missing_path_still_passes(self):
        # 已上传的包源路径失效无所谓：不做路径检查、不跑 dry-run
        missing_dir = os.path.join(self.layout["volume"], "photo", "album_a")
        shutil.rmtree(missing_dir)
        result = self.ops.validate_batches(self.current)
        self.assertEqual(result["status"], "done", result)
        plan_calls = [call for call in self.runner.calls
                      if "pack.py" in " ".join(call["args"])]
        packages = [call["args"][-1] for call in plan_calls]
        self.assertNotIn("full-photo-01", packages)

    def test_validate_with_only_uploaded_packages_skips_dry_run(self):
        uploaded_only = {
            "shares": self.current["shares"],
            "full": {name: self.current["full"][name]
                     for name in ("full-photo-01", "full-photo-02", "full-photo-03")},
        }
        result = self.ops.validate_batches(uploaded_only)
        self.assertEqual(result["status"], "done", result)
        self.assertIn("没有需要打包的包", result["message"])
        self.assertEqual([call for call in self.runner.calls
                          if "pack.py" in " ".join(call["args"])], [])

    def test_draft_exists_with_content_during_plan(self):
        seen = {}
        original = self.runner.run

        def spy(args, cwd=None, timeout=None, ok_codes=(0,), input_text=None):
            if any("pack.py" in str(item) for item in args):
                draft = os.path.join(self.layout["packer"], "batches.draft.json")
                seen["exists"] = os.path.exists(draft)
                seen["content"] = read_json(draft)
            return original(args, cwd=cwd, timeout=timeout)
        self.runner.run = spy
        result = self.ops.validate_batches(self.current)
        self.assertEqual(result["status"], "done")
        self.assertTrue(seen["exists"])
        self.assertEqual(seen["content"], self.current)

    def test_validate_static_problems(self):
        bad = json.loads(json.dumps(self.current))
        bad["full"]["full-photo-01"] = ["photo/album_a", "photo/album_a"]
        result = self.ops.validate_batches(bad)
        self.assertEqual(result["status"], "rejected")
        self.assertTrue(result["extra"]["problems"])
        self.assertNotIn("output", result["extra"])

    def test_validate_uploaded_package_immutable(self):
        bad = json.loads(json.dumps(self.current))
        bad["full"]["full-photo-01"] = bad["full"]["full-photo-01"][:-1]
        result = self.ops.validate_batches(bad)
        self.assertEqual(result["status"], "rejected")
        self.assertTrue(any("已上传" in item for item in result["extra"]["problems"]))

    def test_validate_new_entry_missing(self):
        bad = json.loads(json.dumps(self.current))
        bad["full"]["full-photo-05"].append("photo/根本不存在的目录")
        result = self.ops.validate_batches(bad)
        self.assertEqual(result["status"], "rejected")
        self.assertTrue(any("不存在" in item for item in result["extra"]["problems"]))

    def test_validate_plan_failure_keeps_last_50_lines(self):
        self.runner.plan_rc = 1
        self.runner.plan_out = "\n".join("line %d" % index for index in range(60))
        result = self.ops.validate_batches(self.current)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("退出码 1", result["message"])
        self.assertIn("full-data-02", result["message"])
        output = result["extra"]["output"]
        lines = output.splitlines()
        self.assertEqual(len(lines), 50)
        self.assertEqual(lines[0], "line 10")
        self.assertEqual(lines[-1], "line 59")

    def test_validate_plan_output_redacted(self):
        self.runner.plan_out = "ok\ncookie=SESSDATA=secret\nAuthorization: Bearer x\n"
        result = self.ops.validate_batches(self.current)
        self.assertEqual(result["status"], "done")
        output = result["extra"]["output"].lower()
        self.assertNotIn("cookie", output)
        self.assertNotIn("authorization", output)
        self.assertIn("ok", output)

    def test_validate_plan_timeout(self):
        self.ops.runner = TimeoutRunner()
        result = self.ops.validate_batches(self.current)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("超时", result["message"])

    def test_validate_not_object(self):
        result = self.ops.validate_batches([])
        self.assertEqual(result["status"], "rejected")


class ApplyTests(OpsTestBase):
    def test_apply_success(self):
        new = self.add_existing_entry()
        old_bytes = read_bytes(self.batches_path)
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "done", result)
        self.assertEqual(result["extra"]["version"], "20261123-140001")
        self.assertIn("full-photo-05 增 1 项", result["extra"]["summary"])
        written = self.reload()
        self.assertIn("photo/new_added_dir", written["full"]["full-photo-05"])
        backups = self.backup_files()
        self.assertEqual(backups, ["batches.json.20261123-140000",
                                   "batches.json.20261123-140001"])
        with open(os.path.join(self.paths.backups_dir,
                               "batches.json.20261123-140001"), "rb") as fh:
            self.assertEqual(fh.read(), old_bytes)
        meta = bc_versions.load_meta(self.paths)
        info = meta["versions"]["20261123-140001"]
        self.assertEqual(info["by"], "agent")
        self.assertIn("full-photo-05 增 1 项", info["summary"])
        self.assertEqual(self.hooks.batches_changed, 1)
        self.assertEqual(self.hooks.tree_scans, 1)

    def test_apply_wrong_base_version(self):
        new = self.add_existing_entry()
        before = read_bytes(self.batches_path)
        result = self.ops.apply_batches(new, "20260101-000000")
        self.assertEqual(result["status"], "rejected")
        self.assertIn("版本已变化", result["message"])
        self.assertEqual(read_bytes(self.batches_path), before)
        self.assertEqual(len(self.backup_files()), 1)

    def test_apply_when_packer_running(self):
        self.hooks.services = {"packer": True}
        new = self.add_existing_entry()
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("打包正在", result["message"])

    def test_apply_when_overview_says_pack(self):
        # docker ps 里看不到 packer，但 overview 仍判定在打包 → 也拒绝
        self.pack_running_value = True
        new = self.add_existing_entry()
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("打包正在", result["message"])

    def test_apply_uploaded_package_modified(self):
        bad = json.loads(json.dumps(self.current))
        bad["full"]["full-photo-02"] = bad["full"]["full-photo-02"][:-1]
        result = self.ops.apply_batches(bad, self.version)
        self.assertEqual(result["status"], "rejected")
        self.assertTrue(any("已上传" in item for item in result["extra"]["problems"]))
        self.assertEqual(len(self.backup_files()), 1)

    def test_apply_plan_failure(self):
        self.runner.plan_rc = 1
        self.runner.plan_out = "bad"
        new = self.add_existing_entry()
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("退出码 1", result["message"])
        self.assertNotIn("photo/new_added_dir", self.reload()["full"]["full-photo-05"])

    def test_apply_removing_non_uploaded_package(self):
        new = json.loads(json.dumps(self.current))
        del new["full"]["full-data-04"]
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "done", result)
        self.assertNotIn("full-data-04", self.reload()["full"])

    def test_apply_removing_uploaded_package(self):
        new = json.loads(json.dumps(self.current))
        del new["full"]["full-photo-03"]
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "rejected")
        self.assertTrue(any("不能删除" in item for item in result["extra"]["problems"]))

    def test_apply_without_batches_file(self):
        os.remove(self.batches_path)
        result = self.ops.apply_batches({"shares": [], "full": {}}, self.version)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("batches.json", result["message"])

    def test_backups_pruned_to_30(self):
        for index in range(35):
            path = os.path.join(self.paths.backups_dir,
                                "batches.json.20260101-%06d" % index)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("{}")
        new = self.add_existing_entry()
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "done", result)
        names = sorted(name for name in os.listdir(self.paths.backups_dir)
                       if name.startswith("batches.json."))
        self.assertEqual(len(names), 30)
        self.assertNotIn("batches.json.20260101-000000", names)
        self.assertIn("batches.json.20261123-140001", names)


class RollbackTests(OpsTestBase):
    def prepare_two_versions(self):
        """当前 A；应用 B（A + 新条目）；返回 (A, B, v2)。"""
        original = json.loads(json.dumps(self.current))
        new = self.add_existing_entry()
        result = self.ops.apply_batches(new, self.version)
        self.assertEqual(result["status"], "done", result)
        return original, new, result["extra"]["version"]

    def test_rollback_success(self):
        original, _new, v2 = self.prepare_two_versions()
        before_rollback = self.reload()  # B
        result = self.ops.rollback_batches(v2)
        self.assertEqual(result["status"], "done", result)
        self.assertIn("回滚到 %s" % v2, result["message"])
        restored = self.reload()
        self.assertEqual(restored, original)
        backups = self.backup_files()
        self.assertEqual(backups[-1], "batches.json.20261123-140002")
        meta = bc_versions.load_meta(self.paths)
        info = meta["versions"]["20261123-140002"]
        self.assertEqual(info["summary"], "回滚到 %s" % v2)
        self.assertEqual(info["by"], "manual")
        # 回滚前的 B 内容也存了一份
        with open(os.path.join(self.paths.backups_dir,
                               "batches.json.20261123-140002"), "r",
                  encoding="utf-8") as fh:
            self.assertEqual(json.load(fh), before_rollback)
        self.assertEqual(self.hooks.batches_changed, 2)

    def test_rollback_unknown_version(self):
        result = self.ops.rollback_batches("20200101-000000")
        self.assertEqual(result["status"], "rejected")
        self.assertIn("没有这个版本", result["message"])
        result = self.ops.rollback_batches("bad-version")
        self.assertEqual(result["status"], "rejected")

    def test_rollback_corrupt_version_file(self):
        path = os.path.join(self.paths.backups_dir, "batches.json.20260101-000000")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("{broken")
        result = self.ops.rollback_batches("20260101-000000")
        self.assertEqual(result["status"], "rejected")
        self.assertIn("损坏", result["message"])

    def test_rollback_uploaded_conflict(self):
        path = os.path.join(self.paths.backups_dir, "batches.json.20260101-000000")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"shares": ["photo"], "full": {}}, fh, ensure_ascii=False)
        result = self.ops.rollback_batches("20260101-000000")
        self.assertEqual(result["status"], "rejected")
        self.assertTrue(any("已上传" in item for item in result["extra"]["problems"]))

    def test_rollback_when_packer_running(self):
        _original, _new, v2 = self.prepare_two_versions()
        self.hooks.services = {"packer": True}
        result = self.ops.rollback_batches(v2)
        self.assertEqual(result["status"], "rejected")


class ShareMountTests(OpsTestBase):
    def compose_text(self):
        with open(self.layout["compose"], "r", encoding="utf-8", newline="") as fh:
            return fh.read()

    def test_add_share(self):
        result = self.ops.set_share_mounted("homes", True)
        self.assertEqual(result["status"], "done", result)
        self.assertIn("homes", result["message"])
        volume = self.layout["volume"].replace("\\", "/")
        expected = "      - %s/homes:/data/homes:ro" % volume
        self.assertIn(expected, self.compose_text())
        self.assertIn("homes", self.reload()["shares"])
        self.assertTrue(os.path.exists(os.path.join(
            self.paths.backups_dir, "compose.yaml.20261123-140000")))
        self.assertEqual(self.backup_files(), ["batches.json.20261123-140000",
                                               "batches.json.20261123-140001"])
        meta = bc_versions.load_meta(self.paths)
        self.assertEqual(meta["versions"]["20261123-140001"]["summary"], "加共享 homes")
        config_calls = [call for call in self.runner.calls
                        if call["args"][1:3] == ["compose", "config"]]
        self.assertEqual(len(config_calls), 1)
        self.assertEqual(config_calls[0]["cwd"], self.layout["nasbackup"])
        self.assertEqual(self.hooks.batches_changed, 1)
        self.assertEqual(self.hooks.tree_scans, 1)

    def test_add_share_idempotent(self):
        self.ops.set_share_mounted("homes", True)
        compose_before = self.compose_text()
        backups_before = self.backup_files()
        result = self.ops.set_share_mounted("homes", True)
        self.assertEqual(result["status"], "done")
        self.assertIn("已经是", result["message"])
        self.assertEqual(self.compose_text(), compose_before)
        self.assertEqual(self.backup_files(), backups_before)

    def test_add_missing_share(self):
        result = self.ops.set_share_mounted("不存在的共享", True)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("不存在", result["message"])

    def test_remove_share_in_use(self):
        compose_before = self.compose_text()
        result = self.ops.set_share_mounted("projects", False)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("条目", result["message"])
        self.assertEqual(self.compose_text(), compose_before)
        self.assertEqual(len(self.backup_files()), 1)

    def test_remove_share_after_add(self):
        self.ops.set_share_mounted("homes", True)
        result = self.ops.set_share_mounted("homes", False)
        self.assertEqual(result["status"], "done", result)
        volume = self.layout["volume"].replace("\\", "/")
        self.assertNotIn("%s/homes:" % volume, self.compose_text())
        self.assertNotIn("homes", self.reload()["shares"])

    def test_compose_config_failure_restores(self):
        compose_before = self.compose_text()
        self.runner.compose_config_rc = 1
        self.runner.compose_config_err = "invalid compose"
        result = self.ops.set_share_mounted("homes", True)
        self.assertEqual(result["status"], "failed")
        self.assertIn("compose config", result["message"])
        self.assertEqual(self.compose_text(), compose_before)
        self.assertNotIn("homes", self.reload()["shares"])
        self.assertEqual(len(self.backup_files()), 1)

    def test_pack_running(self):
        self.hooks.services = {"packer": True}
        result = self.ops.set_share_mounted("homes", True)
        self.assertEqual(result["status"], "rejected")

    def test_missing_compose(self):
        os.remove(self.layout["compose"])
        result = self.ops.set_share_mounted("homes", True)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("compose.yaml", result["message"])

    def test_compose_backups_pruned_to_30(self):
        for index in range(35):
            path = os.path.join(self.paths.backups_dir,
                                "compose.yaml.20260101-%06d" % index)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("x")
        result = self.ops.set_share_mounted("homes", True)
        self.assertEqual(result["status"], "done", result)
        names = [name for name in os.listdir(self.paths.backups_dir)
                 if name.startswith("compose.yaml.")]
        self.assertEqual(len(names), 30)


class ExcludedSkipTests(OpsTestBase):
    def state(self, name):
        return read_json(os.path.join(self.paths.state_dir, name), None)

    def test_set_excluded_roundtrip(self):
        result = self.ops.set_excluded("photo/gallery/2026_new", True)
        self.assertEqual(result["status"], "done")
        self.assertEqual(self.state("excluded.json"),
                         {"paths": ["photo/gallery/2026_new"]})
        self.assertEqual(self.hooks.excluded_changed, 1)
        self.assertEqual(self.hooks.tree_scans, 1)
        result = self.ops.set_excluded("photo/gallery/2026_new", False)
        self.assertEqual(result["status"], "done")
        self.assertEqual(self.state("excluded.json"), {"paths": []})

    def test_set_excluded_invalid_path(self):
        for path in ("/photo", "photo/../x", "photo\\x", ""):
            result = self.ops.set_excluded(path, True)
            self.assertEqual(result["status"], "rejected", path)

    def test_skip_package_roundtrip(self):
        result = self.ops.skip_package("full-data-03", True)
        self.assertEqual(result["status"], "done")
        self.assertEqual(self.state("skipped.json"), {"packages": ["full-data-03"]})
        self.assertEqual(self.hooks.skip_changed, 1)
        result = self.ops.skip_package("full-data-03", False)
        self.assertEqual(result["status"], "done")
        self.assertEqual(self.state("skipped.json"), {"packages": []})

    def test_skip_unknown_package(self):
        result = self.ops.skip_package("full-nope-01", True)
        self.assertEqual(result["status"], "rejected")
        self.assertIn("没有这个包", result["message"])

    def test_skip_uploaded_package_allowed(self):
        result = self.ops.skip_package("full-photo-01", True)
        self.assertEqual(result["status"], "done")


if __name__ == "__main__":
    unittest.main()
