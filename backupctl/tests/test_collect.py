import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta

import helpers

import bc_collect
import bc_tree
import schema
from bc_util import iso, read_json

NOW = helpers.FIXED_NOW
UPLOADED_PHOTO_03_BYTES = 45724378582


class CollectTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp()
        cls.layout = helpers.build_fake_nas(cls.tmp)
        cls.cfg = helpers.write_config(cls.tmp, cls.layout)
        cls.runner = helpers.FakeRunner()
        import backupctl
        cls.paths = backupctl.AgentPaths(cls.layout["backupctl"])
        cls.paths.ensure()
        boot = NOW - timedelta(days=3)
        cls.collectors = bc_collect.Collectors(
            cls.cfg, cls.runner, cls.paths, now_fn=lambda: NOW,
            uptime_provider=lambda: (3 * 86400, iso(boot)),
            devices=["/dev/sata1", "/dev/sata2"])
        cls.data = cls.collectors.collect_runs()
        cls.runs = cls.data["runs"]
        cls.docker = cls.collectors.collect_docker()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    # --- 日志 / runs / speed -----------------------------------------
    def test_runs_parsed_and_written(self):
        self.assertEqual(len(self.runs), 17)  # 12 上传 + 5 打包
        schema.runs(self.runs)
        path = os.path.join(self.paths.status_dir, "runs.jsonl")
        with open(path, "r", encoding="utf-8") as fh:
            lines = [line for line in fh if line.strip()]
        self.assertEqual(len(lines), 17)
        ids = [run["id"] for run in self.runs]
        self.assertIn("pack-20261122-2000", ids)
        self.assertEqual(len(ids), len(set(ids)))

    def test_pack_failure_has_package(self):
        run = [item for item in self.runs if item["id"] == "pack-20261122-2000"][0]
        self.assertEqual(run["packages"], ["full-photo-04"])
        self.assertIn("source path does not exist", run["detail"])

    def test_second_parse_is_idempotent(self):
        again = self.collectors.collect_runs()["runs"]
        self.assertEqual(again, self.runs)

    def test_speed_files(self):
        path = os.path.join(self.paths.speed_dir, "2026-11-22.json")
        self.assertTrue(os.path.exists(path))
        payload = read_json(path)
        schema.speed(payload)
        self.assertGreater(len(payload["points"]), 100)
        minutes = [point[0] for point in payload["points"]]
        self.assertEqual(minutes, sorted(minutes))
        self.assertEqual(minutes[0], "01:01")
        self.assertTrue(os.path.exists(os.path.join(self.paths.speed_dir, "2026-11-20.json")))

    # --- 包状态 -------------------------------------------------------
    def test_packages(self):
        info = self.collectors.collect_packages(self.runs, self.docker)
        packages = info["packages"]
        schema.packages(read_json(os.path.join(self.paths.status_dir, "packages.json")))
        by_name = {item["name"]: item for item in packages}
        self.assertEqual(len(packages), 11)
        self.assertEqual(by_name["full-photo-01"]["order"], 1)
        self.assertEqual(by_name["full-photo-01"]["state"], "uploaded")
        self.assertEqual(by_name["full-photo-03"]["bytes"], UPLOADED_PHOTO_03_BYTES)
        self.assertEqual(by_name["full-photo-03"]["volumes"], 22)
        self.assertEqual(by_name["full-photo-03"]["verify"]["size"], "ok")
        self.assertEqual(by_name["full-photo-03"]["uploaded_at"], "2026-11-22T01:00:06+08:00")
        self.assertEqual(by_name["full-data-02"]["state"], "to_pack")
        self.assertEqual(by_name["full-photo-04"]["state"], "path_missing")
        self.assertEqual(by_name["full-photo-04"]["missing_entries"],
                         ["photo/gallery/2020-2024_archive/20200721_trip"])
        self.assertIn("source path does not exist", by_name["full-photo-04"]["last_error"])
        self.assertEqual(by_name["full-photo-02"]["upload_first_at"],
                         "2026-11-20T01:00:01+08:00")
        self.assertTrue(all(item["missing_entries"] == []
                            for item in packages if item["state"] == "uploaded"))

    def test_packages_with_tree_estimates(self):
        batches = read_json(os.path.join(self.layout["packer"], "batches.json"))
        entries = []
        for name, paths in batches["full"].items():
            for entry in paths:
                entries.append({"package": name, "entry": entry})
        scanner = bc_tree.TreeScanner(
            self.cfg, entries, {"full-photo-01", "full-photo-02", "full-photo-03"},
            batches["shares"], [], now_fn=lambda: NOW, runner=self.runner, nice=False)
        _tree, stats = scanner.scan()
        info = self.collectors.collect_packages(self.runs, self.docker, tree_stats=stats)
        by_name = {item["name"]: item for item in info["packages"]}
        self.assertGreater(by_name["full-data-02"]["bytes"], 0)
        self.assertIsNone(by_name["full-data-02"]["files"])

    def test_packages_without_tree_have_null_bytes(self):
        info = self.collectors.collect_packages(self.runs, self.docker)
        by_name = {item["name"]: item for item in info["packages"]}
        # 没有树统计时不拿 0 或祖先大小糊弄，直接给 null
        self.assertIsNone(by_name["full-data-02"]["bytes"])
        self.assertIsNone(by_name["full-photo-04"]["bytes"])
        # 已上传/在 outbox 的包仍来自 manifest，是整数
        self.assertIsInstance(by_name["full-photo-01"]["bytes"], int)

    # --- 存储 / 副本 --------------------------------------------------
    def test_storage(self):
        batches = read_json(os.path.join(self.layout["packer"], "batches.json"))
        entries = []
        for name, paths in batches["full"].items():
            for entry in paths:
                entries.append({"package": name, "entry": entry})
        scanner = bc_tree.TreeScanner(
            self.cfg, entries, {"full-photo-01", "full-photo-02", "full-photo-03"},
            batches["shares"], [], now_fn=lambda: NOW, runner=self.runner, nice=False)
        _tree, stats = scanner.scan()
        info = self.collectors.collect_packages(self.runs, self.docker, tree_stats=stats)
        storage = self.collectors.collect_storage(info)
        schema.storage(storage)
        self.assertEqual(storage["volume"]["total"], 3829392842752)
        self.assertEqual(storage["volume"]["avail"], 2599548583936)
        self.assertEqual(storage["next_pack"]["package"], "full-data-02")
        self.assertIsInstance(storage["next_pack"]["est_bytes"], int)
        self.assertGreater(storage["next_pack"]["est_bytes"], 0)
        self.assertTrue(storage["next_pack"]["enough"])
        self.assertIsNone(storage["remote"]["listed_at"])

    def test_schedule_copy(self):
        schedule = self.collectors.collect_schedule()
        schema.schedule(schedule)
        self.assertEqual(schedule["upload"]["start"], "01:00")
        self.assertEqual(schedule["pack"]["start"], "20:00")
        self.assertEqual(schedule["source"], "dsm_task")
        on_disk = read_json(os.path.join(self.paths.status_dir, "schedule.json"))
        self.assertEqual(on_disk, schedule)

    def test_batches_copy_exact(self):
        result = self.collectors.collect_batches_copies()
        original = read_json(os.path.join(self.layout["packer"], "batches.json"))
        copied = read_json(os.path.join(self.paths.status_dir, "batches.json"))
        self.assertEqual(copied, original)
        self.assertEqual(result["batches"], original)
        versions = read_json(os.path.join(self.paths.status_dir, "batches_versions.json"))
        schema.batches_versions(versions)
        self.assertEqual(versions["versions"], [])

    def test_batches_versions_from_backups(self):
        os.makedirs(self.paths.backups_dir, exist_ok=True)
        path = os.path.join(self.paths.backups_dir, "batches.json.20261123-045700")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("{}")
        try:
            self.collectors.collect_batches_copies()
            versions = read_json(os.path.join(self.paths.status_dir, "batches_versions.json"))
            self.assertEqual(versions["versions"][0]["id"], "20261123-045700")
            self.assertEqual(versions["versions"][0]["by"], "manual")
            self.assertGreater(versions["versions"][0]["bytes"], 0)
        finally:
            os.remove(path)

    # --- 健康 ---------------------------------------------------------
    def test_health(self):
        health = self.collectors.collect_health(self.runs, self.docker, force_smart=True)
        schema.health(health)
        self.assertEqual(len(health["smart"]), 2)
        self.assertTrue(all(item["ok"] for item in health["smart"]))
        self.assertEqual(health["smart"][0]["attrs"]["5"], 0)
        self.assertEqual(health["tailscale"]["backend_state"], "Running")
        self.assertTrue(health["tailscale"]["iface_up"])
        names = [item["name"] for item in health["containers"]]
        self.assertIn("nasbackup-openlist-1", names)
        openlist = [item for item in health["containers"]
                    if item["name"] == "nasbackup-openlist-1"][0]
        self.assertGreater(openlist["mem_bytes"], 20 * 1024 ** 2)
        self.assertEqual(health["uptime_seconds"], 3 * 86400)
        self.assertIsNone(health["cookie_check"]["at"])
        baseline = read_json(os.path.join(self.paths.state_dir, "smart_baseline.json"))
        self.assertEqual(baseline["/dev/sata1"]["attrs"]["199"], 0)

    def test_smart_increase_alert_data(self):
        tmp = tempfile.mkdtemp()
        try:
            layout = helpers.build_fake_nas(tmp)
            cfg = helpers.write_config(tmp, layout)
            import backupctl
            paths = backupctl.AgentPaths(layout["backupctl"])
            paths.ensure()
            runner = helpers.FakeRunner()
            collectors = bc_collect.Collectors(
                cfg, runner, paths, now_fn=lambda: NOW,
                uptime_provider=lambda: (3 * 86400, iso(NOW - timedelta(days=3))),
                devices=["/dev/sata1"])
            collectors.collect_health([], {"containers": []}, force_smart=True)
            runner.smart_attrs = _set_attr(SMART_ATTRS(), "197", 3)
            health = collectors.collect_health([], {"containers": []}, force_smart=True)
            self.assertEqual(health["smart"][0]["increased"], ["197"])
            self.assertEqual(health["smart"][0]["baseline"]["197"], 0)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_smart_unreadable(self):
        tmp = tempfile.mkdtemp()
        try:
            layout = helpers.build_fake_nas(tmp)
            cfg = helpers.write_config(tmp, layout)
            import backupctl
            paths = backupctl.AgentPaths(layout["backupctl"])
            paths.ensure()
            runner = helpers.FakeRunner()
            runner.smart_attrs = ""
            collectors = bc_collect.Collectors(
                cfg, runner, paths, now_fn=lambda: NOW,
                uptime_provider=lambda: (1, iso(NOW)),
                devices=["/dev/sata1"])
            health = collectors.collect_health([], {"containers": []}, force_smart=True)
            self.assertFalse(health["smart"][0]["ok"])
            self.assertTrue(health["smart"][0]["error"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_smart_nonzero_exit_with_data_still_ok(self):
        tmp = tempfile.mkdtemp()
        try:
            layout = helpers.build_fake_nas(tmp)
            cfg = helpers.write_config(tmp, layout)
            import backupctl
            paths = backupctl.AgentPaths(layout["backupctl"])
            paths.ensure()
            runner = helpers.FakeRunner()
            runner.smart_rc = 8  # smartctl 位掩码：磁盘即将失效，但属性读到了
            collectors = bc_collect.Collectors(
                cfg, runner, paths, now_fn=lambda: NOW,
                uptime_provider=lambda: (1, iso(NOW)),
                devices=["/dev/sata1"])
            health = collectors.collect_health([], {"containers": []}, force_smart=True)
            self.assertTrue(health["smart"][0]["ok"])
            self.assertIsNone(health["smart"][0]["error"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_run_detail_redacted(self):
        tmp = tempfile.mkdtemp()
        try:
            layout = helpers.build_fake_nas(tmp)
            cfg = helpers.write_config(tmp, layout)
            import backupctl
            paths = backupctl.AgentPaths(layout["backupctl"])
            paths.ensure()
            log_dir = os.path.join(layout["nasbackup"], "logs")
            with open(os.path.join(log_dir, "uploader-202612.log"), "w", encoding="utf-8") as fh:
                fh.write("=== 2026-12-01 01:00:01 upload ===\n")
                fh.write("uploading full-photo-09 to quark:NAS备份/full-photo-09\n")
                fh.write("error: https://example.com/api?token=SECRET\n")
                fh.write("uploader failed with exit code 3\n")
            collectors = bc_collect.Collectors(
                cfg, helpers.FakeRunner(), paths, now_fn=lambda: NOW,
                uptime_provider=lambda: (1, iso(NOW)), devices=[])
            data = collectors.collect_runs()
            run = [item for item in data["runs"] if item["kind"] == "upload"][-1]
            self.assertEqual(run["result"], "failed")
            self.assertNotIn("SECRET", run["detail"])
            with open(os.path.join(paths.status_dir, "runs.jsonl"), "r", encoding="utf-8") as fh:
                self.assertNotIn("SECRET", fh.read())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_last_boot_interrupted_run(self):
        tmp = tempfile.mkdtemp()
        try:
            layout = helpers.build_fake_nas(tmp)
            cfg = helpers.write_config(tmp, layout)
            import backupctl
            paths = backupctl.AgentPaths(layout["backupctl"])
            paths.ensure()
            boot = datetime(2026, 11, 21, 7, 40, tzinfo=helpers.bc_util.TZ)
            collectors = bc_collect.Collectors(
                cfg, helpers.FakeRunner(), paths, now_fn=lambda: NOW,
                uptime_provider=lambda: (100, iso(boot)), devices=[])
            runs = [{
                "id": "upload-20261121-0100", "kind": "upload",
                "started_at": "2026-11-21T01:00:01+08:00",
                "ended_at": "2026-11-21T07:30:00+08:00",
                "result": "interrupted", "packages": ["full-photo-02"],
            }]
            health = collectors.collect_health(runs, {"containers": []}, force_smart=True)
            self.assertEqual(health["last_boot_interrupted_run"]["id"],
                             "upload-20261121-0100")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    # --- 日志尾巴 -----------------------------------------------------
    def test_log_tail_redaction(self):
        log = os.path.join(self.layout["logs"], "uploader-202611.log")
        with open(log, "a", encoding="utf-8") as fh:
            fh.write("GET https://example.com/api?name=1&x=2\n")
            fh.write("cookie=SECRETVALUE\n")
            fh.write("Authorization: Bearer abc\n")
        try:
            payload = self.collectors.collect_log_tail()
            schema.log_tail(payload)
            joined = "\n".join(payload["upload"])
            self.assertNotIn("SECRETVALUE", joined)
            self.assertNotIn("Bearer", joined)
            self.assertIn("https://example.com/api?…", joined)
            self.assertLessEqual(len(payload["upload"]), 200)
            self.assertLessEqual(len(payload["pack"]), 100)
            self.assertLessEqual(len(payload["agent"]), 100)
        finally:
            with open(log, "r", encoding="utf-8") as fh:
                lines = fh.readlines()
            with open(log, "w", encoding="utf-8") as fh:
                fh.writelines(lines[:-3])


class StateTests(unittest.TestCase):
    """包状态的几个分支：in_outbox / skipped / uploading / packing。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)
        self.cfg = helpers.write_config(self.tmp, self.layout)
        import backupctl
        self.paths = backupctl.AgentPaths(self.layout["backupctl"])
        self.paths.ensure()
        self.runner = helpers.FakeRunner()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _collectors(self, now=None):
        boot = (now or NOW) - timedelta(days=1)
        return bc_collect.Collectors(
            self.cfg, self.runner, self.paths, now_fn=lambda: now or NOW,
            uptime_provider=lambda: (86400, iso(boot)),
            devices=["/dev/sata1"])

    def test_in_outbox_and_skipped(self):
        outbox = os.path.join(self.layout["volume"], "backup_staging", "outbox",
                              "full-data-03")
        os.makedirs(outbox, exist_ok=True)
        with open(os.path.join(outbox, "MANIFEST.json"), "w", encoding="utf-8") as fh:
            fh.write("{}")
        with open(os.path.join(outbox, "full-data-03.7z.001"), "wb") as fh:
            fh.write(b"x" * 5000)
        with open(os.path.join(self.paths.state_dir, "skipped.json"), "w",
                  encoding="utf-8") as fh:
            json.dump({"packages": ["full-photo-05"]}, fh)
        collectors = self._collectors()
        runs = collectors.collect_runs()["runs"]
        docker = collectors.collect_docker()
        info = collectors.collect_packages(runs, docker)
        by_name = {item["name"]: item for item in info["packages"]}
        self.assertEqual(by_name["full-data-03"]["state"], "in_outbox")
        self.assertGreater(by_name["full-data-03"]["bytes"], 0)
        self.assertEqual(by_name["full-photo-05"]["state"], "skipped")
        self.assertIn("full-photo-05", info["skipped"])
        self.assertNotIn("full-photo-05", info["outbox"])

    def test_uploading_state(self):
        import bc_util
        now = bc_util.now()
        log_dir = self.layout["logs"]
        with open(os.path.join(log_dir, "uploader-202612.log"), "w", encoding="utf-8") as fh:
            fh.write("=== %s upload ===\n" % now.strftime("%Y-%m-%d %H:%M:%S"))
            fh.write("uploading full-data-02 to quark:NAS备份/full-data-02\n")
        self.runner.docker_ps = (
            "nasbackup-uploader-run-1|Up 1 minute|"
            "com.docker.compose.project=nasbackup,"
            "com.docker.compose.service=uploader,"
            "com.docker.compose.oneoff=True\n"
            "nasbackup-openlist-1|Up 3 days|"
            "com.docker.compose.project=nasbackup,"
            "com.docker.compose.service=openlist\n")
        collectors = self._collectors(now)
        data = collectors.collect_runs()
        self.assertIsNotNone(data["open_upload"])
        docker = collectors.collect_docker()
        info = collectors.collect_packages(data["runs"], docker,
                                           open_upload=data["open_upload"])
        by_name = {item["name"]: item for item in info["packages"]}
        self.assertEqual(by_name["full-data-02"]["state"], "uploading")

    def test_packing_state(self):
        import bc_util
        now = bc_util.now()
        log_dir = self.layout["logs"]
        with open(os.path.join(log_dir, "packer-202612.log"), "w", encoding="utf-8") as fh:
            fh.write("=== %s pack ===\n" % now.strftime("%Y-%m-%d %H:%M:%S"))
            fh.write("packing full-photo-05: 1 files, 100 bytes (0.0 GiB)\n")
        self.runner.docker_ps = (
            "nasbackup-packer-run-1|Up 1 minute|"
            "com.docker.compose.project=nasbackup,"
            "com.docker.compose.service=packer,"
            "com.docker.compose.oneoff=True\n")
        collectors = self._collectors(now)
        data = collectors.collect_runs()
        self.assertIsNotNone(data["open_pack"])
        docker = collectors.collect_docker()
        info = collectors.collect_packages(data["runs"], docker,
                                           open_pack=data["open_pack"])
        by_name = {item["name"]: item for item in info["packages"]}
        self.assertEqual(by_name["full-photo-05"]["state"], "packing")

    def test_audit_entries(self):
        with open(self.paths.audit_log, "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"at": "2026-11-23T12:00:00+08:00",
                                 "action": "apply_batches",
                                 "from_ip": "192.168.2.168", "status": "done",
                                 "message": "应用了 3 处改动"}, ensure_ascii=False) + "\n")
            fh.write(json.dumps({"at": "2026-11-23T11:00:00+08:00",
                                 "action": "x", "message": "很旧的记录"}, ensure_ascii=False) + "\n")
            fh.write(json.dumps({"at": "2026-11-23T10:00:00+08:00",
                                 "action": "x", "message": "cookie=SECRET"},
                                ensure_ascii=False) + "\n")
        done_dir = self.paths.done_dir
        os.makedirs(done_dir, exist_ok=True)
        request_id = "20261123-130000-aaaaaaaa"
        with open(os.path.join(done_dir, request_id + ".json"), "w", encoding="utf-8") as fh:
            json.dump({"id": request_id, "action": "ack_alert", "params": {},
                       "from_ip": "192.168.2.5"}, fh)
        with open(os.path.join(done_dir, request_id + ".result.json"), "w",
                  encoding="utf-8") as fh:
            json.dump({"schema": 1, "id": request_id, "action": "ack_alert",
                       "status": "done", "message": "已静音到 ...",
                       "finished_at": "2026-11-23T13:00:00+08:00"}, fh, ensure_ascii=False)
        request_id2 = "20261123-123000-bbbbbbbb"
        with open(os.path.join(done_dir, request_id2 + ".result.json"), "w",
                  encoding="utf-8") as fh:
            json.dump({"schema": 1, "id": request_id2, "action": "test_notify",
                       "status": "failed", "message": "notify failed",
                       "finished_at": "2026-11-23T12:30:00+08:00"}, fh, ensure_ascii=False)
        payload = self._collectors().collect_log_tail()
        schema.log_tail(payload)
        audit = payload["audit"]
        self.assertEqual(len(audit), 5)
        self.assertEqual(audit[0]["at"], "2026-11-23T13:00:00+08:00")
        self.assertEqual(audit[0]["from_ip"], "192.168.2.5")
        self.assertEqual(audit[0]["status"], "done")
        self.assertEqual(audit[1]["at"], "2026-11-23T12:30:00+08:00")
        self.assertIsNone(audit[1]["from_ip"])
        self.assertEqual(audit[2]["action"], "apply_batches")
        messages = " ".join(str(item["message"]) for item in audit)
        self.assertNotIn("SECRET", messages)
        self.assertIn("已隐藏", messages)


def SMART_ATTRS():
    return helpers.SMART_ATTRS


def _set_attr(text, attr_id, value):
    out = []
    for line in text.splitlines():
        fields = line.split()
        if len(fields) >= 10 and fields[0].isdigit() and str(int(fields[0])) == attr_id:
            fields[9] = str(value)
            out.append("  ".join(fields))
        else:
            out.append(line)
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    unittest.main()
