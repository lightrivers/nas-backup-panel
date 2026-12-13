import json
import os
import shutil
import tempfile
import unittest

import helpers

import backupctl
from bc_util import read_json


class CliTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_version(self):
        self.assertEqual(backupctl.main(["--version"]), 0)

    def test_once_cli(self):
        import schema
        cfg_path = os.path.join(self.layout["root"], "config.json")
        helpers.write_config(self.layout["root"], self.layout)
        code = backupctl.main([
            "--root", self.layout["backupctl"],
            "--config", cfg_path,
            "--once", "--skip-tree", "--no-notify",
        ])
        self.assertEqual(code, 0)
        for name in ("overview.json", "packages.json", "runs.jsonl", "storage.json",
                     "health.json", "schedule.json", "batches.json",
                     "batches_versions.json", "log_tail.json"):
            self.assertTrue(os.path.exists(
                os.path.join(self.layout["backupctl"], "status", name)), name)
        status = os.path.join(self.layout["backupctl"], "status")
        schema.overview(read_json(os.path.join(status, "overview.json")))
        schema.packages(read_json(os.path.join(status, "packages.json")))
        schema.storage(read_json(os.path.join(status, "storage.json")))
        schema.health(read_json(os.path.join(status, "health.json")))
        schema.schedule(read_json(os.path.join(status, "schedule.json")))
        schema.batches_versions(read_json(os.path.join(status, "batches_versions.json")))
        schema.log_tail(read_json(os.path.join(status, "log_tail.json")))
        with open(os.path.join(status, "runs.jsonl"), "r", encoding="utf-8") as fh:
            runs = [json.loads(line) for line in fh if line.strip()]
        schema.runs(runs)

    def test_bad_config_exit_code(self):
        cfg_path = os.path.join(self.tmp, "bad.json")
        with open(cfg_path, "w", encoding="utf-8") as fh:
            fh.write('{"phase": 9}')
        code = backupctl.main(["--root", self.layout["backupctl"], "--config", cfg_path,
                               "--once", "--skip-tree", "--no-notify"])
        self.assertEqual(code, 2)


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _segment(self, now, points):
        import bc_logs
        from datetime import timedelta
        segment = bc_logs.Segment("upload", now - timedelta(hours=3))
        segment.packages = ["full-photo-02"]
        segment.current_package = "full-photo-02"
        for minutes_ago, bps in points:
            segment.progress.append(bc_logs.Progress(
                ts=now - timedelta(minutes=minutes_ago), done=10, total=100,
                percent=10, bps=bps, files_done=1, files_total=10,
                package="full-photo-02"))
        return segment

    def test_stuck_no_progress(self):
        import bc_overview
        now = helpers.FIXED_NOW
        agent, _runner, _paths = helpers.make_agent(self.layout, now=now)
        segment = self._segment(now, [(20, 5_000_000)])
        m = {"cfg": agent.cfg, "docker": {"services": {"uploader": True}},
             "open_upload": segment, "open_pack": None, "now": now}
        running = bc_overview.compute_running(m)
        self.assertEqual(running["kind"], "upload")
        self.assertTrue(running["stuck"])
        self.assertEqual(running["package"], "full-photo-02")

    def test_stuck_slow(self):
        import bc_overview
        now = helpers.FIXED_NOW
        agent, _runner, _paths = helpers.make_agent(self.layout, now=now)
        points = [(minutes, 1000) for minutes in range(20, -1, -1)]
        segment = self._segment(now, points)
        m = {"cfg": agent.cfg, "docker": {"services": {"uploader": True}},
             "open_upload": segment, "open_pack": None, "now": now}
        self.assertTrue(bc_overview.compute_running(m)["stuck"])

    def test_not_stuck_when_fast(self):
        import bc_overview
        now = helpers.FIXED_NOW
        agent, _runner, _paths = helpers.make_agent(self.layout, now=now)
        points = [(minutes, 5_000_000) for minutes in range(20, -1, -1)]
        segment = self._segment(now, points)
        m = {"cfg": agent.cfg, "docker": {"services": {"uploader": True}},
             "open_upload": segment, "open_pack": None, "now": now}
        running = bc_overview.compute_running(m)
        self.assertFalse(running["stuck"])
        self.assertEqual(running["percent"], 10)

    def test_cookie_check_success(self):
        agent, runner, paths = helpers.make_agent(self.layout)
        results = []
        self.assertTrue(agent.start_cookie_check(lambda ok, msg: results.append((ok, msg))))
        agent.cookie_thread.join(10)
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0][0], results[0][1])
        state = read_json(os.path.join(paths.state_dir, "cookie_check.json"))
        self.assertTrue(state["ok"])
        self.assertIn("remote root reachable", state["detail"])
        compose = runner.compose_calls[0]
        self.assertIn("--dry-run", compose["args"])
        self.assertEqual(os.path.abspath(compose["cwd"]),
                         os.path.abspath(self.layout["nasbackup"]))

    def test_cookie_check_failure(self):
        runner = helpers.FakeRunner()
        runner.cookie_ok = False
        agent, _runner, paths = helpers.make_agent(self.layout, fake_runner=runner)
        results = []
        agent.start_cookie_check(lambda ok, msg: results.append((ok, msg)))
        agent.cookie_thread.join(10)
        self.assertFalse(results[0][0])
        state = read_json(os.path.join(paths.state_dir, "cookie_check.json"))
        self.assertFalse(state["ok"])
        self.assertTrue(state["detail"])

    def test_scheduled_cookie_check_defers_when_busy(self):
        from datetime import datetime
        from bc_util import TZ
        now = datetime(2026, 11, 23, 18, 30, 0, tzinfo=TZ)
        agent, runner, paths = helpers.make_agent(self.layout, now=now)
        runner.docker_ps = (
            "nasbackup-uploader-run-1|Up 20 minutes|"
            "com.docker.compose.project=nasbackup,"
            "com.docker.compose.service=uploader,"
            "com.docker.compose.oneoff=True\n")
        agent.timed_actions(now)
        self.assertIsNone(agent.cookie_thread)
        timers = read_json(paths.timers) or {}
        self.assertNotEqual(timers.get("cookie_check"), "20261123")
        # 10 分钟后再试：这次没任务在跑
        runner.docker_ps = helpers.DOCKER_PS_OUTPUT
        agent._next["cookie_retry"] = 0
        agent.timed_actions(now)
        self.assertIsNotNone(agent.cookie_thread)
        agent.cookie_thread.join(10)
        timers = read_json(paths.timers) or {}
        self.assertEqual(timers.get("cookie_check"), "20261123")

    def test_scheduled_tree_scan_catch_up(self):
        from datetime import datetime
        from bc_util import TZ
        now = datetime(2026, 11, 23, 19, 45, 0, tzinfo=TZ)
        agent, _runner, paths = helpers.make_agent(self.layout, now=now)
        agent._bootstrap()
        agent.timed_actions(now)
        self.assertIsNotNone(agent.tree_thread)
        agent.tree_thread.join(30)
        if agent.cookie_thread is not None:
            agent.cookie_thread.join(30)
        self.assertTrue(os.path.exists(os.path.join(paths.status_dir, "tree.json")))
        timers = read_json(paths.timers) or {}
        self.assertEqual(timers.get("tree_scan"), "20261123")
        overview = read_json(os.path.join(paths.status_dir, "overview.json"))
        self.assertIsNotNone(overview)

    def test_bootstrap_scans_when_tree_missing(self):
        from datetime import datetime
        from bc_util import TZ
        now = datetime(2026, 11, 23, 10, 0, 0, tzinfo=TZ)
        agent, _runner, paths = helpers.make_agent(self.layout, now=now)
        agent._bootstrap()
        self.assertIsNotNone(agent.tree_thread, "启动时没有 tree.json 应该补扫")
        agent.tree_thread.join(30)
        tree = read_json(os.path.join(paths.status_dir, "tree.json"))
        self.assertIn("shares", tree)
        overview = read_json(os.path.join(paths.status_dir, "overview.json"))
        items = {item["key"]: item for item in overview["health"]["items"]}
        self.assertNotEqual(items["coverage"]["level"], "grey")

    def test_tree_timeout_records_alert(self):
        import bc_tree
        agent, _runner, paths = helpers.make_agent(self.layout)

        def boom():
            raise bc_tree.TreeScanTimeout("扫描超过 1800 秒，已中止")

        agent._perform_tree_scan = boom
        agent.start_tree_scan()
        agent.tree_thread.join(10)
        self.assertTrue(os.path.exists(os.path.join(paths.state_dir, "tree_timeout.json")))
        overview = read_json(os.path.join(paths.status_dir, "overview.json"))
        ids = {alert["id"] for alert in overview["alerts"]}
        self.assertIn("agent_tree_scan_timeout", ids)

    def test_running_upload_and_stuck_overview(self):
        import schema
        from datetime import datetime
        from bc_util import TZ
        now = datetime(2026, 11, 23, 14, 0, 0, tzinfo=TZ)
        agent, runner, paths = helpers.make_agent(self.layout, now=now)
        log = os.path.join(self.layout["logs"], "uploader-202611.log")
        with open(log, "a", encoding="utf-8") as fh:
            fh.write("\n=== 2026-11-23 13:40:00 upload ===\n")
            fh.write("uploading full-photo-05 to quark:NAS备份/full-photo-05\n")
        runner.docker_ps = (
            "nasbackup-uploader-run-1|Up 20 minutes|"
            "com.docker.compose.project=nasbackup,"
            "com.docker.compose.service=uploader,"
            "com.docker.compose.oneoff=True\n"
            "nasbackup-openlist-1|Up 3 days|"
            "com.docker.compose.project=nasbackup,"
            "com.docker.compose.service=openlist\n"
            "downlink-traffic|Up 5 hours|"
            "com.docker.compose.project=downlink,"
            "com.docker.compose.service=downlink\n")
        agent.refresh_docker()
        agent.refresh_runs()
        agent.refresh_packages()
        agent.refresh_storage()
        agent.refresh_health(force_smart=True)
        agent.refresh_copies()
        agent.refresh_log_tail()
        agent.refresh_overview(notify=True)
        overview = read_json(os.path.join(paths.status_dir, "overview.json"))
        schema.overview(overview)
        running = overview["running"]
        self.assertEqual(running["kind"], "upload")
        self.assertEqual(running["package"], "full-photo-05")
        self.assertTrue(running["stuck"])
        alerts = {alert["id"]: alert for alert in overview["alerts"]}
        self.assertIn("upload_stuck:full-photo-05", alerts)
        items = {item["key"]: item for item in overview["health"]["items"]}
        self.assertEqual(items["upload"]["level"], "red")
        packages = read_json(os.path.join(paths.status_dir, "packages.json"))["packages"]
        by_name = {item["name"]: item for item in packages}
        self.assertEqual(by_name["full-photo-05"]["state"], "uploading")


if __name__ == "__main__":
    unittest.main()
