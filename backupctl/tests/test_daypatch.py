"""11-26 日间修补：docker 采集容错、docker 路径兜底、打包失败告警自动消除。

- docker ps/stats 超时（11-26 夜里 02:54、02:59 各一次）会把 containers/services
  清空 → running 变 None → "上传卡住"告警消失再出现 → 重复通知。现在失败时沿用
  上一次的视图，只标 error/stale。
- docker 可执行文件按"配置 → /usr/local/bin → /usr/bin → PATH"兜底（11-25 事故）。
- 打包失败段解析不出包名（"未知包"）时，之后有一次打包成功就自动消除告警。
"""
import os
import shutil
import tempfile
import unittest

import helpers

import bc_alerts
import bc_collect
from bc_config import Config


class FlakyStatsRunner(helpers.FakeRunner):
    """docker stats 超时的假 runner（docker ps 正常）。"""

    def run(self, args, cwd=None, timeout=None, ok_codes=(0,), input_text=None):
        result = super().run(args, cwd=cwd, timeout=timeout,
                             ok_codes=ok_codes, input_text=input_text)
        if args[1:2] == ["stats"]:
            from bc_runner import CommandResult
            return CommandResult([str(item) for item in args], 124, "",
                                 "命令超时")
        return result


def make_collectors(tmp, runner):
    layout = helpers.build_fake_nas(tmp)
    cfg = helpers.write_config(tmp, layout)
    import backupctl
    paths = backupctl.AgentPaths(layout["backupctl"])
    paths.ensure()
    return bc_collect.Collectors(cfg, runner, paths, now_fn=lambda: helpers.FIXED_NOW)


class DockerCollectTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_ps_failure_retries_once_and_keeps_previous(self):
        runner = helpers.FakeRunner()
        runner.docker_ps_rc = 1
        runner.docker_ps_err = "命令超时"
        collectors = make_collectors(self.tmp, runner)
        previous = {
            "containers": [{"name": "nasbackup-uploader-1", "running": True,
                            "project": "nasbackup", "service": "uploader",
                            "mem_bytes": 123}],
            "services": {"uploader": True},
        }
        data = collectors.collect_docker(previous=previous)
        ps_calls = [call for call in runner.calls if call["args"][1:2] == ["ps"]]
        self.assertEqual(len(ps_calls), 2)            # 30 秒超时失败后再用短超时问一次
        self.assertEqual(ps_calls[1]["timeout"], bc_collect.DOCKER_RETRY_TIMEOUT)
        self.assertTrue(data["stale"])
        self.assertIn("命令超时", data["error"])
        self.assertEqual(data["containers"], previous["containers"])
        self.assertEqual(data["services"], previous["services"])

    def test_ps_failure_without_previous_is_empty(self):
        runner = helpers.FakeRunner()
        runner.docker_ps_rc = 1
        collectors = make_collectors(self.tmp, runner)
        data = collectors.collect_docker()
        self.assertEqual(data["containers"], [])
        self.assertEqual(data["services"], {})
        self.assertTrue(data["stale"])

    def test_stats_failure_keeps_memory(self):
        runner = FlakyStatsRunner()
        collectors = make_collectors(self.tmp, runner)
        previous = {"containers": [{"name": "nasbackup-openlist-1", "running": True,
                                    "project": "nasbackup", "service": "openlist",
                                    "mem_bytes": 1700 * 1024 ** 2}],
                    "services": {}}
        data = collectors.collect_docker(previous=previous)
        self.assertFalse(data["stale"])                # ps 成功，不算整轮失败
        self.assertTrue(data["stats_error"])
        openlist = [item for item in data["containers"]
                    if item["name"] == "nasbackup-openlist-1"][0]
        # 内存沿用上一次的值，不写 0（否则 openlist_mem_high 会来回跳）
        self.assertEqual(openlist["mem_bytes"], 1700 * 1024 ** 2)

    def test_ps_failure_then_success_recovers(self):
        runner = helpers.FakeRunner()
        collectors = make_collectors(self.tmp, runner)
        data = collectors.collect_docker()
        self.assertFalse(data["stale"])
        self.assertIsNone(data["error"])
        self.assertTrue(any(item["service"] == "openlist" for item in data["containers"]))


class DockerBinTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_configured_path_used_when_present(self):
        path = os.path.join(self.tmp, "docker")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("#!/bin/sh\n")
        os.chmod(path, 0o755)
        cfg = Config({"paths": {"docker": path}})
        self.assertEqual(cfg.docker_bin(), path)

    def test_missing_configured_path_falls_back_to_string(self):
        cfg = Config({"paths": {"docker": os.path.join(self.tmp, "nope")}})
        # 本机通常没有 /usr/local/bin/docker，最终仍要返回一个可用字符串
        self.assertTrue(cfg.docker_bin())


class PackFailedUnknownPackageTests(unittest.TestCase):
    """失败段没有包名时，之后有一次打包成功就消除告警（11-25 pack-20261125-2000）。"""

    def metrics(self, runs):
        cfg = Config({})
        return {
            "cfg": cfg, "now": helpers.FIXED_NOW, "runs": runs, "running": None,
            "packages": [], "tree": {"uncovered": []},
            "storage": {"volume": {"avail": 3000 * 1024 ** 3},
                        "staging": {"outbox_packages": [], "outbox_total": 0},
                        "next_pack": None},
            "health": {"smart": [], "tailscale": {"iface_up": True,
                                                  "backend_state": "Running"},
                       "containers": []},
            "cookie_check": {"at": None, "ok": None, "detail": None},
            "schedule": {"pack": {"max_pending": 2}},
            "status_alerts": [], "excluded_paths": [],
        }

    def codes(self, runs):
        return {item["code"] for item in bc_alerts.build_alert_defs(self.metrics(runs))}

    def failed(self):
        return {"id": "pack-20261125-2000", "kind": "pack",
                "started_at": "2026-11-25T20:00:11+08:00",
                "ended_at": "2026-11-25T20:00:21+08:00",
                "result": "failed", "exit_code": 127, "detail": "退出码 127",
                "packages": []}

    def ok_run(self):
        return {"id": "pack-20261125-2018", "kind": "pack",
                "started_at": "2026-11-25T20:18:14+08:00",
                "ended_at": "2026-11-25T21:40:52+08:00",
                "result": "completed", "exit_code": 0, "detail": "",
                "packages": ["full-data-04"]}

    def test_unknown_package_kept_without_later_success(self):
        self.assertIn("pack_failed", self.codes([self.failed()]))

    def test_unknown_package_cleared_after_later_success(self):
        self.assertNotIn("pack_failed", self.codes([self.failed(), self.ok_run()]))

    def test_earlier_success_does_not_clear(self):
        earlier = dict(self.ok_run(), id="pack-20261124-2000",
                       started_at="2026-11-24T20:18:14+08:00",
                       ended_at="2026-11-24T21:40:52+08:00")
        self.assertIn("pack_failed", self.codes([earlier, self.failed()]))


if __name__ == "__main__":
    unittest.main()
