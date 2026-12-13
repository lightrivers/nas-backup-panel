"""三期调度：按计划启动打包/上传、暂停、卡住重试、窗口内重启补启动、手动动作。

所有启动都走 helpers.FakeLauncher（假进程），测试里不起任何真实任务。
"""
import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace

import helpers
import schema

import bc_jobs
import bc_schedule
from bc_util import TZ, iso, read_json

NOW_0100 = datetime(2026, 11, 24, 1, 0, 30, tzinfo=TZ)      # 周二，上传窗口内
NOW_0330 = datetime(2026, 11, 24, 3, 30, 0, tzinfo=TZ)
NOW_2000 = datetime(2026, 11, 24, 20, 0, 30, tzinfo=TZ)     # 周二，打包时间
NOW_1200 = datetime(2026, 11, 24, 12, 0, 0, tzinfo=TZ)

UPLOADER_PS = helpers.DOCKER_PS_OUTPUT + (
    "nasbackup-uploader-run-abc123|Up 10 minutes|"
    "com.docker.compose.project=nasbackup,"
    "com.docker.compose.service=uploader,"
    "com.docker.compose.oneoff=True\n")
PACKER_PS = helpers.DOCKER_PS_OUTPUT + (
    "nasbackup-packer-run-def456|Up 3 minutes|"
    "com.docker.compose.project=nasbackup,"
    "com.docker.compose.service=packer,"
    "com.docker.compose.oneoff=True\n")


class M3JobsBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)
        self.counter = 0

    def tearDown(self):
        agent = getattr(self, "agent", None)
        if agent is not None:
            agent.stop_event.set()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make(self, now, phase=3, enabled=True, boot_at=None, outbox=None,
             schedule=None, runner=None, launcher=None, config_overrides=None,
             logger=None):
        if outbox:
            for name in (outbox if isinstance(outbox, (list, tuple)) else [outbox]):
                helpers.add_outbox_package(self.layout, name)
        if schedule is not None:
            os.makedirs(self.layout["backupctl"], exist_ok=True)
            with open(os.path.join(self.layout["backupctl"], "schedule.json"),
                      "w", encoding="utf-8") as fh:
                json.dump(schedule, fh, ensure_ascii=False)
        self.agent, self.runner, self.paths = helpers.make_agent(
            self.layout, now=now, phase=phase, scheduling_enabled=enabled,
            boot_at=boot_at, launcher=launcher, fake_runner=runner,
            config_overrides=config_overrides, logger=logger)
        errors = self.agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(errors, [])
        self.launcher = self.agent.fake_launcher
        return self.agent, self.runner, self.paths

    def jobs_state(self):
        return read_json(os.path.join(self.paths.state_dir, "jobs.json"), {}) or {}

    def audit(self):
        path = self.paths.audit_log
        if not os.path.exists(path):
            return []
        with open(path, "r", encoding="utf-8") as fh:
            return [json.loads(line) for line in fh if line.strip()]

    def send(self, action, params=None):
        self.counter += 1
        request_id = "20261124-1500%02d-%08x" % (self.counter % 60, self.counter)
        helpers.write_request(self.paths.requests_dir, request_id, action,
                              params if params is not None else {})
        self.agent.request_processor.scan_once()
        path = os.path.join(self.paths.done_dir, request_id + ".result.json")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def mark_started(self, agent=None, kind=None, token=None, at=None, pid=None):
        """模拟 wrapper 通过预检、原子写了启动标记（token 默认取这次 pending_confirm 的）。"""
        agent = agent or self.agent
        if kind is None:
            kind = self.launcher.starts[-1]["args"][2]
        if token is None:
            token = (agent.jobs.pending_confirm() or {}).get("token")
        if pid is None and self.launcher.starts:
            pid = self.launcher.starts[-1]["pid"]
        path = os.path.join(agent.paths.state_dir, kind + ".started")
        text = "token=%s\npid=%s\nat=%s\n" % (
            token or "", "" if pid is None else pid, iso(at or agent.now_fn()))
        targets = [path]
        # 第五轮：wrapper 另写一份按令牌命名的标记，调度器确认只认它
        if token and bc_jobs.TOKEN_RE.match(str(token)):
            targets.append(os.path.join(agent.paths.state_dir,
                                        "%s.started.%s" % (kind, token)))
        for target in targets:
            with open(target, "w", encoding="utf-8") as fh:
                fh.write(text)
        return path

    def confirm(self, agent, kind=None, now=None):
        """模拟"启动确认"：wrapper 通过预检并写了带本次令牌的启动标记。

        第四轮修复后 Popen 成功只算"已发起"；只有 `state/<kind>.started` 里的 token 与
        `pending_confirm` 的 token 一致才提交 attempt/来源，所以这里写标记（不是拿锁）。
        """
        self.agent = agent
        start = self.launcher.starts[-1]
        kind = kind or start["args"][2]
        now = now or agent.now_fn()
        self.mark_started(agent=agent, kind=kind, at=now)
        self.assertEqual(agent.maybe_start_jobs(now), [])
        return start


class GateTests(M3JobsBase):
    def test_phase2_never_starts(self):
        agent, _runner, _paths = self.make(NOW_2000, phase=2)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        # phase<3 连默认计划都不写
        self.assertFalse(os.path.exists(os.path.join(self.paths.root, "schedule.json")))

    def test_phase2_status_and_behavior_unchanged(self):
        """phase=2 部署时：不建 jobs.json，状态文件仍是二期格式/内容，不启动任务。"""
        agent, _runner, _paths = self.make(
            NOW_1200, phase=2, outbox=["full-data-01", "full-data-02"])
        self.assertFalse(os.path.exists(os.path.join(self.paths.state_dir, "jobs.json")))
        self.assertFalse(os.path.exists(os.path.join(self.paths.root, "schedule.json")))
        schedule = read_json(os.path.join(self.paths.status_dir, "schedule.json"))
        self.assertEqual(schedule["source"], "dsm_task")
        self.assertEqual(schedule["upload"]["start"], "01:00")
        schema.schedule(schedule)
        # 二期"今晚计划"不看 outbox 满没满（M3 的 outbox 判断只对 phase≥3 生效）
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        self.assertEqual(overview["tonight"]["pack"]["package"], "full-data-03")
        self.assertIsNone(overview["tonight"]["pack"]["reason"])
        schema.overview(overview)
        for _ in range(3):
            agent.tick()
        self.assertEqual(self.launcher.starts, [])
        self.assertFalse(os.path.exists(os.path.join(self.paths.state_dir, "jobs.json")))

    def test_scheduling_disabled_never_starts(self):
        agent, _runner, _paths = self.make(NOW_2000, phase=3, enabled=False)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(self.launcher.starts, [])
        # 手动动作也被拒
        agent.cfg.raw["phase"] = 3
        receipt = self.send("run_upload_now", {})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("调度未启用", receipt["message"])

    def test_invalid_schedule_file_blocks_scheduled_starts(self):
        agent, _runner, _paths = self.make(NOW_2000)
        with open(os.path.join(self.paths.root, "schedule.json"), "w",
                  encoding="utf-8") as fh:
            fh.write('{"upload": {"max_hours": 99}}')
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])

    def test_once_never_starts_jobs(self):
        now = NOW_2000
        agent, _runner, _paths = self.make(now)
        # make() 里已经 run_once；再来一次也不该启动
        self.assertEqual(agent.run_once(skip_tree=True, notify=False), [])
        self.assertEqual(self.launcher.starts, [])


class PackScheduleTests(M3JobsBase):
    def test_pack_starts_at_schedule(self):
        agent, _runner, _paths = self.make(NOW_2000)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), ["pack"])
        self.assertEqual(len(self.launcher.starts), 1)
        start = self.launcher.starts[0]
        self.assertEqual(start["args"],
                         ["sh", os.path.join(self.paths.root, "agent", "job_wrapper.sh"),
                          "pack", "--allow-pending", "full", "full-data-02"])
        self.assertEqual(start["cwd"], self.layout["nasbackup"])
        # Popen 成功只算"已发起"：确认启动前不提交 attempt/来源
        state = self.jobs_state()
        self.assertEqual(state["pending_confirm"]["kind"], "pack")
        self.assertIsNone(state["attempts"].get("pack"))
        self.assertEqual(state["launches"], [])
        # 锁被包装进程拿走 = 确认启动，这时才提交
        self.confirm(agent, now=NOW_2000)
        state = self.jobs_state()
        self.assertFalse(state["pending_confirm"])
        self.assertEqual(state["attempts"]["pack"]["date"], "2026-11-24")
        self.assertEqual(state["active"]["pack"]["pid"], start["pid"])
        self.assertEqual(state["launches"][-1]["source"], "agent")
        self.assertEqual(self.audit()[-1]["action"], "run_pack")
        # 同一天再 tick 多少次都不重复
        for _ in range(3):
            self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_pack_not_before_time(self):
        now = datetime(2026, 11, 24, 19, 59, 30, tzinfo=TZ)
        agent, _runner, _paths = self.make(now)
        self.assertEqual(agent.maybe_start_jobs(now), [])
        self.assertEqual(self.launcher.starts, [])

    def test_pack_skips_upload_window(self):
        # 上传窗口 23:00–11:00 不覆盖 20:00，但把打包挪进窗口会被 set_schedule 拒；
        # 这里验证合法的默认计划在 20:00 正常打（反向证明窗口判断没误伤）。
        agent, _runner, _paths = self.make(NOW_2000)
        self.assertIsNone(bc_schedule.window_for(NOW_2000, {"enabled": True,
                                                           "start": "01:00",
                                                           "max_hours": 7,
                                                           "days": [1, 2, 3, 4, 5, 6, 7]}))
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), ["pack"])

    def test_pack_skipped_when_outbox_full(self):
        agent, _runner, _paths = self.make(NOW_2000, outbox=["full-data-01",
                                                             "full-data-02"])
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        attempt = self.jobs_state()["attempts"]["pack"]
        self.assertIn("outbox", attempt["reason"])
        # 网页上的“今晚计划”也给出同样的原因
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        agent.refresh_overview(notify=False)
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        self.assertIn("outbox", overview["tonight"]["pack"]["reason"])

    def test_pack_respects_days(self):
        schedule = bc_schedule.default_schedule()
        schedule["pack"]["days"] = [3]  # 周三
        agent, _runner, _paths = self.make(NOW_2000, schedule=schedule)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertEqual(self.jobs_state()["attempts"].get("pack"), None)

    def test_pack_not_repeated_when_dsm_task_packed_today(self):
        agent, _runner, _paths = self.make(NOW_2000)
        agent.m["open_pack"] = SimpleNamespace(kind="pack", started=NOW_2000)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("今天已有打包任务",
                      self.jobs_state()["attempts"]["pack"]["reason"])

    def test_pack_not_started_when_packer_running(self):
        runner = helpers.FakeRunner(docker_ps=PACKER_PS)
        agent, _runner, _paths = self.make(NOW_2000, runner=runner)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        # 没打，也没记“已尝试”，等打包结束同一天还能打
        self.assertIsNone(self.jobs_state()["attempts"].get("pack"))

    def test_pack_launcher_failure_marks_attempt(self):
        agent, _runner, _paths = self.make(NOW_2000)
        self.launcher.fail = True
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        attempt = self.jobs_state()["attempts"]["pack"]
        self.assertIn("启动失败", attempt["reason"])

    def test_pack_starts_when_slightly_late(self):
        now = datetime(2026, 11, 24, 21, 0, 0, tzinfo=TZ)   # 晚 1 小时，仍然补
        agent, _runner, _paths = self.make(now)
        self.assertEqual(agent.maybe_start_jobs(now), ["pack"])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_pack_skipped_when_too_late(self):
        now = datetime(2026, 11, 24, 22, 30, 0, tzinfo=TZ)  # 晚 2.5 小时
        agent, _runner, _paths = self.make(now)
        self.assertEqual(agent.maybe_start_jobs(now), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("超过 2 小时", self.jobs_state()["attempts"]["pack"]["reason"])

    def test_pack_survives_restart_same_day(self):
        agent, _runner, _paths = self.make(NOW_2000)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), ["pack"])
        # 模拟调度器重启：新的 Agent 读同一个 state/jobs.json
        agent2, _runner2, _paths2 = helpers.make_agent(
            self.layout, now=NOW_2000, phase=3, scheduling_enabled=True,
            notify=False)
        agent2.run_once(skip_tree=True, notify=False)
        self.assertEqual(agent2.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(agent2.fake_launcher.starts, [])
        agent2.stop_event.set()


class UploadScheduleTests(M3JobsBase):
    def test_upload_starts_with_outbox(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.assertEqual(len(self.launcher.starts), 1)
        self.assertEqual(self.launcher.starts[0]["args"],
                         ["sh", os.path.join(self.paths.root, "agent", "job_wrapper.sh"),
                          "upload", "--bwlimit", "",
                          "--max-hours", "7", "--max-packages", "2",
                          "--backlog-gib", "300", "--pending-days", "30"])
        self.assertEqual(self.launcher.starts[0]["cwd"], self.layout["nasbackup"])
        self.assertIsNone(self.jobs_state()["attempts"].get("upload"))
        self.confirm(agent, now=NOW_0100)
        state = self.jobs_state()
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertEqual(self.audit()[-1]["action"], "run_upload")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_upload_uses_remaining_window(self):
        now = datetime(2026, 11, 24, 5, 0, 0, tzinfo=TZ)  # 窗口 01:00–08:00 剩 3 小时
        agent, _runner, _paths = self.make(now, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(now), ["upload"])
        args = self.launcher.starts[0]["args"]
        self.assertEqual(args[args.index("--max-hours") + 1], "3")

    def test_upload_without_outbox_marks_reason(self):
        agent, _runner, _paths = self.make(NOW_0100)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("outbox", self.jobs_state()["attempts"]["upload"]["reason"])

    def test_upload_respects_days(self):
        schedule = bc_schedule.default_schedule()
        schedule["upload"]["days"] = [(NOW_0100.weekday() + 2) % 7 + 1]  # 换一天
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02",
                                           schedule=schedule)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(self.launcher.starts, [])

    def test_upload_not_restarted_when_run_in_window(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        agent.m["runs"].append({"id": "upload-x", "kind": "upload",
                                "started_at": iso(NOW_0100 - timedelta(seconds=20))})
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("本窗口已有上传任务",
                      self.jobs_state()["attempts"]["upload"]["reason"])

    def test_upload_not_started_when_uploader_running(self):
        runner = helpers.FakeRunner(docker_ps=UPLOADER_PS)
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02",
                                           runner=runner)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(self.launcher.starts, [])

    def test_pause_blocks_until_resume(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        receipt = agent.jobs_ops.pause({"until": iso(NOW_0100 + timedelta(hours=1))})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(self.launcher.starts, [])
        receipt = agent.jobs_ops.resume({})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_pause_forever_blocks(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        agent.jobs_ops.pause({"until": None})
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(self.launcher.starts, [])


class CatchupTests(M3JobsBase):
    def test_catchup_after_reboot_in_window(self):
        boot = datetime(2026, 11, 24, 3, 20, 0, tzinfo=TZ)
        agent, _runner, _paths = self.make(NOW_0330, outbox="full-data-02",
                                           boot_at=boot)
        self.assertEqual(agent.maybe_start_jobs(NOW_0330), ["upload:catchup"])
        self.assertEqual(len(self.launcher.starts), 1)
        args = self.launcher.starts[0]["args"]
        self.assertEqual(args[:4],
                         ["sh", os.path.join(self.paths.root, "agent", "job_wrapper.sh"),
                          "upload", "--bwlimit"])
        # 剩余 4.5 小时 → --max-hours 4.5
        self.assertEqual(args[args.index("--max-hours") + 1], "4.5")
        # 补启动同样等确认启动才提交 attempt/catchup
        self.assertEqual(self.jobs_state()["pending_confirm"]["kind"], "upload")
        self.confirm(agent, now=NOW_0330)
        state = self.jobs_state()
        self.assertEqual(state["catchup"]["date"], "2026-11-24")
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertEqual(self.audit()[-1]["action"], "run_upload")
        # 只补启动一次
        self.assertEqual(agent.maybe_start_jobs(NOW_0330), [])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_catchup_needs_30_minutes_left(self):
        now = datetime(2026, 11, 24, 7, 45, 0, tzinfo=TZ)   # 窗口 08:00 结束
        boot = datetime(2026, 11, 24, 7, 40, 0, tzinfo=TZ)
        agent, _runner, _paths = self.make(now, outbox="full-data-02", boot_at=boot)
        self.assertEqual(agent.maybe_start_jobs(now), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("30 分钟", self.jobs_state()["catchup"]["reason"])

    def test_boot_outside_window_is_normal_start(self):
        boot = datetime(2026, 11, 24, 0, 30, 0, tzinfo=TZ)  # 窗口开始之前
        agent, _runner, _paths = self.make(NOW_0330, outbox="full-data-02",
                                           boot_at=boot)
        self.assertEqual(agent.maybe_start_jobs(NOW_0330), ["upload"])
        self.assertIsNone(self.jobs_state()["catchup"].get("date"))

    def test_catchup_without_outbox_marks_done(self):
        boot = datetime(2026, 11, 24, 3, 20, 0, tzinfo=TZ)
        agent, _runner, _paths = self.make(NOW_0330, boot_at=boot)
        self.assertEqual(agent.maybe_start_jobs(NOW_0330), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("没有待传包", self.jobs_state()["catchup"]["reason"])


class SlowStopRunner(helpers.FakeRunner):
    """docker stop 会阻塞一会儿的假 runner：返回时把测试时钟往前推。"""

    def __init__(self, clock, delay=None, **kwargs):
        super().__init__(**kwargs)
        self.clock = clock
        self.delay = delay or timedelta(minutes=3)

    def run(self, args, **kwargs):
        result = super().run(args, **kwargs)
        if args[1:2] == ["stop"]:
            self.clock["now"] = self.clock["now"] + self.delay
        return result


class StuckTests(M3JobsBase):
    def stuck_agent(self, now, **kwargs):
        runner = kwargs.pop("runner", None) or helpers.FakeRunner(docker_ps=UPLOADER_PS)
        agent, _runner, _paths = self.make(now, outbox="full-data-02",
                                           runner=runner, **kwargs)
        agent.m["running"] = {"kind": "upload", "stuck": True,
                             "started_at": iso(datetime(2026, 11, 24, 1, 0, 1,
                                                        tzinfo=TZ))}
        return agent

    def stops(self):
        return [call for call in self.runner.calls
                if call["args"][1:2] == ["stop"]]

    def wrapper_prefix(self):
        return ["sh", os.path.join(self.paths.root, "agent", "job_wrapper.sh"),
                "upload", "--bwlimit"]

    def container_gone(self, agent):
        """模拟 docker stop 之后容器从 docker ps 消失（并清掉 8 秒探测缓存）。"""
        self.runner.docker_ps = helpers.DOCKER_PS_OUTPUT
        agent._probe_cache.clear()

    def test_stuck_stops_by_id_then_retries_after_lock_frees(self):
        agent = self.stuck_agent(NOW_0330)
        agent.maybe_start_jobs(NOW_0330)
        stops = self.stops()
        self.assertEqual(len(stops), 1, self.runner.calls)
        self.assertEqual(stops[0]["args"][2], "cid-nasbackup-uploader-run-abc123")
        # 只停 + 登记待重试；不立刻启动（旧 wrapper/兜底可能还持锁）
        self.assertEqual(self.launcher.starts, [])
        state = self.jobs_state()
        self.assertEqual(state["pending_retry"]["kind"], "upload")
        self.assertTrue(state["pending_retry"]["deadline"])
        self.assertIsNone(state["stuck"].get("count"))     # 没真正启动就不计次
        self.assertEqual(self.audit()[-1]["action"], "stuck_stop")
        # 容器消失、锁释放 → 下一轮真正启动
        self.container_gone(agent)
        agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=2))
        self.assertEqual(len(self.launcher.starts), 1)
        self.assertEqual(self.launcher.starts[0]["args"][:4], self.wrapper_prefix())
        # 已发起但还没确认：待办先留着，等确认启动才清、才计次
        self.assertTrue(self.jobs_state()["pending_retry"])
        self.assertIsNone(self.jobs_state()["stuck"].get("count"))
        self.confirm(agent, now=NOW_0330 + timedelta(minutes=2))
        state = self.jobs_state()
        self.assertEqual(state["stuck"]["count"], 1)
        self.assertFalse(state.get("pending_retry"))
        self.assertEqual(state["overrides"][-1]["result"], "stuck_retry")
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        actions = [item["action"] for item in self.audit()]
        self.assertEqual(actions[-2:], ["stuck_stop", "run_upload"])
        # 再卡只告警：同样的状态再来一次不再 stop、不再启动
        agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=12))
        self.assertEqual(len(self.stops()), 1)
        self.assertEqual(len(self.launcher.starts), 1)

    def test_stuck_registers_override_at_stop_time(self):
        """11-26：卡住被杀的那次 run 要在停容器的当下就标 stuck_retry。

        旧逻辑等重试确认启动后才标，日志先解析出 exit 137 → 误报一次
        "上次上传被中断"（run_interrupted）。
        """
        agent = self.stuck_agent(NOW_0330)
        agent.maybe_start_jobs(NOW_0330)
        overrides = self.jobs_state()["overrides"]
        self.assertEqual(len(overrides), 1)
        self.assertEqual(overrides[0]["result"], "stuck_retry")
        self.assertEqual(overrides[0]["started_at"], "2026-11-24T01:00:01+08:00")
        # 之后日志解析出的 exit 137 会被这条覆盖改掉，不再产生 run_interrupted
        runs = [{"id": "upload-20261124-0100", "kind": "upload",
                 "started_at": "2026-11-24T01:00:01+08:00",
                 "ended_at": "2026-11-24T01:15:33+08:00",
                 "result": "interrupted", "exit_code": 137, "detail": "退出码 137"}]
        agent.jobs.annotate_runs(runs)
        self.assertEqual(runs[0]["result"], "stuck_retry")
        # 重试确认启动后不会再多一条重复的覆盖
        self.container_gone(agent)
        agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=2))
        self.confirm(agent, now=NOW_0330 + timedelta(minutes=2))
        self.assertEqual(len(self.jobs_state()["overrides"]), 1)

    def test_lock_busy_keeps_pending_retry(self):
        """评审必须改 2：锁忙时重试不能丢。"""
        agent = self.stuck_agent(NOW_0330)
        agent.maybe_start_jobs(NOW_0330)                   # 停容器 + 记 pending
        self.container_gone(agent)
        holder = bc_jobs.FileLock(agent.lock_probe.lock_path("upload"))
        self.assertTrue(holder.acquire())
        try:
            for minutes in (1, 2, 3):
                agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=minutes))
                self.assertEqual(self.launcher.starts, [])
                self.assertTrue(self.jobs_state()["pending_retry"])
                self.assertIsNone(self.jobs_state()["stuck"].get("count"))
        finally:
            holder.release()
        agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=4))
        self.assertEqual(len(self.launcher.starts), 1)
        self.confirm(agent, now=NOW_0330 + timedelta(minutes=4))
        self.assertEqual(self.jobs_state()["stuck"]["count"], 1)

    def test_wait_timeout_alerts_without_counting(self):
        agent = self.stuck_agent(NOW_0330)
        agent.maybe_start_jobs(NOW_0330)
        self.container_gone(agent)
        agent.jobs.state["pending_retry"]["deadline"] = iso(
            NOW_0330 - timedelta(minutes=1))
        agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=2))
        self.assertEqual(self.launcher.starts, [])
        self.assertIsNone(self.jobs_state()["stuck"].get("count"))
        self.assertFalse(self.jobs_state().get("pending_retry"))
        self.assertEqual(self.audit()[-1]["action"], "stuck_retry_skipped")
        # 放弃后不会再走正常启动（attempt 已记）
        self.assertEqual(self.jobs_state()["attempts"]["upload"]["date"], "2026-11-24")

    def test_stuck_with_retry_disabled_only_alerts(self):
        agent = self.stuck_agent(NOW_0330, config_overrides={"stuck_auto_retry": 0})
        agent.maybe_start_jobs(NOW_0330)
        self.assertEqual(self.stops(), [])
        self.assertEqual(self.launcher.starts, [])

    def test_stuck_outside_window_stops_but_no_retry(self):
        now = datetime(2026, 11, 24, 14, 0, 0, tzinfo=TZ)
        agent = self.stuck_agent(now)
        agent.maybe_start_jobs(now)          # 停容器 + 登记待重试
        self.assertEqual(len(self.stops()), 1)
        self.assertTrue(self.jobs_state()["pending_retry"])
        # 容器消失后：不在上传窗口 → 放弃自动重试（只告警）
        self.container_gone(agent)
        agent.maybe_start_jobs(now + timedelta(minutes=1))
        self.assertEqual(self.launcher.starts, [])
        self.assertFalse(self.jobs_state().get("pending_retry"))
        actions = [item["action"] for item in self.audit()]
        self.assertEqual(actions[-2:], ["stuck_stop", "stuck_retry_skipped"])

    def test_stuck_not_handled_while_paused(self):
        agent = self.stuck_agent(NOW_0330)
        agent.jobs_ops.pause({"until": None})
        agent.maybe_start_jobs(NOW_0330)
        self.assertEqual(self.stops(), [])
        self.assertEqual(self.launcher.starts, [])

    def test_stuck_detected_from_log_segment(self):
        # 不是拿 m["running"]，而是真的从日志段算卡住
        agent, _runner, _paths = self.make(NOW_0330, outbox="full-data-02",
                                           runner=helpers.FakeRunner(docker_ps=UPLOADER_PS))
        agent.m["running"] = None
        agent.m["open_upload"] = SimpleNamespace(
            started=datetime(2026, 11, 24, 1, 0, 1, tzinfo=TZ),
            progress=[SimpleNamespace(ts=datetime(2026, 11, 24, 1, 5, 0, tzinfo=TZ),
                                      bps=1000)])
        agent.maybe_start_jobs(NOW_0330)
        self.assertEqual(len(self.stops()), 1)
        self.assertTrue(self.jobs_state()["pending_retry"])

    def test_deadline_starts_after_docker_stop_returns(self):
        """评审第三轮第 3 条：截止时间从 docker stop 返回后开始算，别被阻塞吃掉 3 分钟。"""
        clock = {"now": NOW_0330}
        runner = SlowStopRunner(clock, docker_ps=UPLOADER_PS)
        agent, _runner, _paths = self.make(NOW_0330, outbox="full-data-02", runner=runner)
        for obj in (agent, agent.jobs, agent.jobs_ops):
            obj.now_fn = lambda: clock["now"]
        agent.m["running"] = {"kind": "upload", "stuck": True,
                              "started_at": iso(datetime(2026, 11, 24, 1, 0, 1,
                                                         tzinfo=TZ))}
        agent.maybe_start_jobs(NOW_0330)
        self.assertEqual(len(self.stops()), 1)
        self.assertEqual(clock["now"], NOW_0330 + timedelta(minutes=3))
        pending = self.jobs_state()["pending_retry"]
        self.assertEqual(pending["stopped_at"], iso(clock["now"]))
        self.assertEqual(pending["deadline"], iso(clock["now"] + timedelta(minutes=10)))

    def test_launch_failure_keeps_pending_retry_and_backs_off(self):
        """评审第三轮第 3、4 条：Popen 失败不清待办、不计次，退避后在截止前再试。"""
        agent = self.stuck_agent(NOW_0330)
        agent.maybe_start_jobs(NOW_0330)                   # 停容器 + 登记待重试
        self.container_gone(agent)
        self.launcher.fail = True
        self.assertEqual(agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=1)), [])
        state = self.jobs_state()
        self.assertTrue(state["pending_retry"])            # 待办不丢
        self.assertIsNone(state["stuck"].get("count"))     # 没启动就不计次
        self.assertEqual(state["backoff"]["tries"], 1)
        self.launcher.fail = False
        # 退避期内不再撞
        self.assertEqual(agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=2)), [])
        self.assertEqual(self.launcher.starts, [])
        # 退避结束、还在截止时间内 → 再试
        agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=7))
        self.assertEqual(len(self.launcher.starts), 1)
        self.assertTrue(self.jobs_state()["pending_retry"])

    def test_give_up_blocks_catchup_in_same_tick(self):
        """评审第三轮第 4 条：超时放弃后，同一 tick 也不能再走补启动。"""
        boot = datetime(2026, 11, 24, 3, 20, 0, tzinfo=TZ)
        agent = self.stuck_agent(NOW_0330, boot_at=boot)
        agent.maybe_start_jobs(NOW_0330)                   # 停容器 + 登记待重试
        self.container_gone(agent)
        agent.jobs.state["pending_retry"]["deadline"] = iso(
            NOW_0330 - timedelta(minutes=1))
        self.assertEqual(agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=2)), [])
        self.assertEqual(self.launcher.starts, [])
        state = self.jobs_state()
        self.assertEqual(state["catchup"]["date"], "2026-11-24")
        self.assertIn("不再补启动", state["catchup"]["reason"])

    def test_stop_upload_cancels_pending_retry(self):
        """评审第三轮第 5 条：停止上传要取消待重试，不能回报"已停止"还自动重启。"""
        agent = self.stuck_agent(NOW_0330)
        agent.maybe_start_jobs(NOW_0330)                   # 停容器 + 登记待重试
        self.assertTrue(self.jobs_state()["pending_retry"])
        self.container_gone(agent)                         # 容器已经不在
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("等它退出", receipt["message"])
        self.assertFalse(self.jobs_state().get("pending_retry"))
        # 本窗口也不再自动启动/补启动
        self.assertEqual(agent.maybe_start_jobs(NOW_0330 + timedelta(minutes=2)), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertEqual(self.jobs_state()["attempts"]["upload"]["date"], "2026-11-24")


class WindowIsolationTests(M3JobsBase):
    """评审第四轮必改 2：backoff / pending_retry / pending_confirm 按窗口隔离。"""

    def seed_state(self, **overrides):
        """在 Agent 构造之前把 state/jobs.json 写好（模拟上一晚留下的状态）。"""
        state_dir = os.path.join(self.layout["backupctl"], "state")
        os.makedirs(state_dir, exist_ok=True)
        base = {"schema": 1, "active": {}, "attempts": {}, "catchup": {},
                "stuck": {}, "pending_retry": {}, "pending_confirm": {},
                "backoff": {}, "overrides": [], "launches": []}
        base.update(overrides)
        with open(os.path.join(state_dir, "jobs.json"), "w", encoding="utf-8") as fh:
            json.dump(base, fh)

    def test_yesterday_backoff_tries_not_inherited(self):
        """前晚 backoff.tries=3 不影响今晚：第一次没启动只算第 1 次退避。"""
        yesterday = (NOW_0100 - timedelta(days=1)).strftime("%Y-%m-%d")
        self.seed_state(backoff={
            "kind": "upload", "key": yesterday,
            "until": iso(NOW_0100 - timedelta(hours=3)), "tries": 3,
            "reason": "让位：已有同类任务/容器正在启动或运行",
            "at": iso(NOW_0100 - timedelta(days=1))})
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.assertEqual(self.jobs_state()["pending_confirm"]["tries"], 0)
        self.launcher.exit(self.launcher.starts[0]["pid"], 201)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100 + timedelta(seconds=10)), [])
        state = self.jobs_state()
        self.assertEqual(state["backoff"]["key"], "2026-11-24")
        self.assertEqual(state["backoff"]["tries"], 1)      # 不是 4，也没有直接放弃
        # 只给旧窗口记了 attempt，今晚仍是"没试过"
        self.assertEqual(state["attempts"]["upload"]["date"], yesterday)
        self.assertNotEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        actions = [item["action"] for item in self.audit()]
        self.assertNotIn("launch_give_up", actions)
        # 当晚还能继续按同窗口次数退避重试
        self.assertEqual(agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=6)),
                         ["upload"])

    def test_yesterday_pending_retry_does_not_block_tonight(self):
        """前晚 pending_retry 超时清理只结算旧窗口：不记今晚 attempt、不作废今晚补启动。"""
        yesterday = (NOW_0100 - timedelta(days=1)).strftime("%Y-%m-%d")
        self.seed_state(pending_retry={
            "kind": "upload", "key": yesterday,
            "started_at": iso(NOW_0100 - timedelta(days=1, hours=2)),
            "container": "cid-old", "stopped_at": iso(NOW_0100 - timedelta(days=1)),
            "deadline": iso(NOW_0100 - timedelta(hours=20))})
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        state = self.jobs_state()
        self.assertFalse(state["pending_retry"])
        self.assertEqual(state["attempts"]["upload"]["date"], yesterday)   # 只结算旧窗口
        self.assertNotEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertFalse((state.get("catchup") or {}).get("date"))
        self.assertFalse(state["backoff"])
        self.assertEqual(len(self.launcher.starts), 1)
        actions = [item["action"] for item in self.audit()]
        self.assertIn("stuck_retry_skipped", actions)
        self.assertGreaterEqual(len(_runner.notifications), 1)   # 跨窗口要告警

    def test_stale_pending_confirm_settles_on_its_own_window(self):
        """旧窗口的 pending_confirm 只按旧窗口结算，不给当前窗口记 attempt/退避。"""
        yesterday = (NOW_0100 - timedelta(days=1)).strftime("%Y-%m-%d")
        self.seed_state(pending_confirm={
            "kind": "upload", "pid": 4242, "key": yesterday, "token": "a" * 16,
            "source": "agent", "retry": True, "tries": 2,
            "at": iso(NOW_0100 - timedelta(days=1)),
            "attempt": {"key": yesterday, "reason": "已启动"},
            "catchup": {"key": yesterday, "reason": "已补启动"},
            "audit": {"action": "run_upload", "message": "按计划开始上传"}})
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        state = self.jobs_state()
        # 旧窗口那趟按它自己的窗口结算：attempt 记在旧 key 上、不退避、不动今晚的补启动
        self.assertFalse(state["backoff"])
        self.assertFalse((state.get("catchup") or {}).get("date"))
        self.assertEqual(state["attempts"]["upload"]["date"], yesterday)
        # 同一轮里今晚按全新处理，照常启动
        self.assertEqual(len(self.launcher.starts), 1)
        self.assertEqual(state["pending_confirm"]["key"], "2026-11-24")
        self.assertEqual(state["pending_confirm"]["tries"], 0)
        self.assertNotEqual(state["pending_confirm"]["token"], "a" * 16)


class AnnotateTests(M3JobsBase):
    def test_launch_claims_run_source(self):
        agent, _runner, _paths = self.make(NOW_1200)
        result = agent.jobs_ops.launch_pack("full-data-02", source="agent", now=NOW_1200)
        self.assertTrue(result["ok"])
        runs = [{"id": "pack-20261124-1200", "kind": "pack",
                 "started_at": iso(NOW_1200 + timedelta(seconds=2)),
                 "source": "dsm_task"}]
        self.assertTrue(agent.jobs.annotate_runs(runs))
        self.assertEqual(runs[0]["source"], "agent")
        self.assertEqual(self.jobs_state()["launches"][-1]["claimed_by"],
                         "pack-20261124-1200")
        # 已经认领过，不重复改
        runs[0]["source"] = "dsm_task"
        self.assertFalse(agent.jobs.annotate_runs(runs))

    def test_launch_too_far_away_not_claimed(self):
        agent, _runner, _paths = self.make(NOW_1200)
        agent.jobs_ops.launch_pack("full-data-02", source="agent", now=NOW_1200)
        runs = [{"id": "pack-x", "kind": "pack",
                 "started_at": iso(NOW_1200 + timedelta(minutes=20)),
                 "source": "dsm_task"}]
        self.assertFalse(agent.jobs.annotate_runs(runs))
        self.assertEqual(runs[0]["source"], "dsm_task")

    def test_override_rewrites_result(self):
        agent, _runner, _paths = self.make(NOW_1200)
        started = iso(NOW_1200 - timedelta(hours=1))
        agent.jobs.add_override("upload", started, "stuck_retry", "卡住自动重试", NOW_1200)
        runs = [{"id": "upload-x", "kind": "upload", "started_at": started,
                 "result": "interrupted", "detail": "退出码 137"}]
        self.assertTrue(agent.jobs.annotate_runs(runs))
        self.assertEqual(runs[0]["result"], "stuck_retry")
        self.assertEqual(runs[0]["detail"], "卡住自动重试")


    def test_collect_runs_applies_override_end_to_end(self):
        agent, _runner, _paths = self.make(NOW_1200)
        started = iso(NOW_1200 - timedelta(hours=2))
        agent.jobs.add_override("upload", started, "stuck_retry",
                                "上传卡住，调度器已自动停止并重试一次", NOW_1200)
        runs_path = os.path.join(self.paths.status_dir, "runs.jsonl")
        with open(runs_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "id": "upload-20261124-1000", "kind": "upload",
                "started_at": started,
                "ended_at": iso(NOW_1200 - timedelta(hours=1)),
                "packages": ["full-data-02"], "result": "interrupted",
                "detail": "退出码 137", "source": "agent"},
                ensure_ascii=False) + "\n")
        agent.refresh_runs()
        with open(runs_path, "r", encoding="utf-8") as fh:
            runs = [json.loads(line) for line in fh if line.strip()]
        run = [item for item in runs if item["id"] == "upload-20261124-1000"][0]
        self.assertEqual(run["result"], "stuck_retry")
        self.assertIn("卡住", run["detail"])

    def test_collect_runs_marks_source_agent(self):
        agent, _runner, _paths = self.make(NOW_1200)
        result = agent.jobs_ops.launch_pack("full-data-03", source="agent",
                                           now=NOW_1200)
        self.assertTrue(result["ok"])
        runs_path = os.path.join(self.paths.status_dir, "runs.jsonl")
        with open(runs_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "id": "pack-20261124-1200", "kind": "pack",
                "started_at": iso(NOW_1200 + timedelta(seconds=3)),
                "ended_at": iso(NOW_1200 + timedelta(minutes=5)),
                "packages": ["full-data-03"], "result": "completed",
                "detail": "打包完成", "source": "dsm_task"},
                ensure_ascii=False) + "\n")
        agent.refresh_runs()
        with open(runs_path, "r", encoding="utf-8") as fh:
            runs = [json.loads(line) for line in fh if line.strip()]
        run = [item for item in runs if item["id"] == "pack-20261124-1200"][0]
        self.assertEqual(run["source"], "agent")


class ManualActionTests(M3JobsBase):
    def test_run_upload_now(self):
        agent, _runner, _paths = self.make(NOW_1200, outbox="full-data-02")
        receipt = self.send("run_upload_now", {"max_hours": 3})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(len(self.launcher.starts), 1)
        args = self.launcher.starts[0]["args"]
        self.assertEqual(args[args.index("--max-hours") + 1], "3")
        self.assertEqual(self.jobs_state()["launches"][-1]["source"], "user")
        self.assertEqual(self.audit()[-1]["action"], "run_upload_now")

    def test_run_upload_now_without_outbox_rejected(self):
        agent, _runner, _paths = self.make(NOW_1200)
        receipt = self.send("run_upload_now", {})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("没有待传包", receipt["message"])
        self.assertEqual(self.launcher.starts, [])

    def test_run_upload_now_busy_rejected(self):
        runner = helpers.FakeRunner(docker_ps=PACKER_PS)
        agent, _runner, _paths = self.make(NOW_1200, outbox="full-data-02",
                                           runner=runner)
        receipt = self.send("run_upload_now", {})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("正在运行", receipt["message"])
        self.assertEqual(self.launcher.starts, [])

    def test_run_pack_now_default_package(self):
        agent, _runner, _paths = self.make(NOW_1200)
        receipt = self.send("run_pack_now", {})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(receipt["package"], "full-data-02")
        args = self.launcher.starts[0]["args"]
        self.assertEqual(args[-1], "full-data-02")
        self.assertEqual(self.jobs_state()["launches"][-1]["source"], "user")

    def test_run_pack_now_specific_package(self):
        agent, _runner, _paths = self.make(NOW_1200)
        receipt = self.send("run_pack_now", {"package": "full-data-03"})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertEqual(self.launcher.starts[0]["args"][-1], "full-data-03")

    def test_run_pack_now_rejects_uploaded(self):
        agent, _runner, _paths = self.make(NOW_1200)
        receipt = self.send("run_pack_now", {"package": "full-photo-01"})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("已上传", receipt["message"])
        self.assertEqual(self.launcher.starts, [])

    def test_stop_upload(self):
        runner = helpers.FakeRunner(docker_ps=UPLOADER_PS)
        agent, _runner, _paths = self.make(NOW_0100, runner=runner)
        agent.m["running"] = {"kind": "upload",
                             "started_at": iso(NOW_0100 - timedelta(minutes=5))}
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("已停止上传", receipt["message"])
        stops = [call for call in self.runner.calls
                 if call["args"][1:2] == ["stop"]]
        self.assertEqual(len(stops), 1)
        # 按容器 ID 停
        self.assertEqual(stops[0]["args"][2], "cid-nasbackup-uploader-run-abc123")
        override = self.jobs_state()["overrides"][-1]
        self.assertEqual(override["result"], "stopped")
        self.assertEqual(self.audit()[-1]["action"], "stop_upload")

    def test_stop_upload_keeps_active_until_wrapper_exits(self):
        """评审建议 6：停止后不立即清 active，等包装器退出再清。"""
        agent, runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        pid = self.launcher.starts[0]["pid"]
        self.launcher.alive_pids.add(pid)
        runner.docker_ps = UPLOADER_PS           # 容器起来了
        agent._probe_cache.clear()
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIsNotNone(self.jobs_state()["active"].get("upload"))
        # wrapper 退出后由回收清掉
        self.launcher.exit(pid, 137)
        agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=1))
        self.assertIsNone(self.jobs_state()["active"].get("upload"))

    def test_stop_upload_while_starting_rejected(self):
        """锁被占、容器还没出现：明确说"正在启动"，别说没有上传。"""
        agent, _runner, _paths = self.make(NOW_0100)
        holder = bc_jobs.FileLock(
            os.path.join(self.paths.state_dir, "upload.lock"))
        self.assertTrue(holder.acquire())
        try:
            receipt = self.send("stop_upload", {})
        finally:
            holder.release()
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("正在启动", receipt["message"])

    def test_stop_upload_while_pending_confirm_rejects_and_cancels_retry(self):
        """评审第三轮第 5 条：已发起但还没拿锁 → 拒绝，并取消这趟的自动重试。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("正在启动", receipt["message"])
        self.assertIs(self.jobs_state()["pending_confirm"].get("retry"), False)
        # 这趟后来让位（200）也不再退避重试
        self.launcher.exit(self.launcher.starts[0]["pid"], 200)
        agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=1))
        state = self.jobs_state()
        self.assertFalse(state["pending_confirm"])
        self.assertFalse(state["backoff"])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_stopped_result_not_marked_on_previous_run(self):
        """评审第三轮第 5 条：停止结果按本次 active 的启动时间关联 run，不标到上一趟。"""
        runner = helpers.FakeRunner(docker_ps=UPLOADER_PS)
        agent, _runner, _paths = self.make(NOW_0100, runner=runner)
        # 上一趟的日志段还开着（3 小时前开始），本次是刚启动的
        agent.m["running"] = {"kind": "upload",
                              "started_at": iso(NOW_0100 - timedelta(hours=3))}
        agent.jobs.set_active("upload", 4300,
                              ["sh", "job_wrapper.sh", "upload"], "agent", NOW_0100)
        agent.jobs.save()
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "done", receipt)
        override = self.jobs_state()["overrides"][-1]
        self.assertEqual(override["result"], "stopped")
        self.assertIsNone(override["started_at"])
        self.assertEqual(override["not_before"], iso(NOW_0100))
        # 日志解析出两条 run：只有本次那条标 stopped
        runs = [
            {"id": "old", "kind": "upload",
             "started_at": iso(NOW_0100 - timedelta(hours=3)),
             "result": "completed", "detail": "上传完成"},
            {"id": "new", "kind": "upload",
             "started_at": iso(NOW_0100 + timedelta(seconds=20)),
             "result": "interrupted", "detail": "退出码 137"},
        ]
        self.assertTrue(agent.jobs.annotate_runs(runs))
        self.assertEqual(runs[0]["result"], "completed")
        self.assertEqual(runs[1]["result"], "stopped")
        self.assertEqual(runs[1]["detail"], "用户在网页上停止上传")

    def test_stopped_ignores_run_started_before_launch(self):
        """评审第四轮核对 5：只认开始时间 ≥ 本次启动的 run，去掉 5 分钟容差。"""
        runner = helpers.FakeRunner(docker_ps=UPLOADER_PS)
        agent, _runner, _paths = self.make(NOW_0100, runner=runner)
        # 只比启动早 2 分钟（旧实现有 5 分钟容差，会把它当成"这一趟"）
        agent.m["running"] = {"kind": "upload",
                              "started_at": iso(NOW_0100 - timedelta(minutes=2))}
        agent.jobs.set_active("upload", 4300,
                              ["sh", "job_wrapper.sh", "upload"], "agent", NOW_0100)
        agent.jobs.save()
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "done", receipt)
        override = self.jobs_state()["overrides"][-1]
        self.assertEqual(override["result"], "stopped")
        self.assertIsNone(override["started_at"])
        self.assertEqual(override["not_before"], iso(NOW_0100))
        runs = [
            {"id": "old", "kind": "upload",
             "started_at": iso(NOW_0100 - timedelta(minutes=2)),
             "result": "completed", "detail": "上传完成"},
            {"id": "new", "kind": "upload",
             "started_at": iso(NOW_0100 + timedelta(seconds=30)),
             "result": "interrupted", "detail": "退出码 137"},
        ]
        self.assertTrue(agent.jobs.annotate_runs(runs))
        self.assertEqual(runs[0]["result"], "completed")
        self.assertEqual(runs[1]["result"], "stopped")

    def test_stop_upload_when_nothing_running(self):
        agent, _runner, _paths = self.make(NOW_1200)
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("没有正在运行", receipt["message"])

    def test_stop_upload_failure_reports(self):
        runner = helpers.FakeRunner(docker_ps=UPLOADER_PS)
        runner.stop_rc = 1
        runner.stop_err = "permission denied"
        agent, _runner, _paths = self.make(NOW_0100, runner=runner)
        receipt = self.send("stop_upload", {})
        self.assertEqual(receipt["status"], "failed", receipt)
        self.assertIn("停止上传失败", receipt["message"])


class JobStateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)
        _agent, _runner, self.paths = helpers.make_agent(
            self.layout, now=NOW_1200, phase=3)
        self.jobs = bc_jobs.JobState(self.paths, now_fn=lambda: NOW_1200)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_prune_old_launches_and_overrides(self):
        now = NOW_1200
        self.jobs.state["launches"] = [
            {"kind": "pack", "at": iso(now - timedelta(days=40)),
             "source": "agent", "claimed_by": "x"},
            {"kind": "pack", "at": iso(now - timedelta(days=2)),
             "source": "agent", "claimed_by": "y"},
            {"kind": "pack", "at": iso(now - timedelta(days=40)),
             "source": "agent", "claimed_by": None},
        ]
        self.jobs.state["overrides"] = [
            {"kind": "upload", "started_at": "x", "result": "stopped",
             "detail": "d", "at": iso(now - timedelta(days=100))},
            {"kind": "upload", "started_at": "y", "result": "stopped",
             "detail": "d", "at": iso(now - timedelta(days=1))},
        ]
        self.jobs.prune(now)
        self.assertEqual(len(self.jobs.state["launches"]), 2)   # 未认领的保留
        self.assertEqual(len(self.jobs.state["overrides"]), 1)

    def test_stuck_counter_per_key(self):
        self.assertEqual(self.jobs.stuck_count("a"), 0)
        self.assertEqual(self.jobs.bump_stuck("a"), 1)
        self.assertEqual(self.jobs.bump_stuck("a"), 2)
        self.assertEqual(self.jobs.stuck_count("a"), 2)
        self.assertEqual(self.jobs.stuck_count("b"), 0)
        self.jobs.reset_stuck("a")
        self.assertEqual(self.jobs.stuck_count("a"), 0)

    def test_started_marker_parsing(self):
        self.assertIsNone(self.jobs.started_marker("upload"))
        path = self.jobs.started_marker_path("upload")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("token=0123456789abcdef\npid=4321\nat=2026-11-24 12:00:00 +0800\n")
        marker = self.jobs.started_marker("upload")
        self.assertEqual(marker["token"], "0123456789abcdef")
        self.assertEqual(marker["pid"], "4321")
        self.assertIn("2026-11-24", marker["at"])
        self.assertIsNone(self.jobs.started_marker("pack"))

    def test_backoff_tries_only_for_same_window(self):
        self.jobs.set_backoff("upload", "2026-11-23",
                              NOW_1200 + timedelta(minutes=5), 3, "让位", NOW_1200)
        self.assertEqual(self.jobs.backoff_tries("upload", "2026-11-23"), 3)
        self.assertEqual(self.jobs.backoff_tries("upload", "2026-11-24"), 0)
        self.assertIsNone(self.jobs.backoff_blocked("upload", NOW_1200, "2026-11-24"))
        self.assertIsNotNone(self.jobs.backoff_blocked("upload", NOW_1200, "2026-11-23"))


class LockProbeTests(M3JobsBase):
    """第 1/4 条：互斥看任务锁（job_wrapper.sh 持有）和容器，调度器自己不持有锁。"""

    def lock_path(self, kind):
        return os.path.join(self.paths.state_dir, kind + ".lock")

    def hold(self, kind):
        holder = bc_jobs.FileLock(self.lock_path(kind))
        self.assertTrue(holder.acquire())
        return holder

    def test_upload_lock_busy_skips_start(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        holder = self.hold("upload")
        try:
            self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
            self.assertEqual(self.launcher.starts, [])
            # 没启动、也没记"已尝试"，锁一放下一轮就能起
            self.assertIsNone(self.jobs_state()["attempts"].get("upload"))
        finally:
            holder.release()
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_pack_lock_busy_skips_start(self):
        agent, _runner, _paths = self.make(NOW_2000)
        holder = self.hold("pack")
        try:
            self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
            self.assertEqual(self.launcher.starts, [])
            self.assertIsNone(self.jobs_state()["attempts"].get("pack"))
        finally:
            holder.release()
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), ["pack"])

    def test_manual_upload_now_rejected_while_lock_busy(self):
        agent, _runner, _paths = self.make(NOW_1200, outbox="full-data-02")
        holder = self.hold("upload")
        try:
            receipt = self.send("run_upload_now", {})
        finally:
            holder.release()
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("正在启动或运行", receipt["message"])
        self.assertEqual(self.launcher.starts, [])

    def test_save_failure_is_reported_but_process_keeps_running(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        real_save = agent.jobs.save
        calls = {"n": 0}

        def flaky_save():
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("disk full")
            real_save()

        agent.jobs.save = flaky_save
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(len(self.launcher.starts), 1)   # 进程确实起来了
        attempt = self.jobs_state()["attempts"]["upload"]
        self.assertIn("写 jobs.json 失败", attempt["reason"])
        # 同一轮里后面的保存把内存里的 active 补写了进去；再 tick 不会再起一个
        self.assertEqual(self.jobs_state()["active"]["upload"]["pid"],
                         self.launcher.starts[0]["pid"])
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(len(self.launcher.starts), 1)


def capturing_logger(name):
    import logging
    from io import StringIO
    stream = StringIO()
    logger = logging.getLogger("backupctl-capture-%s" % name)
    logger.handlers = []
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.stream = stream
    return logger


class PackContainerTests(M3JobsBase):
    """第 4 条：packer 容器在跑时调度器不启动打包，并记一行日志。"""

    def test_packer_running_logs_and_skips(self):
        logger = capturing_logger("packer-running")
        runner = helpers.FakeRunner(docker_ps=PACKER_PS)
        agent, _runner, _paths = self.make(NOW_2000, runner=runner, logger=logger)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("packer 容器已在运行", logger.stream.getvalue())
        self.assertIsNone(self.jobs_state()["attempts"].get("pack"))


class ProbeFailureTests(M3JobsBase):
    """第 5 条：docker 查询失败按"不确定，不启动"并告警，不能当"没有容器"。"""

    def test_docker_query_failure_blocks_start(self):
        logger = capturing_logger("probe-fail")
        runner = helpers.FakeRunner()
        runner.docker_ps_rc = 1
        runner.docker_ps_err = "permission denied"
        agent, _runner, _paths = self.make(NOW_2000, runner=runner, logger=logger)
        self.assertEqual(agent.maybe_start_jobs(NOW_2000), [])
        self.assertEqual(self.launcher.starts, [])
        self.assertIn("无法确认容器状态", logger.stream.getvalue())
        self.assertIsNone(self.jobs_state()["attempts"].get("pack"))

    def test_manual_action_rejected_when_state_unknown(self):
        runner = helpers.FakeRunner()
        runner.docker_ps_rc = 1
        agent, _runner, _paths = self.make(NOW_1200, outbox="full-data-02",
                                           runner=runner)
        receipt = self.send("run_upload_now", {})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("无法确认容器状态", receipt["message"])
        self.assertEqual(self.launcher.starts, [])


class ReapTests(M3JobsBase):
    """第 5 条：回收子进程/判活不依赖计划；包装进程退出后 active 及时消失。"""

    def test_exit_clears_active_even_if_schedule_broken(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        pid = self.launcher.starts[0]["pid"]
        with open(os.path.join(self.paths.root, "schedule.json"), "w",
                  encoding="utf-8") as fh:
            fh.write("{broken")            # 计划写坏：回收不受影响
        self.launcher.exit(pid, 0)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=1)), [])
        self.assertIsNone(self.jobs_state()["active"].get("upload"))
        self.assertEqual(self.audit()[-1]["action"], "job_exit")

    def test_wrapper_yield_exit_undoes_attempt(self):
        """wrapper 让位（200）→ 撤销这趟、记退避，不再把本窗口算作已用掉。"""
        logger = capturing_logger("wrapper-yield")
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02",
                                           logger=logger)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        pid = self.launcher.starts[0]["pid"]
        self.launcher.exit(pid, 200)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=1)), [])
        state = self.jobs_state()
        self.assertIsNone(state["active"].get("upload"))
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["backoff"]["tries"], 1)
        self.assertIn("没有真正启动", logger.stream.getvalue())
        actions = [item["action"] for item in self.audit()]
        self.assertIn("job_not_started", actions)
        self.assertEqual(actions[-1], "job_exit")

    def test_wrapper_failure_code_still_commits(self):
        """写了启动标记（任务跑过）之后不管退出码是几，都算已启动：照常提交 attempt。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.mark_started(agent=agent)          # wrapper 过了预检、写了标记、任务跑了
        self.launcher.exit(self.launcher.starts[0]["pid"], 3)
        agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=1))
        state = self.jobs_state()
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertEqual(state["launches"][-1]["source"], "agent")
        self.assertFalse(state["backoff"])


class LaunchConfirmTests(M3JobsBase):
    """评审第四轮必改 1、3：启动令牌 + 已启动标记确认；不匹配就退避，不加倍启动。"""

    def test_pending_confirm_defers_commit(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        state = self.jobs_state()
        self.assertEqual(state["pending_confirm"]["kind"], "upload")
        self.assertEqual(state["pending_confirm"]["pid"],
                         self.launcher.starts[0]["pid"])
        self.assertEqual(len(state["pending_confirm"]["token"]), 16)
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["launches"], [])
        # 确认前不叠加启动（哪怕锁还没被拿走）
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        self.assertEqual(len(self.launcher.starts), 1)
        self.confirm(agent, now=NOW_0100)
        state = self.jobs_state()
        self.assertFalse(state["pending_confirm"])
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertEqual(state["launches"][-1]["source"], "agent")

    def test_token_is_passed_to_wrapper(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        env = self.launcher.starts[-1]["env"]
        self.assertEqual(env["BACKUPCTL_LAUNCH_TOKEN"],
                         self.jobs_state()["pending_confirm"]["token"])

    def test_container_and_lock_alone_do_not_confirm(self):
        """评审必改 1：wrapper 拿锁后 docker 查询失败，锁忙/容器出现都不能当成已启动。"""
        agent, runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        pid = self.launcher.starts[0]["pid"]
        holder = bc_jobs.FileLock(os.path.join(self.paths.state_dir, "upload.lock"))
        self.assertTrue(holder.acquire())
        try:
            runner.docker_ps = UPLOADER_PS      # 就算容器也出现了
            agent._probe_cache.clear()
            self.assertEqual(agent.maybe_start_jobs(
                NOW_0100 + timedelta(seconds=10)), [])
        finally:
            holder.release()
        state = self.jobs_state()
        self.assertTrue(state["pending_confirm"])
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["launches"], [])
        # wrapper 查询失败退 201（没有写标记）→ 判没启动、退避
        self.launcher.exit(pid, 201)
        self.assertEqual(agent.maybe_start_jobs(
            NOW_0100 + timedelta(seconds=20)), [])
        state = self.jobs_state()
        self.assertFalse(state["pending_confirm"])
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["backoff"]["tries"], 1)
        self.assertEqual(state["backoff"]["key"], "2026-11-24")
        # 退避期内不再启动，到点才重试
        self.assertEqual(agent.maybe_start_jobs(
            NOW_0100 + timedelta(minutes=3)), [])
        self.assertEqual(len(self.launcher.starts), 1)
        runner.docker_ps = helpers.DOCKER_PS_OUTPUT     # 容器其实没起来（查询失败那次）
        agent._probe_cache.clear()
        self.assertEqual(agent.maybe_start_jobs(
            NOW_0100 + timedelta(minutes=6)), ["upload"])
        self.assertEqual(len(self.launcher.starts), 2)

    def test_exit_code_without_marker_is_not_started(self):
        """退出码 0 也要有标记才算启动（wrapper 没写标记 = 没跑任务）。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.launcher.exit(self.launcher.starts[0]["pid"], 0)
        agent.maybe_start_jobs(NOW_0100 + timedelta(seconds=10))
        state = self.jobs_state()
        self.assertFalse(state["pending_confirm"])
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["backoff"]["tries"], 1)

    def test_stale_marker_from_other_launch_does_not_confirm(self):
        """标记还在（上次启动的），token 对不上 → 不算这次启动。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.mark_started(agent=agent, kind="upload", token="0" * 16, pid=999)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.launcher.exit(self.launcher.starts[0]["pid"], 200)
        agent.maybe_start_jobs(NOW_0100 + timedelta(seconds=10))
        state = self.jobs_state()
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["backoff"]["tries"], 1)

    def test_generic_marker_overwritten_by_fallback_still_confirms(self):
        """评审第五轮 2：兜底用空令牌覆盖了通用标记，按令牌命名的那份仍能确认这次启动。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        pid = self.launcher.starts[0]["pid"]
        self.mark_started(agent=agent)
        # 兜底随后启动：覆盖通用标记（空令牌）
        with open(os.path.join(agent.paths.state_dir, "upload.started"), "w",
                  encoding="utf-8") as fh:
            fh.write("token=\npid=1\nat=x\n")
        self.launcher.exit(pid, 0)
        agent.maybe_start_jobs(NOW_0100 + timedelta(seconds=10))
        state = self.jobs_state()
        self.assertFalse(state["pending_confirm"])
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertFalse(state["backoff"])
        # 确认后按令牌命名的标记被清掉
        names = os.listdir(agent.paths.state_dir)
        self.assertFalse([n for n in names if n.startswith("upload.started.")], names)

    def test_only_generic_marker_with_matching_token_does_not_confirm(self):
        """只认按令牌命名的标记：通用标记里即使写着同一令牌，也不单独作数。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        pid = self.launcher.starts[0]["pid"]
        token = agent.jobs.pending_confirm()["token"]
        with open(os.path.join(agent.paths.state_dir, "upload.started"), "w",
                  encoding="utf-8") as fh:
            fh.write("token=%s\npid=%s\nat=x\n" % (token, pid))
        self.launcher.exit(pid, 201)
        agent.maybe_start_jobs(NOW_0100 + timedelta(seconds=10))
        state = self.jobs_state()
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["backoff"]["tries"], 1)

    def test_old_token_markers_pruned(self):
        """3 天前的按令牌命名的标记会被清理。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        old = os.path.join(agent.paths.state_dir, "upload.started.abcd1234")
        with open(old, "w", encoding="utf-8") as fh:
            fh.write("token=abcd1234\n")
        past = os.path.getmtime(old) - 4 * 86400
        os.utime(old, (past, past))
        agent.maybe_start_jobs(NOW_0100)
        self.assertFalse(os.path.exists(old))

    def test_late_exit_code_does_not_cause_extra_start(self):
        """评审必改 3：进程退出与判活交错的当口，不能按"没有退出码"再启动一次。"""
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        pid = self.launcher.starts[0]["pid"]
        self.mark_started(agent=agent)
        # wrapper 已经退出了，但这一轮回收还没拿到退出码（调度器刚重启/退出码晚到）
        self.launcher.alive_pids.discard(pid)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100 + timedelta(seconds=10)), [])
        state = self.jobs_state()
        self.assertFalse(state["pending_confirm"])
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertFalse(state["backoff"])
        # 下一轮退出码才到：确认已清，既不加倍启动、也不把结果改成"没启动"
        self.launcher.exit(pid, 0)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100 + timedelta(seconds=20)), [])
        self.assertEqual(len(self.launcher.starts), 1)
        self.assertFalse(self.jobs_state()["backoff"])
        actions = [item["action"] for item in self.audit()]
        self.assertNotIn("job_not_started", actions)

    def test_yield_backs_off_and_retries_once_per_window(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        self.launcher.exit(self.launcher.starts[0]["pid"], 200)
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), [])
        state = self.jobs_state()
        self.assertIsNone(state["attempts"].get("upload"))
        self.assertEqual(state["backoff"]["kind"], "upload")
        self.assertEqual(state["backoff"]["tries"], 1)
        self.assertTrue(state["backoff"]["until"])
        # 退避期内不再每 tick 重启
        for minutes in (1, 2, 3, 4):
            self.assertEqual(
                agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=minutes)), [])
        self.assertEqual(len(self.launcher.starts), 1)
        # 到点再试（这一趟确认了才算数）
        self.assertEqual(agent.maybe_start_jobs(NOW_0100 + timedelta(minutes=6)),
                         ["upload"])
        self.assertEqual(len(self.launcher.starts), 2)
        self.confirm(agent, now=NOW_0100 + timedelta(minutes=6))
        state = self.jobs_state()
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertFalse(state["backoff"])

    def test_unsure_code_gives_up_after_three_retries(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        now = NOW_0100
        for _ in range(4):
            self.assertEqual(agent.maybe_start_jobs(now), ["upload"])
            self.launcher.exit(self.launcher.starts[-1]["pid"], 201)
            self.assertEqual(agent.maybe_start_jobs(now), [])
            now = now + timedelta(minutes=6)
        self.assertEqual(len(self.launcher.starts), 4)     # 1 次 + 3 次退避重试
        actions = [item["action"] for item in self.audit()]
        self.assertIn("launch_give_up", actions)
        # 放弃后：记 attempt（本窗口不再启动）+ 作废补启动
        state = self.jobs_state()
        self.assertEqual(state["attempts"]["upload"]["date"], "2026-11-24")
        self.assertIn("放弃", state["attempts"]["upload"]["reason"])
        self.assertEqual(state["catchup"]["date"], "2026-11-24")
        self.assertFalse(state["backoff"])
        self.assertEqual(agent.maybe_start_jobs(now), [])
        self.assertEqual(len(self.launcher.starts), 4)

    def test_yield_when_window_almost_over_gives_up_at_once(self):
        now = datetime(2026, 11, 24, 7, 40, 0, tzinfo=TZ)   # 窗口剩 20 分钟
        agent, _runner, _paths = self.make(now, outbox="full-data-02")
        agent.jobs.state["attempts"].pop("upload", None)
        # 窗口剩余 <30 分钟时正常启动本来就不启动，这里直接验证退避判断
        self.assertFalse(agent._retry_window_ok("upload", now))
        self.assertTrue(agent._retry_window_ok(
            "upload", datetime(2026, 11, 24, 2, 0, 0, tzinfo=TZ)))


class IdentityTests(M3JobsBase):
    """第 3 条：身份 = boot_id + 启动时刻 + cmdline；只用于展示/关联。"""

    def start_upload(self):
        agent, _runner, _paths = self.make(NOW_0100, outbox="full-data-02")
        self.assertEqual(agent.maybe_start_jobs(NOW_0100), ["upload"])
        start = self.launcher.starts[0]
        self.launcher.alive_pids.add(start["pid"])
        return agent, start

    def test_matching_identity_keeps_active(self):
        agent, start = self.start_upload()
        entry = agent.jobs.active_reason("upload", self.launcher, NOW_0100)
        self.assertIsNotNone(entry)
        self.assertEqual(entry["identity"], start["identity"])
        self.assertTrue(entry["identity"]["complete"])
        self.assertEqual(entry["identity"]["boot_id"], "fake-boot")

    def test_pid_reused_clears_active(self):
        agent, _start = self.start_upload()
        agent.jobs.state["active"]["upload"]["identity"]["start_time"] = 42
        self.assertIsNone(agent.jobs.active_reason("upload", self.launcher, NOW_0100))
        self.assertIsNone(agent.jobs.state["active"].get("upload"))

    def test_cmdline_mismatch_clears_active(self):
        agent, _start = self.start_upload()
        agent.jobs.state["active"]["upload"]["identity"]["cmdline"] = "sh run_job.sh pack"
        self.assertIsNone(agent.jobs.active_reason("upload", self.launcher, NOW_0100))
        self.assertIsNone(agent.jobs.state["active"].get("upload"))

    def test_boot_id_mismatch_clears_active(self):
        agent, _start = self.start_upload()
        agent.jobs.state["active"]["upload"]["identity"]["boot_id"] = "old-boot"
        self.assertIsNone(agent.jobs.active_reason("upload", self.launcher, NOW_0100))
        self.assertIsNone(agent.jobs.state["active"].get("upload"))

    def test_dead_process_clears_active_immediately(self):
        agent, start = self.start_upload()
        self.launcher.alive_pids.discard(start["pid"])
        self.assertIsNone(agent.jobs.active_reason("upload", self.launcher, NOW_0100))
        self.assertIsNone(agent.jobs.state["active"].get("upload"))

    def test_legacy_entry_without_identity_expires_after_10_minutes(self):
        agent, start = self.start_upload()
        agent.jobs.state["active"]["upload"].pop("identity")
        self.launcher.alive_pids.add(start["pid"])     # pid 可能被复用，仍"活着"
        self.assertIsNotNone(agent.jobs.active_reason(
            "upload", self.launcher, NOW_0100 + timedelta(minutes=5)))
        self.assertIsNone(agent.jobs.active_reason(
            "upload", self.launcher, NOW_0100 + timedelta(minutes=11)))


if __name__ == "__main__":
    unittest.main()
