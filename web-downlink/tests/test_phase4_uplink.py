"""四期：预估上行联动（调度器 → 刷下行）。

覆盖：
- backup.build_uplink_plan：心跳新鲜度、暂停/没包、正在传、窗口与速度；
- /api/backup/uplink 与 BackupService.uplink_plan；
- traffic.resolve_plan_status / resolve_planned_tx_bytes 的 auto/manual/退回；
- 配置 source 的校验与默认值；
- 模拟一整晚：联动后比例不低于 3:1。
"""
import copy
import datetime as dt
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "app"
sys.path.insert(0, str(APP_DIR))

import backup  # noqa: E402
import traffic  # noqa: E402

TZ = dt.timezone(dt.timedelta(hours=8))
MIB = traffic.MIB
GIB = traffic.GIB
RATE = 6_000_000                    # 6 MB/s（十进制）
NIGHT = dt.datetime(2026, 12, 2, 1, 0, tzinfo=TZ)      # 上传窗口开始


def iso(value):
    return value.astimezone(TZ).isoformat(timespec="seconds")


def overview_for(now, *, packages=("full-data-03",), paused=False, running=None,
                 est_bytes=7 * 3600 * RATE, rate=RATE, at=None, active=None,
                 heartbeat_age=5):
    payload = {
        "schema": 1,
        "generated_at": iso(now - dt.timedelta(seconds=heartbeat_age)),
        "agent": {
            "version": "1.3.0",
            "started_at": iso(now - dt.timedelta(days=1)),
            "heartbeat_at": iso(now - dt.timedelta(seconds=heartbeat_age)),
            "scheduling_enabled": True,
            "phase": 3,
        },
        "health": {"overall": "green", "items": []},
        "alerts": [],
        "tonight": {
            "upload": {
                "at": iso(at or (now + dt.timedelta(hours=1))),
                "max_hours": 7,
                "bwlimit": "",
                "packages": list(packages),
                "est_bytes": est_bytes,
                "est_bytes_per_s": rate,
                "paused": paused,
                "active": (bool(packages) and not paused) if active is None else active,
                "reason": None,
            }
        },
        "running": running,
        "totals": {},
        "ratio": None,
    }
    return payload


class BuildUplinkPlanTests(unittest.TestCase):
    def test_missing_overview(self):
        plan = backup.build_uplink_plan(None, NIGHT)
        self.assertFalse(plan["available"])
        self.assertIn("没有调度器状态", plan["reason"])
        self.assertFalse(plan["active"])

    def test_stale_heartbeat_falls_back(self):
        now = NIGHT + dt.timedelta(hours=1)
        data = overview_for(now, heartbeat_age=600)
        plan = backup.build_uplink_plan(data, now)
        self.assertFalse(plan["available"])
        self.assertIn("离线", plan["reason"])

    def test_future_clock_rejected(self):
        now = NIGHT
        data = overview_for(now + dt.timedelta(days=3))
        plan = backup.build_uplink_plan(data, now)
        self.assertFalse(plan["available"])
        self.assertIn("时间", plan["reason"])

    def test_no_packages_is_inactive_but_available(self):
        now = dt.datetime(2026, 12, 1, 12, 0, tzinfo=TZ)
        data = overview_for(now, packages=(), est_bytes=0)
        plan = backup.build_uplink_plan(data, now)
        self.assertTrue(plan["available"])
        self.assertFalse(plan["active"])
        self.assertIsNone(plan["window"])
        self.assertFalse(plan["has_packages"])

    def test_paused_is_inactive(self):
        now = dt.datetime(2026, 12, 1, 12, 0, tzinfo=TZ)
        data = overview_for(now, paused=True)
        plan = backup.build_uplink_plan(data, now)
        self.assertTrue(plan["available"])
        self.assertFalse(plan["active"])
        self.assertTrue(plan["paused"])

    def test_scheduler_active_flag_off(self):
        """调度器说今晚不传（比如上传计划关了）：不按有包推断。"""
        now = dt.datetime(2026, 12, 1, 12, 0, tzinfo=TZ)
        data = overview_for(now, active=False)
        plan = backup.build_uplink_plan(data, now)
        self.assertFalse(plan["active"])

    def test_window_from_next_start(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        at = dt.datetime(2026, 12, 2, 1, 0, tzinfo=TZ)
        data = overview_for(now, at=at)
        plan = backup.build_uplink_plan(data, now)
        self.assertTrue(plan["active"])
        self.assertFalse(plan["running"])
        window = plan["window"]
        self.assertEqual(window["start"], at.isoformat())
        # 按 7 小时窗口和"字节/速度"取较小的结束时间：整晚 7h 就是 07:00
        self.assertEqual(window["end"], (at + dt.timedelta(hours=7)).isoformat())
        self.assertEqual(plan["rate_bytes_per_s"], RATE)
        self.assertEqual(plan["planned_bytes"], 7 * 3600 * RATE)

    def test_short_night_ends_when_bytes_done(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        at = dt.datetime(2026, 12, 2, 1, 0, tzinfo=TZ)
        data = overview_for(now, at=at, est_bytes=2 * 3600 * RATE)
        plan = backup.build_uplink_plan(data, now)
        # 只有 2 小时的上行：窗口按字节/速度缩短到 03:00
        self.assertEqual(plan["window"]["end"],
                         (at + dt.timedelta(hours=2)).isoformat())

    def test_running_upload_uses_started_at_and_remaining(self):
        now = dt.datetime(2026, 12, 2, 3, 0, tzinfo=TZ)
        running = {
            "kind": "upload", "package": "full-data-03",
            "started_at": dt.datetime(2026, 12, 2, 1, 0, tzinfo=TZ).isoformat(),
            "done_bytes": 2 * 3600 * RATE, "total_bytes": 5 * 3600 * RATE,
            "bytes_per_s": 1000,
        }
        data = overview_for(now, running=running, est_bytes=5 * 3600 * RATE)
        plan = backup.build_uplink_plan(data, now)
        self.assertTrue(plan["running"])
        self.assertEqual(plan["window"]["start"],
                         dt.datetime(2026, 12, 2, 1, 0, tzinfo=TZ).isoformat())
        # 剩 3 小时：窗口结束 04:00
        self.assertEqual(plan["window"]["end"],
                         dt.datetime(2026, 12, 2, 4, 0, tzinfo=TZ).isoformat())
        self.assertEqual(plan["planned_bytes"], 3 * 3600 * RATE)
        # 有 7 晚均值就用均值（这里 est=6 MB/s，不是当前 1000 B/s）
        self.assertEqual(plan["rate_bytes_per_s"], RATE)

    def test_rate_falls_back_to_current_speed(self):
        now = dt.datetime(2026, 12, 2, 3, 0, tzinfo=TZ)
        running = {
            "kind": "upload", "started_at": "2026-12-02T01:00:00+08:00",
            "done_bytes": 0, "total_bytes": 100, "bytes_per_s": 123456,
        }
        data = overview_for(now, running=running)
        data["tonight"]["upload"]["est_bytes_per_s"] = None
        plan = backup.build_uplink_plan(data, now)
        self.assertEqual(plan["rate_bytes_per_s"], 123456)

    def test_no_rate_no_window(self):
        now = dt.datetime(2026, 12, 1, 12, 0, tzinfo=TZ)
        data = overview_for(now)
        data["tonight"]["upload"]["est_bytes_per_s"] = None
        plan = backup.build_uplink_plan(data, now)
        self.assertTrue(plan["available"])
        self.assertFalse(plan["active"])
        self.assertIn("速度", plan["reason"])

    def test_old_scheduler_without_active_field(self):
        now = dt.datetime(2026, 12, 1, 12, 0, tzinfo=TZ)
        data = overview_for(now)
        del data["tonight"]["upload"]["active"]
        plan = backup.build_uplink_plan(data, now)
        self.assertTrue(plan["active"])


class UplinkApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.status = os.path.join(self.tmp, "status")
        os.makedirs(self.status)

    def write_overview(self, payload):
        with open(os.path.join(self.status, "overview.json"), "w",
                  encoding="utf-8") as fh:
            json.dump(payload, fh)

    def service(self, now):
        return backup.BackupService(status_dir=self.status,
                                    request_dir=os.path.join(self.tmp, "req"),
                                    now_provider=lambda: now)

    def test_missing_dir(self):
        service = backup.BackupService(
            status_dir=os.path.join(self.tmp, "nope"),
            request_dir=os.path.join(self.tmp, "req"),
            now_provider=lambda: NIGHT)
        status, payload = service._get_uplink()
        self.assertEqual(status, 200)
        self.assertTrue(payload["missing"])
        self.assertFalse(payload["available"])

    def test_ok(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        self.write_overview(overview_for(now))
        status, payload = self.service(now)._get_uplink()
        self.assertEqual(status, 200)
        self.assertTrue(payload["available"])
        self.assertTrue(payload["active"])
        self.assertEqual(payload["schema"], 1)
        self.assertEqual(self.service(now).uplink_plan(), payload)

    def test_corrupt(self):
        with open(os.path.join(self.status, "overview.json"), "w",
                  encoding="utf-8") as fh:
            fh.write("{broken")
        status, payload = self.service(NIGHT)._get_uplink()
        self.assertEqual(status, 200)
        self.assertFalse(payload["available"])
        self.assertIn("损坏", payload["error"])


def link_from(now, **kwargs):
    return backup.build_uplink_plan(overview_for(now, **kwargs), now)


class ResolvePlanTests(unittest.TestCase):
    def setUp(self):
        self.config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))

    def plan(self, **overrides):
        plan = dict(self.config["ratio_mode"]["planned_upload"])
        plan.update(overrides)
        return plan

    def test_default_source_is_auto(self):
        plan = self.plan()
        self.assertEqual(plan["source"], "auto")
        old = copy.deepcopy(traffic.DEFAULT_CONFIG)
        del old["ratio_mode"]["planned_upload"]
        restored = traffic.validate_config(old)["ratio_mode"]["planned_upload"]
        self.assertEqual(restored["source"], "auto")

    def test_manual_source_uses_config(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        plan = self.plan(source="manual", enabled=True, mb_s=1.0)
        status, source = traffic.resolve_plan_status(plan, now, link_from(now))
        self.assertEqual(source, "manual")
        self.assertTrue(status.active)
        self.assertEqual(status.rate_bytes_per_s, 0)   # 手动计划没有这个字段

    def test_auto_uses_link_window(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        at = dt.datetime(2026, 12, 2, 1, 0, tzinfo=TZ)
        plan = self.plan(enabled=True, lead_hours=8)
        status, source = traffic.resolve_plan_status(plan, now, link_from(now, at=at))
        self.assertEqual(source, "auto")
        self.assertTrue(status.active)
        self.assertEqual(status.start, at)
        self.assertEqual(status.seconds_to_start, 5 * 3600)
        # 提前量 8 小时：now+8h = 04:00，所以只预估 01:00–04:00 这 3 小时
        self.assertEqual(status.forecast_bytes, 3 * 3600 * RATE)
        self.assertEqual(status.remaining_bytes, 7 * 3600 * RATE)

    def test_auto_inactive_when_no_packages(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        plan = self.plan(enabled=True)
        status, source = traffic.resolve_plan_status(
            plan, now, link_from(now, packages=(), est_bytes=0))
        self.assertEqual(source, "auto")
        self.assertFalse(status.active)

    def test_auto_falls_back_when_offline(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        stale = backup.build_uplink_plan(
            overview_for(now, heartbeat_age=600), now)
        plan = self.plan(enabled=True, mb_s=2.0)
        status, source = traffic.resolve_plan_status(plan, now, stale)
        self.assertEqual(source, "manual_fallback")
        self.assertTrue(status.active)              # 退回手填值，不是 0

    def test_auto_falls_back_without_link(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        status, source = traffic.resolve_plan_status(self.plan(enabled=True), now, None)
        self.assertEqual(source, "manual_fallback")
        self.assertTrue(status.active)

    def test_disabled_plan_is_off(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        status, source = traffic.resolve_plan_status(
            self.plan(enabled=False), now, link_from(now))
        self.assertEqual(source, "auto")
        self.assertFalse(status.active)

    def test_planned_tx_bytes(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        at = dt.datetime(2026, 12, 2, 1, 0, tzinfo=TZ)
        plan = self.plan(enabled=True)
        link = link_from(now, at=at)
        since = dt.datetime(2026, 12, 2, 0, 0, tzinfo=TZ)
        whole = traffic.resolve_planned_tx_bytes(
            plan, link, since, since + dt.timedelta(days=1))
        self.assertEqual(whole, 7 * 3600 * RATE)
        # 统计日 [00:00, 03:00) 只算 01:00–03:00
        part = traffic.resolve_planned_tx_bytes(
            plan, link, since, since + dt.timedelta(hours=3))
        self.assertEqual(part, 2 * 3600 * RATE)
        # 联动不可用：退回手动值
        fallback = traffic.resolve_planned_tx_bytes(
            self.plan(enabled=True, mb_s=1.0), None, since,
            since + dt.timedelta(days=1))
        self.assertGreater(fallback, 0)

    def test_link_summary(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        summary = traffic.link_summary(link_from(now))
        self.assertTrue(summary["available"])
        self.assertTrue(summary["active"])
        self.assertIn("start", summary["window"])
        self.assertEqual(summary["origin"], "backup-agent")
        self.assertIsNone(traffic.link_summary(None))


class ConfigSourceTests(unittest.TestCase):
    def test_source_validation(self):
        result = traffic.validate_planned_upload({"source": "manual"})
        self.assertEqual(result["source"], "manual")
        for bad in ("AUTO", "", 1, True):
            with self.assertRaises(traffic.ConfigError, msg=repr(bad)):
                traffic.validate_planned_upload({"source": bad})

    def test_roundtrip_keeps_source(self):
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["ratio_mode"]["planned_upload"]["source"] = "manual"
        with tempfile.TemporaryDirectory() as tmp:
            store = traffic.ConfigStore(tmp)
            store.save(config)
            reloaded = traffic.ConfigStore(tmp).config
        self.assertEqual(reloaded["ratio_mode"]["planned_upload"]["source"], "manual")


class RatioSimulationTests(unittest.TestCase):
    """模拟一整晚：上传按 6 MB/s 走 01:00–08:00，看联动后比例是否 ≥ 3:1。"""

    def make_config(self, **plan):
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["max_rate_mbps"] = 21          # ≈22 MB/s：够 3×6 MB/s，但不宽裕
        config["daily_cap_gb"] = 0
        config["ratio_mode"].update({"enabled": True, "target_ratio": 3.0,
                                     "monthly_enabled": False})
        config["ratio_mode"]["planned_upload"].update(
            {"enabled": True, "source": "auto", "lead_hours": 8})
        config["ratio_mode"]["planned_upload"].update(plan)
        return config

    def simulate(self, config, link, start, end, step=dt.timedelta(minutes=1)):
        """按决策逐分钟累计上下行；上行只在上传窗口内发生。"""
        rx = 0
        tx = 0
        node = start
        while node < end:
            if NIGHT <= node < NIGHT + dt.timedelta(hours=7):
                tx += int(RATE * step.total_seconds())
            since = node.replace(hour=0, minute=0, second=0, microsecond=0)
            decision = traffic.compute_decision(
                config, node, since, 0, rx, tx, True, True, False, None, link=link)
            if decision.target_rx_bytes is not None:
                need = max(0, int(decision.target_rx_bytes) - rx)
                rx += int(min(decision.target_bps * step.total_seconds(), need))
            node += step
        return rx, tx

    def test_ratio_holds_with_link(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        at = NIGHT
        link = link_from(now, at=at)
        config = self.make_config()
        start = dt.datetime(2026, 12, 2, 0, 0, tzinfo=TZ)
        end = dt.datetime(2026, 12, 2, 9, 0, tzinfo=TZ)
        rx, tx = self.simulate(config, link, start, end)
        self.assertGreater(tx, 0)
        self.assertGreaterEqual(rx, 3 * tx - 1, "联动后比例应不低于 3:1")
        # 在上传窗口结束的那一刻，下行已经提前准备好
        at_end_rx, at_end_tx = self.simulate(
            config, link, start, NIGHT + dt.timedelta(hours=7))
        self.assertGreaterEqual(at_end_rx, 3 * at_end_tx - 1)

    def test_no_link_no_early_download(self):
        """调度器离线：不用手动值之外的东西提前下（保证了退回行为可见）。"""
        now = dt.datetime(2026, 12, 1, 18, 0, tzinfo=TZ)
        link = backup.build_uplink_plan(overview_for(now, heartbeat_age=600), now)
        config = self.make_config(mb_s=0.1)
        decision = traffic.compute_decision(
            config, now, now.replace(hour=0, minute=0), 0, 0, 0,
            True, True, False, None, link=link)
        # 手填 0.1 MiB/s × 提前窗口 → 目标只有 1 GB 出头；联动时是 453 GB
        self.assertLess(int(decision.target_rx_bytes or 0), 10 * 1000 ** 3)

    def test_paused_upload_means_zero_plan(self):
        now = dt.datetime(2026, 12, 1, 20, 0, tzinfo=TZ)
        link = link_from(now, paused=True)
        config = self.make_config()
        decision = traffic.compute_decision(
            config, now, now.replace(hour=0, minute=0), 0, 0, 0,
            True, True, False, None, link=link)
        # 没有实际上行、计划上行为 0 → 目标下行 0
        self.assertEqual(int(decision.target_rx_bytes or 0), 0)


if __name__ == "__main__":
    unittest.main()
