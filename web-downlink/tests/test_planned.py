import copy
import datetime as dt
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "app"
sys.path.insert(0, str(APP_DIR))

import traffic  # noqa: E402

TZ = dt.timezone(dt.timedelta(hours=8))
MIB = traffic.MIB
GIB = traffic.GIB

DEFAULT_PLAN = {
    "enabled": True,
    "start": "01:00",
    "end": "08:00",
    "mb_s": 0.5,
    "lead_hours": 8,
    "days": [],
}


def make_config(*, target_ratio=4.0, max_rate=100.0, **plan):
    """合法的完整配置；plan 覆盖默认的预估上行参数。"""
    config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
    config["ratio_mode"]["target_ratio"] = target_ratio
    config["max_rate_mbps"] = max_rate
    config["ratio_mode"]["planned_upload"].update(plan)
    return config


def decide(config, now, *, since=None, prog=0, rx=0, tx=0, available=True, latched=False):
    if since is None:
        since = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return traffic.compute_decision(
        config, now, since, prog, rx, tx, available, True, latched
    )


def at(*args):
    return dt.datetime(*args, tzinfo=TZ)


class PlannedConfigTests(unittest.TestCase):
    def test_defaults_and_old_config_compatible(self):
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        plan = config["ratio_mode"]["planned_upload"]
        self.assertFalse(plan["enabled"])
        self.assertEqual(plan["start"], "01:00")
        self.assertEqual(plan["end"], "08:00")
        self.assertEqual(plan["lead_hours"], 8)
        self.assertEqual(plan["days"], [])
        self.assertAlmostEqual(plan["mb_s"], 5.0)

        old = copy.deepcopy(traffic.DEFAULT_CONFIG)
        del old["ratio_mode"]["planned_upload"]
        restored = traffic.validate_config(old)
        self.assertEqual(restored["ratio_mode"]["planned_upload"], plan)
        # 空对象 / 缺键都补默认，不报错
        self.assertEqual(traffic.validate_planned_upload({}), plan)
        self.assertEqual(traffic.validate_planned_upload(None), plan)

    def test_accepts_boundaries_and_cross_midnight(self):
        result = traffic.validate_planned_upload(
            {
                "enabled": True,
                "start": "23:00",
                "end": "02:00",
                "mb_s": 0.1,
                "lead_hours": 24,
                "days": [7, 1, 1],
            }
        )
        self.assertTrue(result["enabled"])
        self.assertEqual(result["start"], "23:00")
        self.assertEqual(result["end"], "02:00")
        self.assertAlmostEqual(result["mb_s"], 0.1)
        self.assertEqual(result["lead_hours"], 24)
        self.assertEqual(result["days"], [1, 7])

        full_day = traffic.validate_planned_upload(
            {"start": "00:00", "end": "24:00", "mb_s": 100, "lead_hours": 1}
        )
        self.assertEqual(full_day["start"], "00:00")
        self.assertEqual(full_day["end"], "24:00")
        self.assertAlmostEqual(full_day["mb_s"], 100.0)

    def test_rejects_invalid_values(self):
        cases = (
            {"start": "25:00"},
            {"start": "1:00"},
            {"end": "24:01"},
            {"start": "01:00", "end": "01:00"},
            {"mb_s": 0.05},
            {"mb_s": 101},
            {"mb_s": "1.0"},
            {"lead_hours": 0},
            {"lead_hours": 25},
            {"lead_hours": 8.5},
            {"days": [0]},
            {"days": [8]},
            {"days": "1"},
            {"days": [1] * 8},
            {"enabled": "yes"},
        )
        for bad in cases:
            with self.assertRaises(traffic.ConfigError, msg=str(bad)):
                traffic.validate_planned_upload(bad)
        for bad in ([], "x", 3):
            with self.assertRaises(traffic.ConfigError):
                traffic.validate_planned_upload(bad)

        config = copy.deepcopy(traffic.DEFAULT_CONFIG)
        config["ratio_mode"]["planned_upload"] = "on"
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config(config)

    def test_config_store_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = copy.deepcopy(traffic.DEFAULT_CONFIG)
            config["ratio_mode"]["planned_upload"] = {
                "enabled": True,
                "start": "23:30",
                "end": "07:15",
                "mb_s": 1.5,
                "lead_hours": 6,
                "days": [1, 2, 3, 4, 5],
            }
            config = traffic.validate_config(config)
            store = traffic.ConfigStore(tmp)
            store.save(config)
            reloaded = traffic.ConfigStore(tmp).config["ratio_mode"]["planned_upload"]
            self.assertEqual(reloaded, config["ratio_mode"]["planned_upload"])


class PlannedWindowTests(unittest.TestCase):
    def setUp(self):
        self.plan = dict(DEFAULT_PLAN, mb_s=1.0)

    def test_active_only_within_lead_window(self):
        before = at(2026, 11, 21, 16, 59)
        self.assertFalse(traffic.planned_upload_status(self.plan, before).active)

        start = at(2026, 11, 21, 17, 0)
        status = traffic.planned_upload_status(self.plan, start)
        self.assertTrue(status.active)
        self.assertEqual(status.start, at(2026, 11, 22, 1, 0))
        self.assertEqual(status.end, at(2026, 11, 22, 8, 0))
        self.assertEqual(status.forecast_bytes, 0)  # now+8h 刚好到计划开始
        self.assertEqual(status.remaining_bytes, 7 * 3600 * MIB)
        self.assertAlmostEqual(status.seconds_to_start, 8 * 3600)

        end = at(2026, 11, 22, 8, 0)
        self.assertFalse(traffic.planned_upload_status(self.plan, end).active)

    def test_forecast_limited_by_lead_horizon(self):
        status = traffic.planned_upload_status(self.plan, at(2026, 11, 21, 22, 0))
        # now+8h = 06:00，落在计划时段内的只有 01:00-06:00
        self.assertEqual(status.forecast_bytes, 5 * 3600 * MIB)
        self.assertEqual(status.remaining_bytes, 7 * 3600 * MIB)
        self.assertAlmostEqual(status.seconds_to_start, 3 * 3600)

    def test_days_filter(self):
        monday = at(2026, 11, 23, 18, 0)
        self.assertEqual(monday.isoweekday(), 1)
        plan = dict(self.plan, days=[1])
        # 周一 18:00：下一个窗口是周二，被 days 过滤掉
        self.assertFalse(traffic.planned_upload_status(plan, monday).active)
        # 周日 18:00：周一的窗口已进入 8 小时提前量
        sunday = at(2026, 11, 22, 18, 0)
        self.assertEqual(sunday.isoweekday(), 7)
        self.assertTrue(traffic.planned_upload_status(plan, sunday).active)
        # 周一窗口进行中
        self.assertTrue(
            traffic.planned_upload_status(plan, at(2026, 11, 23, 2, 0)).active
        )
        # 周二窗口不生效
        self.assertFalse(
            traffic.planned_upload_status(plan, at(2026, 11, 24, 2, 0)).active
        )

    def test_cross_midnight_window(self):
        plan = dict(self.plan, start="23:00", end="02:00")
        status = traffic.planned_upload_status(plan, at(2026, 11, 21, 16, 0))
        self.assertTrue(status.active)
        self.assertEqual(status.start, at(2026, 11, 21, 23, 0))
        self.assertEqual(status.end, at(2026, 11, 22, 2, 0))
        self.assertEqual(status.forecast_bytes, 1 * 3600 * MIB)  # 23:00-00:00
        self.assertEqual(status.remaining_bytes, 3 * 3600 * MIB)
        self.assertAlmostEqual(status.seconds_to_start, 7 * 3600)

        inside = traffic.planned_upload_status(plan, at(2026, 11, 22, 0, 30))
        self.assertTrue(inside.active)
        self.assertEqual(inside.start, at(2026, 11, 21, 23, 0))
        self.assertEqual(inside.remaining_bytes, int(1.5 * 3600 * MIB))
        self.assertAlmostEqual(inside.seconds_to_start, 0.0)

        self.assertFalse(
            traffic.planned_upload_status(plan, at(2026, 11, 21, 14, 59)).active
        )
        self.assertFalse(
            traffic.planned_upload_status(plan, at(2026, 11, 22, 3, 0)).active
        )


class PlannedDayBytesTests(unittest.TestCase):
    def setUp(self):
        self.plan = dict(DEFAULT_PLAN, mb_s=2.0)

    def test_reset_time_alignment(self):
        # reset_time=09:00：01:00-08:00 整段落在同一个统计日
        morning = at(2026, 11, 22, 9, 0)
        self.assertEqual(
            traffic.planned_tx_bytes(self.plan, morning, morning + dt.timedelta(days=1)),
            7 * 3600 * 2 * MIB,
        )
        # reset_time=00:00（默认）：同样整段算在当天
        midnight = at(2026, 11, 22, 0, 0)
        self.assertEqual(
            traffic.planned_tx_bytes(self.plan, midnight, midnight + dt.timedelta(days=1)),
            7 * 3600 * 2 * MIB,
        )
        # reset_time=05:00：统计日跨过计划时段，当天总量仍是 7 小时，
        # 但由“当天 05:00-08:00 的尾巴 + 次日 01:00-05:00 的开头”拼成。
        five = at(2026, 11, 22, 5, 0)
        self.assertEqual(
            traffic.planned_tx_bytes(self.plan, five, five + dt.timedelta(days=1)),
            7 * 3600 * 2 * MIB,
        )
        self.assertEqual(
            traffic.planned_tx_bytes(self.plan, five, at(2026, 11, 22, 6, 0)),
            1 * 3600 * 2 * MIB,
        )
        self.assertEqual(
            traffic.planned_tx_bytes(
                self.plan, at(2026, 11, 23, 4, 0), at(2026, 11, 23, 5, 0)
            ),
            1 * 3600 * 2 * MIB,
        )

    def test_cross_midnight_day_bytes(self):
        plan = dict(DEFAULT_PLAN, mb_s=1.0, start="23:00", end="02:00")
        since = at(2026, 11, 22, 9, 0)
        self.assertEqual(
            traffic.planned_tx_bytes(plan, since, since + dt.timedelta(days=1)),
            3 * 3600 * MIB,
        )
        self.assertEqual(
            traffic.planned_tx_bytes(
                dict(plan, enabled=False), since, since + dt.timedelta(days=1)
            ),
            0,
        )


class PlannedDecisionTests(unittest.TestCase):
    def setUp(self):
        self.config = make_config(**DEFAULT_PLAN)
        self.since = at(2026, 11, 21, 9, 0)

    def test_planned_target_inside_lead_window(self):
        now = at(2026, 11, 21, 18, 0)
        result = decide(self.config, now, since=self.since)
        forecast = round(0.5 * MIB * 3600)  # 01:00-02:00 落在 now+8h 内
        expected_target = 4 * forecast
        self.assertEqual(result.state, "running")
        self.assertEqual(result.target_rx_bytes, expected_target)
        self.assertAlmostEqual(result.target_bps, expected_target / (7 * 3600), delta=1)
        self.assertIn("预估提前下载中", result.reason)
        self.assertAlmostEqual(
            result.target_bps, self.config["ratio_mode"]["target_ratio"] * 0.5 * MIB * 3600 / (7 * 3600)
        )

    def test_outside_window_keeps_passive_target(self):
        now = at(2026, 11, 21, 10, 0)  # 08:00 之后、次日提前量 17:00 之前
        tx = 1 * GIB
        rx = 2 * GIB
        result = decide(self.config, now, since=self.since, rx=rx, tx=tx)
        self.assertEqual(result.target_rx_bytes, 4 * tx)
        self.assertEqual(result.state, "running")
        self.assertAlmostEqual(result.target_bps, 100 * MIB)
        self.assertNotIn("预估", result.reason)

    def test_smoothing_rate_spread_over_remaining_lead(self):
        now = at(2026, 11, 22, 0, 0)  # 距计划开始 1 小时
        result = decide(self.config, now, since=self.since, rx=0, tx=0)
        forecast = round(0.5 * MIB * 7 * 3600)
        expected_target = 4 * forecast
        self.assertEqual(result.target_rx_bytes, expected_target)
        self.assertAlmostEqual(result.target_bps, expected_target / 3600, delta=1)
        self.assertLess(result.target_bps, 100 * MIB)
        self.assertIn("预估提前下载中", result.reason)

        # 同一时刻关掉预估：按普通比例模式全速
        plain = make_config(**dict(DEFAULT_PLAN, enabled=False))
        plain_result = decide(plain, now, since=self.since, rx=0, tx=0)
        self.assertAlmostEqual(plain_result.target_bps, 100 * MIB)
        self.assertEqual(plain_result.target_rx_bytes, 0)

    def test_smoothing_never_exceeds_max_rate(self):
        config = make_config(max_rate=1.0, **DEFAULT_PLAN)
        now = at(2026, 11, 22, 0, 0)
        result = decide(config, now, since=self.since, rx=0, tx=0)
        self.assertAlmostEqual(result.target_bps, 1.0 * MIB)

    def test_actual_upload_beyond_forecast_catches_up(self):
        now = at(2026, 11, 22, 2, 0)
        tx = 20 * GIB  # 远大于整晚 7h × 0.5 MB/s ≈ 12.6 GB 的预估
        rx = 1 * GIB
        result = decide(self.config, now, since=self.since, rx=rx, tx=tx)
        self.assertEqual(result.state, "running")
        self.assertAlmostEqual(result.target_bps, 100 * MIB)  # 被动目标接管，全速追
        self.assertIn("实际上行带动", result.reason)
        # 目标里同时含实际上行和剩余预估（02:00-08:00 六小时）
        self.assertEqual(
            result.target_rx_bytes,
            4 * (tx + round(0.5 * MIB * 6 * 3600)),
        )

    def test_ratio_disabled_ignores_plan(self):
        config = make_config(**DEFAULT_PLAN)
        config["ratio_mode"]["enabled"] = False
        now = at(2026, 11, 21, 18, 0)
        result = decide(config, now, since=self.since, rx=0, tx=0)
        self.assertEqual(result.target_rx_bytes, 0)
        self.assertAlmostEqual(result.target_bps, 100 * MIB)


class PlannedStatusPayloadTests(unittest.TestCase):
    def _write_config(self, tmp, config):
        with open(os.path.join(tmp, "config.json"), "w", encoding="utf-8") as fh:
            json.dump(config, fh)

    def test_status_contains_planned_fields(self):
        original = traffic.read_proc_net_dev
        traffic.read_proc_net_dev = lambda: {"eth0": (1000, 500)}
        try:
            with tempfile.TemporaryDirectory() as tmp:
                now = traffic.now_local()
                config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
                config["running"] = False
                config["ratio_mode"]["planned_upload"].update(
                    {
                        "enabled": True,
                        "start": (now - dt.timedelta(hours=1)).strftime("%H:%M"),
                        "end": (now + dt.timedelta(hours=1)).strftime("%H:%M"),
                        "mb_s": 1.0,
                        "lead_hours": 2,
                    }
                )
                self._write_config(tmp, config)
                app = traffic.TrafficApp(tmp, str(APP_DIR / "index.html"), port=0)
                try:
                    today = app.status()["today"]
                finally:
                    app.stop()
                self.assertIn("planned_tx_bytes", today)
                self.assertIn("planned_active", today)
                self.assertTrue(today["planned_active"])
                self.assertGreater(today["planned_tx_bytes"], 0)
                self.assertGreater(today["planned_rx_bytes"], 0)
                self.assertIsNotNone(today["target_rx_bytes"])
                self.assertEqual(today["target_ratio"], 3.0)
        finally:
            traffic.read_proc_net_dev = original

    def test_old_config_without_planned_key(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = copy.deepcopy(traffic.DEFAULT_CONFIG)
            del config["ratio_mode"]["planned_upload"]
            config["running"] = False
            self._write_config(tmp, config)
            app = traffic.TrafficApp(tmp, str(APP_DIR / "index.html"), port=0)
            try:
                self.assertFalse(
                    app.get_config()["ratio_mode"]["planned_upload"]["enabled"]
                )
                today = app.status()["today"]
                self.assertIn("planned_tx_bytes", today)
                self.assertEqual(today["planned_tx_bytes"], 0)
                self.assertFalse(today["planned_active"])
            finally:
                app.stop()


if __name__ == "__main__":
    unittest.main()
