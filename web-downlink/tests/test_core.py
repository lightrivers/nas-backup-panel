import copy
import datetime as dt
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
APP_DIR = Path(__file__).resolve().parents[1] / "app"
sys.path.insert(0, str(APP_DIR))

import traffic  # noqa: E402


class FakeClock:
    def __init__(self):
        self.value = 1000.0

    def now(self):
        return self.value

    def advance(self, seconds):
        self.value += seconds


class TokenBucketTests(unittest.TestCase):
    def test_token_bucket_shared_rate_and_capacity(self):
        clock = FakeClock()
        bucket = traffic.TokenBucket(0, clock=clock.now)
        bucket.set_rate(1 * traffic.MIB)
        self.assertFalse(bucket.try_acquire(traffic.MIB))
        clock.advance(1.0)
        self.assertTrue(bucket.try_acquire(traffic.MIB))
        self.assertFalse(bucket.try_acquire(1))
        clock.advance(0.25)
        self.assertTrue(bucket.try_acquire(traffic.MIB // 4))
        self.assertFalse(bucket.try_acquire(traffic.MIB // 4 + 1))

    def test_rate_change_clears_paused_tokens(self):
        clock = FakeClock()
        bucket = traffic.TokenBucket(0, clock=clock.now)
        bucket.set_rate(2 * traffic.MIB)
        clock.advance(10)
        self.assertTrue(bucket.try_acquire(2 * traffic.MIB))
        bucket.set_rate(0)
        self.assertEqual(bucket.tokens(), 0)
        clock.advance(100)
        bucket.set_rate(1 * traffic.MIB)
        self.assertFalse(bucket.try_acquire(traffic.MIB))


class TimeAndWindowTests(unittest.TestCase):
    def test_daily_period_start(self):
        tz = dt.timezone(dt.timedelta(hours=8))
        now = dt.datetime(2026, 1, 2, 7, 59, tzinfo=tz)
        self.assertEqual(
            traffic.daily_period_start(now, "08:00"),
            dt.datetime(2026, 1, 1, 8, 0, tzinfo=tz),
        )
        now = dt.datetime(2026, 1, 2, 8, 0, tzinfo=tz)
        self.assertEqual(
            traffic.daily_period_start(now, "08:00"),
            dt.datetime(2026, 1, 2, 8, 0, tzinfo=tz),
        )

    def test_windows(self):
        now = dt.datetime(2026, 1, 1, 10, 30)
        self.assertTrue(traffic.in_time_windows(now, []))
        self.assertTrue(
            traffic.in_time_windows(
                now, [{"start": "09:00", "end": "12:00"}]
            )
        )
        self.assertFalse(
            traffic.in_time_windows(
                now, [{"start": "12:00", "end": "18:00"}]
            )
        )
        self.assertTrue(
            traffic.in_time_windows(
                now,
                [
                    {"start": "00:00", "end": "09:00"},
                    {"start": "10:00", "end": "11:00"},
                ],
            )
        )
        self.assertTrue(
            traffic.in_time_windows(
                now, [{"start": "00:00", "end": "24:00"}]
            )
        )

    def test_cycle(self):
        since = dt.datetime(2026, 1, 1, 0, 0)
        cycle = {"enabled": True, "run_hours": 5.5, "pause_hours": 0.5}
        self.assertFalse(
            traffic.cycle_is_paused(since + dt.timedelta(hours=5), since, cycle)
        )
        self.assertTrue(
            traffic.cycle_is_paused(
                since + dt.timedelta(hours=5, minutes=30), since, cycle
            )
        )
        self.assertFalse(
            traffic.cycle_is_paused(since + dt.timedelta(hours=6), since, cycle)
        )
        self.assertFalse(
            traffic.cycle_is_paused(
                since + dt.timedelta(hours=5, minutes=45),
                since,
                {**cycle, "enabled": False},
            )
        )
        self.assertFalse(
            traffic.cycle_is_paused(
                since + dt.timedelta(hours=5, minutes=45),
                since,
                {**cycle, "pause_hours": 0},
            )
        )

    def test_ratio_target(self):
        self.assertEqual(traffic.ratio_target_rx(10, 3), 30)
        self.assertEqual(traffic.ratio_target_rx(0, 3), 0)
        self.assertEqual(traffic.ratio_target_rx(10, 2.5), 25)
        self.assertEqual(traffic.ratio_value(30, 10), 3.0)
        self.assertIsNone(traffic.ratio_value(30, 0))


class DecisionTests(unittest.TestCase):
    def setUp(self):
        self.config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        self.now = dt.datetime(2026, 1, 1, 12, 0)
        self.since = dt.datetime(2026, 1, 1, 0, 0)

    def decide(self, **kwargs):
        values = {
            "rx_bytes": 100,
            "tx_bytes": 200,
            "ratio_available": True,
            "source_available": True,
            "prog_bytes": 0,
        }
        values.update(kwargs)
        return traffic.compute_decision(
            self.config,
            self.now,
            self.since,
            values["prog_bytes"],
            values["rx_bytes"],
            values["tx_bytes"],
            values["ratio_available"],
            values["source_available"],
        )

    def test_running_under_target(self):
        result = self.decide()
        self.assertEqual(result.state, "running")
        self.assertAlmostEqual(result.target_bps, 5 * traffic.MIB)
        self.assertEqual(result.target_rx_bytes, 600)

    def test_reached_target_floor_zero(self):
        result = self.decide(rx_bytes=600)
        self.assertEqual(result.state, "ratio_reached")
        self.assertEqual(result.target_bps, 0)

    def test_reached_target_floor(self):
        self.config["ratio_mode"]["floor_rate_mbps"] = 0.5
        result = self.decide(rx_bytes=700)
        self.assertEqual(result.state, "ratio_reached")
        self.assertAlmostEqual(result.target_bps, 0.5 * traffic.MIB)

    def test_zero_zero_bootstraps(self):
        result = self.decide(rx_bytes=0, tx_bytes=0)
        self.assertEqual(result.state, "running")

    def test_daily_cap(self):
        self.config["daily_cap_gb"] = 1
        result = self.decide(prog_bytes=traffic.GIB)
        self.assertEqual(result.state, "daily_cap")
        self.assertEqual(result.target_bps, 0)

    def test_window_and_cycle(self):
        self.config["windows"] = [{"start": "01:00", "end": "02:00"}]
        self.assertEqual(self.decide().state, "outside_window")
        self.config["windows"] = [{"start": "00:00", "end": "24:00"}]
        self.config["cycle"] = {
            "enabled": True,
            "run_hours": 5.5,
            "pause_hours": 0.5,
        }
        self.now = self.since + dt.timedelta(hours=5, minutes=40)
        self.assertEqual(self.decide().state, "cycle_pause")

    def test_no_source_and_stopped(self):
        self.assertEqual(self.decide(source_available=False).state, "no_source")
        self.config["running"] = False
        self.assertEqual(self.decide().state, "stopped")

    def test_ratio_unavailable_degrades(self):
        result = self.decide(ratio_available=False, rx_bytes=None, tx_bytes=None)
        self.assertEqual(result.state, "running")
        self.assertIn("不可用", result.reason)
        self.assertAlmostEqual(result.target_bps, 5 * traffic.MIB)


class ProcNetDevTests(unittest.TestCase):
    SAMPLE = """\
Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 111 2 0 0 0 0 0 0 222 3 0 0 0 0 0 0
  eth0: 1000 10 0 0 0 0 0 0 2000 20 0 0 0 0 0 0
  eth1:3000 30 0 0 0 0 0 0 4000 40 0 0 0 0 0 0
docker0: 500 1 0 0 0 0 0 0 600 1 0 0 0 0 0 0
veth12ab: 700 1 0 0 0 0 0 0 800 1 0 0 0 0 0 0
tailscale0: 900 1 0 0 0 0 0 0 1000 1 0 0 0 0 0 0
br-abc: 1100 1 0 0 0 0 0 0 1200 1 0 0 0 0 0 0
ovs_eth0: 1300 1 0 0 0 0 0 0 1400 1 0 0 0 0 0 0
"""

    def test_parse(self):
        parsed = traffic.parse_proc_net_dev(self.SAMPLE)
        self.assertEqual(parsed["eth0"], (1000, 2000))
        self.assertEqual(parsed["eth1"], (3000, 4000))
        self.assertEqual(parsed["lo"], (111, 222))

    def test_auto_and_manual_selection(self):
        parsed = traffic.parse_proc_net_dev(self.SAMPLE)
        self.assertEqual(
            traffic.select_ifaces(list(parsed), "auto"), ["eth0", "eth1"]
        )
        self.assertEqual(traffic.select_ifaces(list(parsed), "eth1"), ["eth1"])
        self.assertEqual(traffic.select_ifaces(list(parsed), "missing"), [])

    def test_windows_absence_degrades(self):
        old = traffic.read_proc_net_dev
        traffic.read_proc_net_dev = lambda: None
        try:
            with tempfile.TemporaryDirectory() as tmp:
                config = copy.deepcopy(traffic.DEFAULT_CONFIG)
                config["running"] = False
                with open(os.path.join(tmp, "config.json"), "w", encoding="utf-8") as fh:
                    json.dump(config, fh)
                app = traffic.TrafficApp(tmp, str(APP_DIR / "index.html"), port=0)
                self.assertFalse(app.status()["ratio_available"])
                self.assertIsNone(app.status()["today"]["rx_bytes"])
                app.stop()
        finally:
            traffic.read_proc_net_dev = old


class PrivateNetworkTests(unittest.TestCase):
    def test_allowed(self):
        for address in (
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.2.3",
            "100.64.0.1",
            "100.127.255.254",
            "127.0.0.1",
            "::1",
            "::ffff:192.168.5.8",
        ):
            self.assertTrue(traffic.is_private_ip(address), address)

    def test_denied(self):
        for address in (
            "8.8.8.8",
            "172.32.0.1",
            "100.128.0.1",
            "192.169.1.1",
            "169.254.1.1",
            "1.1.1.1",
            "not-an-ip",
            "",
        ):
            self.assertFalse(traffic.is_private_ip(address), address)


class ConfigValidationTests(unittest.TestCase):
    def test_defaults_valid(self):
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        self.assertTrue(config["running"])
        self.assertEqual(config["connections"], 4)
        self.assertEqual(config["sources"][0]["url"], traffic.DEFAULT_SOURCE)

    def test_invalid_objects(self):
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config([])
        bad = copy.deepcopy(traffic.DEFAULT_CONFIG)
        del bad["connections"]
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config(bad)
        bad = copy.deepcopy(traffic.DEFAULT_CONFIG)
        bad["connections"] = 0
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config(bad)
        bad = copy.deepcopy(traffic.DEFAULT_CONFIG)
        bad["sources"][0]["url"] = "ftp://example.com/a"
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config(bad)
        bad = copy.deepcopy(traffic.DEFAULT_CONFIG)
        bad["sources"].append(copy.deepcopy(bad["sources"][0]))
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config(bad)
        bad = copy.deepcopy(traffic.DEFAULT_CONFIG)
        bad["windows"] = [{"start": "10:00", "end": "09:00"}]
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config(bad)
        bad = copy.deepcopy(traffic.DEFAULT_CONFIG)
        bad["max_rate_mbps"] = float("nan")
        with self.assertRaises(traffic.ConfigError):
            traffic.validate_config(bad)


class SourceCooldownTests(unittest.TestCase):
    def test_three_failures_then_cooldown(self):
        registry = traffic.SourceRegistry(cooldown_seconds=600)
        url = "http://127.0.0.1:9/test"
        registry.update(
            [{"url": url, "enabled": True, "max_rate_mbps": 0}], {url: 123}
        )
        now = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        self.assertIsNotNone(registry.choose(now))
        registry.mark_failure(url, "第一次", now)
        registry.mark_failure(url, "第二次", now)
        self.assertIsNotNone(registry.choose(now))
        self.assertTrue(registry.mark_failure(url, "第三次", now))
        self.assertIsNone(registry.choose(now))
        registry.mark_success(url)
        self.assertIsNone(registry.choose(now))
        self.assertFalse(registry.has_available(now))
        snapshot = registry.snapshot(now)
        self.assertEqual(snapshot[0]["total_bytes"], 123)
        self.assertEqual(snapshot[0]["last_error"], "第三次")
        self.assertIsNotNone(snapshot[0]["cooldown_until"])
        self.assertIsNone(registry.choose(now + dt.timedelta(seconds=599)))
        recovered = registry.choose(now + dt.timedelta(seconds=600))
        self.assertIsNotNone(recovered)
        self.assertIsNone(recovered.last_error)


class SourceRoundRobinTests(unittest.TestCase):
    def test_round_robin_and_disabled_skip(self):
        registry = traffic.SourceRegistry()
        urls = ["http://127.0.0.1:9/a", "http://127.0.0.1:9/b"]
        registry.update(
            [
                {"url": urls[0], "enabled": True, "max_rate_mbps": 0},
                {"url": urls[1], "enabled": True, "max_rate_mbps": 0},
            ],
            {},
        )
        now = dt.datetime.now().astimezone()
        picked = [registry.choose(now).url for _ in range(4)]
        self.assertEqual(picked, [urls[0], urls[1], urls[0], urls[1]])
        registry.update(
            [
                {"url": urls[0], "enabled": False, "max_rate_mbps": 0},
                {"url": urls[1], "enabled": True, "max_rate_mbps": 0},
            ],
            {},
        )
        self.assertEqual([registry.choose(now).url for _ in range(3)], [urls[1]] * 3)


class StatsTrackerTests(unittest.TestCase):
    def test_daily_reset_and_reload(self):
        with tempfile.TemporaryDirectory() as tmp:
            tz = dt.timezone(dt.timedelta(hours=8))
            day1 = dt.datetime(2026, 1, 1, 23, 50, tzinfo=tz)
            tracker = traffic.StatsTracker(tmp, "00:00", day1)
            tracker.prime({"eth0": (100, 50)}, ["eth0"])
            tracker.observe({"eth0": (600, 250)}, ["eth0"], day1)
            tracker.record_prog(42, day1)
            _since, prog, rx, tx = tracker.status_values()
            self.assertEqual((prog, rx, tx), (42, 500, 200))
            self.assertEqual(len(tracker.hourly(day1)), 24)

            day2 = dt.datetime(2026, 1, 2, 0, 10, tzinfo=tz)
            self.assertTrue(tracker.ensure_period(day2, "00:00"))
            _since, prog, rx, tx = tracker.status_values()
            self.assertEqual((prog, rx, tx), (0, 0, 0))
            tracker.observe({"eth0": (700, 300)}, ["eth0"], day2)
            _since, prog, rx, tx = tracker.status_values()
            self.assertEqual((prog, rx, tx), (0, 0, 0))
            tracker.observe({"eth0": (750, 330)}, ["eth0"], day2)
            tracker.record_prog(7, day2)
            _since, prog, rx, tx = tracker.status_values()
            self.assertEqual((prog, rx, tx), (7, 50, 30))

            tracker.save(day2)
            restored = traffic.StatsTracker(tmp, "00:00", day2)
            _since, prog, rx, tx = restored.status_values()
            self.assertEqual((prog, rx, tx), (7, 50, 30))
            restored.observe({"eth0": (800, 350)}, ["eth0"], day2)
            _since, prog, rx, tx = restored.status_values()
            self.assertEqual((prog, rx, tx), (7, 100, 50))

    def test_malformed_stats_do_not_crash(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = dt.datetime.now().astimezone()
            with open(os.path.join(tmp, "stats.json"), "w", encoding="utf-8") as fh:
                json.dump(
                    {
                        "since": traffic.daily_period_start(
                            now, "00:00"
                        ).isoformat(),
                        "prog_bytes": "坏值",
                        "rx_bytes": None,
                        "hourly": "不是对象",
                        "last_counters": [],
                    },
                    fh,
                )
            tracker = traffic.StatsTracker(tmp, "00:00", now)
            _since, prog, rx, tx = tracker.status_values()
            self.assertEqual((prog, rx, tx), (0, 0, 0))

    def test_config_store_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = traffic.ConfigStore(tmp)
            self.assertTrue(store.config["running"])
            config = copy.deepcopy(store.config)
            config["daily_cap_gb"] = 12
            store.save(config)
            restored = traffic.ConfigStore(tmp)
            self.assertEqual(restored.config["daily_cap_gb"], 12)
            with open(os.path.join(tmp, "config.json"), encoding="utf-8") as fh:
                self.assertEqual(json.load(fh)["daily_cap_gb"], 12)


if __name__ == "__main__":
    unittest.main()
