import copy
import datetime as dt
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "app"
sys.path.insert(0, str(APP_DIR))

import traffic  # noqa: E402

TZ = dt.timezone(dt.timedelta(hours=8))
FIXED_NOW = dt.datetime(2026, 11, 21, 12, 0, tzinfo=TZ)


def day_entry(rx, tx, prog):
    return {"rx_bytes": rx, "tx_bytes": tx, "prog_bytes": prog}


class HistoryTrackerTests(unittest.TestCase):
    def test_cross_day_accumulation_and_reload(self):
        with tempfile.TemporaryDirectory() as tmp:
            day1 = dt.datetime(2026, 1, 31, 23, 50, tzinfo=TZ)
            tracker = traffic.StatsTracker(tmp, "00:00", day1)
            tracker.prime({"eth0": (100, 50)}, ["eth0"])
            tracker.observe({"eth0": (600, 250)}, ["eth0"], day1)
            tracker.record_prog(42, day1)

            day2 = dt.datetime(2026, 2, 1, 0, 10, tzinfo=TZ)
            self.assertTrue(tracker.ensure_period(day2, "00:00"))
            # 跨天后第一次观察只建立新基线；第二次观察才累计增量。
            tracker.observe({"eth0": (600, 250)}, ["eth0"], day2)
            tracker.observe({"eth0": (700, 300)}, ["eth0"], day2)
            tracker.record_prog(7, day2)

            _since, prog, rx, tx = tracker.status_values()
            self.assertEqual((prog, rx, tx), (7, 100, 50))

            january = tracker.history(day2, "month", "2026-01")
            february = tracker.history(day2, "month", "2026-02")
            jan31 = next(item for item in january["days"] if item["date"] == "2026-01-31")
            feb1 = next(item for item in february["days"] if item["date"] == "2026-02-01")
            self.assertEqual(jan31, {"date": "2026-01-31", "rx_bytes": 500, "tx_bytes": 200, "prog_bytes": 42})
            self.assertEqual(feb1, {"date": "2026-02-01", "rx_bytes": 100, "tx_bytes": 50, "prog_bytes": 7})
            self.assertEqual(january["totals"]["rx_bytes"], 500)
            self.assertEqual(february["totals"]["prog_bytes"], 7)
            self.assertEqual(february["totals"]["ratio"], 2.0)

            tracker.save(day2)
            restored = traffic.StatsTracker(tmp, "00:00", day2)
            restored_jan = restored.history(day2, "month", "2026-01")
            restored_feb = restored.history(day2, "month", "2026-02")
            self.assertEqual(
                next(item for item in restored_jan["days"] if item["date"] == "2026-01-31"),
                jan31,
            )
            self.assertEqual(
                next(item for item in restored_feb["days"] if item["date"] == "2026-02-01"),
                feb1,
            )

    def test_old_stats_without_daily_backfills_hourly(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = dt.datetime(2026, 2, 1, 0, 10, tzinfo=TZ)
            old = {
                "version": 1,
                "since": traffic.daily_period_start(now, "00:00").isoformat(),
                "prog_bytes": 12,
                "rx_bytes": 300,
                "tx_bytes": 120,
                "last_counters": {"eth0": [1000, 500]},
                "hourly": {
                    "2026-01-31 22": day_entry(100, 40, 10),
                    "2026-01-31 23": day_entry(200, 80, 20),
                    "2026-02-01 00": day_entry(300, 120, 12),
                },
                "source_totals": {},
            }
            with open(os.path.join(tmp, "stats.json"), "w", encoding="utf-8") as fh:
                json.dump(old, fh)

            tracker = traffic.StatsTracker(tmp, "00:00", now)
            _since, prog, rx, tx = tracker.status_values()
            self.assertEqual((prog, rx, tx), (12, 300, 120))

            january = tracker.history(now, "month", "2026-01")
            jan31 = next(item for item in january["days"] if item["date"] == "2026-01-31")
            self.assertEqual(jan31, {"date": "2026-01-31", "rx_bytes": 300, "tx_bytes": 120, "prog_bytes": 30})
            february = tracker.history(now, "month", "2026-02")
            feb1 = next(item for item in february["days"] if item["date"] == "2026-02-01")
            self.assertEqual(feb1, {"date": "2026-02-01", "rx_bytes": 300, "tx_bytes": 120, "prog_bytes": 12})

    def test_daily_retention_keeps_400_past_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            today = traffic.history_day(FIXED_NOW)
            entries = {}
            for offset in (401, 400, 0):
                entries[(today - dt.timedelta(days=offset)).isoformat()] = day_entry(
                    offset + 1, offset + 2, offset + 3
                )
            raw = {
                "version": 2,
                "since": traffic.daily_period_start(FIXED_NOW, "00:00").isoformat(),
                "prog_bytes": 3,
                "rx_bytes": 1,
                "tx_bytes": 2,
                "daily": entries,
            }
            with open(os.path.join(tmp, "stats.json"), "w", encoding="utf-8") as fh:
                json.dump(raw, fh)

            tracker = traffic.StatsTracker(tmp, "00:00", FIXED_NOW)
            history = tracker.history(FIXED_NOW, "all")
            self.assertEqual(history["dates"][0], (today - dt.timedelta(days=400)).isoformat())
            self.assertEqual(len(history["days"]), 401)
            self.assertNotIn((today - dt.timedelta(days=401)).isoformat(), history["dates"])


class HistoryApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = self.tmp.name
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["running"] = False
        config["sources"] = [
            {"url": "http://127.0.0.1:9/never", "enabled": True, "max_rate_mbps": 0}
        ]
        with open(os.path.join(self.data_dir, "config.json"), "w", encoding="utf-8") as fh:
            json.dump(config, fh)
        self.app = traffic.TrafficApp(
            self.data_dir, str(APP_DIR / "index.html"), port=0
        )
        self.httpd = self.app.create_http_server()
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.app.start()
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.app.port}"

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)
        self.app.stop()
        self.tmp.cleanup()

    def request(self, path):
        request = urllib.request.Request(self.base + path, method="GET")
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def test_month_history_arrays_and_totals(self):
        today = traffic.history_day(traffic.now_local())
        first_this_month = today.replace(day=1)
        last_prev = first_this_month - dt.timedelta(days=1)
        first_prev = last_prev.replace(day=1)
        second_prev = first_prev + dt.timedelta(days=1)
        daily = {
            first_prev.isoformat(): day_entry(1000, 400, 900),
            second_prev.isoformat(): day_entry(500, 100, 450),
        }
        with self.app.stats._lock:
            self.app.stats._daily = daily

        month_key = first_prev.strftime("%Y-%m")
        status, body = self.request("/api/history?range=month&month=" + month_key)
        self.assertEqual(status, 200, body)
        data = json.loads(body)
        self.assertEqual(data["range"], "month")
        self.assertEqual(data["month"], month_key)
        self.assertEqual(len(data["days"]), last_prev.day)
        self.assertEqual(len(data["rx"]), len(data["days"]))
        self.assertEqual(len(data["tx"]), len(data["days"]))
        self.assertEqual(len(data["prog"]), len(data["days"]))
        self.assertEqual(data["rx"][0], 1000)
        self.assertEqual(data["tx"][0], 400)
        self.assertEqual(data["prog"][0], 900)
        self.assertEqual(data["rx"][1], 500)
        self.assertEqual(data["tx"][1], 100)
        self.assertEqual(data["prog"][1], 450)
        self.assertEqual(data["totals"], {
            "rx_bytes": 1500,
            "tx_bytes": 500,
            "prog_bytes": 1350,
            "ratio": 3.0,
        })

    def test_invalid_history_parameters_return_400(self):
        for path in (
            "/api/history?range=week",
            "/api/history?range=month&month=2026-13",
            "/api/history?range=month&month=2026-1",
            "/api/history?range=month&month=not-a-month",
        ):
            status, body = self.request(path)
            self.assertEqual(status, 400, path)
            self.assertIn("error", json.loads(body))


if __name__ == "__main__":
    unittest.main()
