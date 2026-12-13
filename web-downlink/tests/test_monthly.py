import copy
import datetime as dt
import sys
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))

import traffic  # noqa: E402

TZ = dt.timezone(dt.timedelta(hours=8))
NOW = dt.datetime(2026, 11, 23, 12, 0, tzinfo=TZ)
SINCE = NOW.replace(hour=0, minute=0)


def cfg(monthly=True):
    c = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
    c["ratio_mode"]["target_ratio"] = 4.0
    c["ratio_mode"]["monthly_enabled"] = monthly
    c["max_rate_mbps"] = 100.0
    return c


def decide(config, rx, tx, base):
    return traffic.compute_decision(
        config, NOW, SINCE, 0, rx, tx, True, True, False, base
    )


class MonthlyTests(unittest.TestCase):
    def test_default_on(self):
        c = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        self.assertTrue(c["ratio_mode"]["monthly_enabled"])

    def test_month_ahead_keeps_daily_target(self):
        # 本月之前已下 1000、上 100（10:1），当天 tx=100 → 每日目标 400，月需求为负
        d = decide(cfg(), 400, 100, (1000, 100))
        self.assertEqual(d.target_rx_bytes, 400)
        self.assertEqual(d.state, "ratio_reached")

    def test_month_behind_raises_target(self):
        # 本月之前 rx 100、tx 100；当天 tx=100 → 月需求 4*200-100=700 > 每日 400
        d = decide(cfg(), 400, 100, (100, 100))
        self.assertEqual(d.target_rx_bytes, 700)
        self.assertEqual(d.state, "running")

    def test_disabled_ignores_month(self):
        d = decide(cfg(False), 400, 100, (100, 100))
        self.assertEqual(d.target_rx_bytes, 400)

    def test_no_base_is_old_behavior(self):
        d = decide(cfg(), 400, 100, None)
        self.assertEqual(d.target_rx_bytes, 400)


if __name__ == "__main__":
    unittest.main()
