import copy
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "app"
sys.path.insert(0, str(APP_DIR))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import traffic  # noqa: E402
from helpers import LocalServer  # noqa: E402


class IntegrationTests(unittest.TestCase):
    def test_rate_limit_switch_and_no_disk_writes(self):
        app_names_before = {path.name for path in APP_DIR.iterdir()}
        with tempfile.TemporaryDirectory() as data_dir, LocalServer() as source:
            config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
            config.update(
                {
                    "running": True,
                    "max_rate_mbps": 5,
                    "connections": 4,
                    "daily_cap_gb": 0,
                    "reset_time": "00:00",
                    "windows": [{"start": "00:00", "end": "24:00"}],
                    "cycle": {
                        "enabled": False,
                        "run_hours": 5.5,
                        "pause_hours": 0.5,
                    },
                    "sources": [
                        {
                            "url": source.url,
                            "enabled": True,
                            "max_rate_mbps": 0,
                        }
                    ],
                }
            )
            config["ratio_mode"]["enabled"] = False
            with open(
                os.path.join(data_dir, "config.json"), "w", encoding="utf-8"
            ) as fh:
                json.dump(config, fh, ensure_ascii=False)

            app = traffic.TrafficApp(
                data_dir,
                str(APP_DIR / "index.html"),
                bind_host="127.0.0.1",
                port=0,
            )
            app.start()
            try:
                time.sleep(3.0)
                self.assertEqual(app.status()["state"], "running")
                _since, start_bytes, _rx, _tx = app.stats.status_values()
                started = time.monotonic()
                time.sleep(20.0)
                _since, end_bytes, _rx, _tx = app.stats.status_values()
                elapsed = time.monotonic() - started
                average_5 = (end_bytes - start_bytes) / traffic.MIB / elapsed
                print(f"\n[integration] 目标 5 MB/s，实测 {average_5:.3f} MB/s，{elapsed:.2f}s")
                self.assertGreaterEqual(average_5, 4.5)
                self.assertLessEqual(average_5, 5.5)

                changed = app.get_config()
                changed["max_rate_mbps"] = 2
                app.apply_config(changed)
                time.sleep(1.0)
                _since, start_bytes, _rx, _tx = app.stats.status_values()
                started = time.monotonic()
                time.sleep(5.0)
                _since, end_bytes, _rx, _tx = app.stats.status_values()
                elapsed = time.monotonic() - started
                average_2 = (end_bytes - start_bytes) / traffic.MIB / elapsed
                print(f"[integration] 改为 2 MB/s 后，实测 {average_2:.3f} MB/s，{elapsed:.2f}s")
                self.assertGreaterEqual(average_2, 1.5)
                self.assertLessEqual(average_2, 2.5)

                self.assertEqual(
                    set(os.listdir(data_dir)), {"config.json", "stats.json"}
                )
                with open(
                    os.path.join(data_dir, "stats.json"), encoding="utf-8"
                ) as fh:
                    stats_json = json.load(fh)
                for key in (
                    "since",
                    "prog_bytes",
                    "rx_bytes",
                    "tx_bytes",
                    "hourly",
                    "source_totals",
                ):
                    self.assertIn(key, stats_json)

                app_names_after = {path.name for path in APP_DIR.iterdir()}
                self.assertEqual(app_names_after, app_names_before)
            finally:
                app.stop()


if __name__ == "__main__":
    unittest.main()
