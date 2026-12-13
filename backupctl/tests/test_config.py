import json
import os
import tempfile
import unittest

import helpers

from bc_config import Config, ConfigError


class ConfigTests(unittest.TestCase):
    def test_defaults(self):
        cfg = Config({})
        self.assertEqual(cfg.phase, 1)
        self.assertFalse(cfg.scheduling_enabled)
        self.assertEqual(cfg.path("nasbackup"), "/volume1/docker/nasbackup")
        self.assertEqual(cfg.outbox_dir, "/volume1/backup_staging/outbox")
        self.assertEqual(cfg.threshold("stuck_minutes"), 15)
        self.assertEqual(cfg.time_hm("tree_scan"), (19, 30))
        self.assertTrue(cfg.get("auto_skip_bad_package"))

    def test_partial_override_merges(self):
        cfg = Config({"thresholds": {"stuck_minutes": 5}, "phase": 2})
        self.assertEqual(cfg.threshold("stuck_minutes"), 5)
        self.assertEqual(cfg.threshold("disk_avail_red_gib"), 100)
        self.assertEqual(cfg.phase, 2)

    def test_invalid_phase(self):
        with self.assertRaises(ConfigError):
            Config({"phase": 9})
        with self.assertRaises(ConfigError):
            Config({"phase": "abc"})

    def test_invalid_time(self):
        with self.assertRaises(ConfigError):
            Config({"times": {"tree_scan": "25:00"}})

    def test_notify_task_id(self):
        self.assertEqual(Config({}).get("notify.task_id"), 20)
        cfg = Config({"notify": {"task_id": 21}})
        self.assertEqual(cfg.get("notify.task_id"), 21)
        for bad in ("20", 0, -1, True, 2.5):
            with self.assertRaises(ConfigError, msg=repr(bad)):
                Config({"notify": {"task_id": bad}})
        with self.assertRaises(ConfigError):
            Config({"notify": 20})

    def test_missing_file_uses_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config.load(os.path.join(tmp, "nope.json"))
        self.assertEqual(cfg.phase, 1)

    def test_load(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "config.json")
            with open(path, "w", encoding="utf-8") as fh:
                json.dump({"phase": 1, "thresholds": {"disk_avail_yellow_gib": 10}}, fh)
            cfg = Config.load(path)
        self.assertEqual(cfg.threshold("disk_avail_yellow_gib"), 10)



class UploadExtraArgsTests(unittest.TestCase):
    def test_default_matches_dsm_task12(self):
        cfg = Config({})
        self.assertEqual(cfg.raw["upload_extra_args"],
                         ["--backlog-gib", "300", "--pending-days", "30"])

    def test_rejects_unsafe_args(self):
        for bad in (["--x", "a b"], ["$(rm)"], "--backlog-gib 300", [1]):
            with self.assertRaises(ConfigError):
                Config({"upload_extra_args": bad})


if __name__ == "__main__":
    unittest.main()
