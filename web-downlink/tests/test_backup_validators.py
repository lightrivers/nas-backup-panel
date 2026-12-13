"""网盘备份请求参数与同源校验的单元测试（不起服务）。"""

import sys
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
APP_DIR = Path(__file__).resolve().parents[1] / "app"
sys.path.insert(0, str(APP_DIR))

import backup  # noqa: E402


class PackageNameTests(unittest.TestCase):
    def test_valid_names(self):
        for name in ("full-photo-01", "full-data-02", "inc-202611", "full-a"):
            self.assertEqual(backup.validate_package_name(name), name)

    def test_invalid_names(self):
        for name in (
            "photo-01",          # 前缀不对
            "full-Photo-01",     # 大写
            "full-",             # 没有后缀
            "full-a" * 20,       # 太长
            "inc_202611",        # 下划线不合法
            "",
        ):
            with self.assertRaises(backup.BackupValidationError, msg=name):
                backup.validate_package_name(name)
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_package_name(5)


class EntryPathTests(unittest.TestCase):
    def test_valid_entries(self):
        for value in ("photo", "photo/album_a", "study/courses/a.pdf"):
            self.assertEqual(backup.validate_entry_path(value), value)

    def test_invalid_entries(self):
        for value in (
            "/photo/album_a",        # 绝对路径
            "photo//album_a",        # 空段
            "photo/../x",        # ..
            "photo/.",           # .
            "photo\\album_a",        # 反斜杠
            "",
            "a" * 513,
        ):
            with self.assertRaises(backup.BackupValidationError, msg=value):
                backup.validate_entry_path(value)


class BatchesValidationTests(unittest.TestCase):
    def good_batches(self):
        return {
            "shares": ["photo", "study"],
            "full": {
                "full-photo-01": ["photo/album_a", "photo/gallery"],
                "full-data-02": ["study/courses"],
            },
        }

    def test_good_batches(self):
        backup.validate_batches(self.good_batches())  # 不抛异常即可

    def test_missing_shares_or_full(self):
        bad = self.good_batches()
        del bad["shares"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)
        bad = self.good_batches()
        bad["shares"] = []
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)
        bad = self.good_batches()
        del bad["full"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches([])

    def test_entry_outside_shares(self):
        bad = self.good_batches()
        bad["full"]["full-photo-01"] = ["Document/x"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)

    def test_bad_package_name(self):
        bad = self.good_batches()
        bad["full"]["Full-photo-01"] = ["photo/album_a"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)

    def test_duplicate_entry_in_package(self):
        bad = self.good_batches()
        bad["full"]["full-photo-01"] = ["photo/album_a", "photo/album_a"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)

    def test_entries_overlap_within_package(self):
        bad = self.good_batches()
        bad["full"]["full-photo-01"] = ["photo", "photo/album_a"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)

    def test_entries_overlap_between_packages(self):
        bad = self.good_batches()
        bad["full"]["full-data-02"] = ["photo/album_a/sub"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)

    def test_share_names_duplicate(self):
        bad = self.good_batches()
        bad["shares"] = ["photo", "photo"]
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_batches(bad)


class ScheduleValidationTests(unittest.TestCase):
    def schedule(self):
        return {
            "upload": {
                "enabled": True,
                "start": "01:00",
                "max_hours": 7,
                "bwlimit": "",
                "days": [1, 2, 3, 4, 5, 6, 7],
                "max_packages": 2,
            },
            "pack": {
                "enabled": True,
                "start": "20:00",
                "days": [1, 2, 3, 4, 5, 6, 7],
                "max_pending": 2,
            },
            "inc": {"enabled": False, "day_of_month": 1, "start": "20:00"},
            "remote_list": {"enabled": False, "weekday": 7, "start": "12:00"},
            "spotcheck": {
                "enabled": False,
                "weekday": 7,
                "nth": 1,
                "start": "10:00",
            },
            "pause_until": None,
            "paused_forever": False,
        }

    def test_good_schedule(self):
        backup.validate_schedule(self.schedule())

    def test_range_limits(self):
        cases = [
            ("upload", "max_hours", 0.4),
            ("upload", "max_hours", 12.5),
            ("upload", "max_packages", -1),
            ("upload", "max_packages", 11),
            ("pack", "max_pending", 0),
            ("pack", "max_pending", 6),
            ("inc", "day_of_month", 0),
            ("inc", "day_of_month", 32),
            ("remote_list", "weekday", 0),
            ("remote_list", "weekday", 8),
            ("spotcheck", "nth", 0),
            ("spotcheck", "nth", 6),
        ]
        for section, key, value in cases:
            obj = self.schedule()
            obj[section][key] = value
            with self.assertRaises(backup.BackupValidationError, msg=f"{section}.{key}"):
                backup.validate_schedule(obj)

    def test_boundary_values(self):
        obj = self.schedule()
        obj["upload"]["max_hours"] = 0.5
        obj["upload"]["max_packages"] = 0
        obj["pack"]["max_pending"] = 1
        backup.validate_schedule(obj)
        obj = self.schedule()
        obj["upload"]["max_hours"] = 12
        obj["upload"]["max_packages"] = 10
        obj["pack"]["max_pending"] = 5
        backup.validate_schedule(obj)

    def test_days_and_weekday(self):
        for value in ([], [0], [8], [1, 1], "1,2"):
            obj = self.schedule()
            obj["upload"]["days"] = value
            with self.assertRaises(backup.BackupValidationError, msg=str(value)):
                backup.validate_schedule(obj)
        obj = self.schedule()
        obj["pack"]["days"] = [1, 3, 5, 7]
        backup.validate_schedule(obj)

    def test_times(self):
        for value in ("1:00", "24:00", "25:00", "01:60", "0100", 100):
            obj = self.schedule()
            obj["upload"]["start"] = value
            with self.assertRaises(backup.BackupValidationError, msg=str(value)):
                backup.validate_schedule(obj)

    def test_bwlimit(self):
        for value in ("", "5M", "1.5M", "800K", "01:00,off 06:00,3M"):
            obj = self.schedule()
            obj["upload"]["bwlimit"] = value
            backup.validate_schedule(obj)
        for value in ("5MB", "abc", "01:00, off, 3M", 5):
            obj = self.schedule()
            obj["upload"]["bwlimit"] = value
            with self.assertRaises(backup.BackupValidationError, msg=str(value)):
                backup.validate_schedule(obj)

    def test_upload_window_overlap_with_pack(self):
        obj = self.schedule()
        obj["upload"]["start"] = "20:00"
        obj["upload"]["max_hours"] = 3
        obj["pack"]["start"] = "21:00"
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_schedule(obj)

    def test_upload_window_wrapping_midnight(self):
        obj = self.schedule()
        obj["upload"]["start"] = "22:00"
        obj["upload"]["max_hours"] = 4
        obj["pack"]["start"] = "01:30"
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_schedule(obj)
        # 打包正好在上传窗口结束时开始，不算重叠
        obj["pack"]["start"] = "02:00"
        backup.validate_schedule(obj)

    def test_overlap_ignored_when_days_disjoint(self):
        obj = self.schedule()
        obj["upload"]["start"] = "20:00"
        obj["upload"]["max_hours"] = 3
        obj["upload"]["days"] = [1]
        obj["pack"]["days"] = [2]
        obj["pack"]["start"] = "21:00"
        backup.validate_schedule(obj)

    def test_overlap_ignored_when_disabled(self):
        obj = self.schedule()
        obj["upload"]["start"] = "20:00"
        obj["upload"]["max_hours"] = 3
        obj["pack"]["start"] = "21:00"
        obj["pack"]["enabled"] = False
        backup.validate_schedule(obj)

    def test_pause_until(self):
        obj = self.schedule()
        obj["pause_until"] = "2026-11-26T00:00:00+08:00"
        backup.validate_schedule(obj)
        obj["pause_until"] = "不是时间"
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_schedule(obj)
        obj["pause_until"] = None
        backup.validate_schedule(obj)


class ActionValidationTests(unittest.TestCase):
    def test_unknown_action(self):
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("delete_everything", {})
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action(None, {})

    def test_params_must_be_object(self):
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("run_path_check", [])
        # 缺 params 视为空对象
        self.assertEqual(backup.validate_action("run_path_check", None)[1], {})

    def test_ack_alert(self):
        action, params = backup.validate_action(
            "ack_alert", {"alert_id": "batch_path_missing:full-photo-04", "hours": 24}
        )
        self.assertEqual(action, "ack_alert")
        self.assertEqual(params["hours"], 24)
        for params in (
            {},
            {"alert_id": "x"},
            {"alert_id": "", "hours": 1},
            {"alert_id": "x", "hours": 0},
            {"alert_id": "x", "hours": 169},
            {"alert_id": "x", "hours": 1.5},
            {"alert_id": "x", "hours": True},
            {"alert_id": "x", "hours": 1, "extra": 1},
        ):
            if "extra" in params:
                # 多余键忽略，不报错
                backup.validate_action("ack_alert", params)
                continue
            with self.assertRaises(
                backup.BackupValidationError, msg=str(params)
            ):
                backup.validate_action("ack_alert", params)

    def test_no_params_actions(self):
        for action in (
            "run_path_check",
            "test_notify",
            "run_cookie_check",
            "resume",
            "stop_upload",
            "run_remote_list",
            "run_spotcheck",
        ):
            backup.validate_action(action, {})

    def test_pause(self):
        backup.validate_action("pause", {"until": "2026-11-26T00:00:00+08:00"})
        backup.validate_action("pause", {"until": None})
        for value in ("", "tomorrow", 5):
            with self.assertRaises(backup.BackupValidationError, msg=str(value)):
                backup.validate_action("pause", {"until": value})
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("pause", {})

    def test_run_upload_now(self):
        backup.validate_action("run_upload_now", {})
        backup.validate_action(
            "run_upload_now", {"max_hours": 3.5, "bwlimit": "01:00,off 06:00,3M"}
        )
        for params in (
            {"max_hours": 0.4},
            {"max_hours": 13},
            {"bwlimit": "fast"},
            {"max_hours": True},
        ):
            with self.assertRaises(
                backup.BackupValidationError, msg=str(params)
            ):
                backup.validate_action("run_upload_now", params)

    def test_run_pack_now(self):
        backup.validate_action("run_pack_now", {})
        backup.validate_action("run_pack_now", {"package": "full-data-03"})
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("run_pack_now", {"package": "data-03"})

    def test_batches_actions(self):
        batches = {
            "shares": ["photo"],
            "full": {"full-photo-01": ["photo/album_a"]},
        }
        backup.validate_action("validate_batches", {"batches": batches})
        backup.validate_action(
            "apply_batches",
            {"batches": batches, "base_version": "20261123-045700"},
        )
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("validate_batches", {})
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action(
                "apply_batches", {"batches": batches, "base_version": "v1"}
            )
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action(
                "apply_batches", {"batches": batches}
            )

    def test_rollback(self):
        backup.validate_action("rollback_batches", {"version": "20261123-045700"})
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("rollback_batches", {"version": "latest"})

    def test_share_and_excluded_and_skip(self):
        backup.validate_action(
            "set_share_mounted", {"share": "ideas", "mounted": True}
        )
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action(
                "set_share_mounted", {"share": "a/b", "mounted": True}
            )
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action(
                "set_share_mounted", {"share": "photo", "mounted": "yes"}
            )
        backup.validate_action(
            "set_excluded", {"path": "photo/gallery/2025", "excluded": True}
        )
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action(
                "set_excluded", {"path": "/photo", "excluded": True}
            )
        backup.validate_action("skip_package", {"package": "full-data-03", "skip": True})
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("skip_package", {"package": "full-data-03"})

    def test_set_schedule(self):
        schedule = ScheduleValidationTests().schedule()
        backup.validate_action("set_schedule", {"schedule": schedule})
        with self.assertRaises(backup.BackupValidationError):
            backup.validate_action("set_schedule", {})


class OriginTests(unittest.TestCase):
    def test_same_origin(self):
        cases = [
            ({"Host": "192.168.2.168:8686", "Origin": "http://192.168.2.168:8686"}, True),
            ({"Host": "nas:80", "Origin": "http://nas"}, True),
            ({"Host": "nas:80", "Origin": "http://nas:80"}, True),
            ({"Host": "nas", "Origin": "http://nas:80"}, True),
            ({"Host": "nas:8686", "Origin": "https://nas:8686"}, True),
            ({"Host": "[::1]:8686", "Origin": "http://[::1]:8686"}, True),
            ({"Host": "192.168.2.168:8686", "Referer": "http://192.168.2.168:8686/index.html"}, True),
        ]
        for headers, expected in cases:
            allowed, reason = backup.check_same_origin(headers)
            self.assertEqual(allowed, expected, (headers, reason))

    def test_cross_origin(self):
        cases = [
            {"Host": "192.168.2.168:8686", "Origin": "http://evil.example"},
            {"Host": "192.168.2.168:8686", "Origin": "http://192.168.2.168:8687"},
            {"Host": "192.168.2.168:8686", "Origin": "http://192.168.2.168"},
            {"Host": "192.168.2.168:8686", "Origin": "null"},
            {"Host": "192.168.2.168:8686", "Referer": "http://evil.example/x"},
            {"Host": "192.168.2.168:8686", "Origin": "::::"},
            {"Host": "", "Origin": "http://192.168.2.168:8686"},
            {"Host": "192.168.2.168:8686"},
        ]
        for headers in cases:
            allowed, reason = backup.check_same_origin(headers)
            self.assertFalse(allowed, (headers, reason))
            self.assertTrue(reason)

    def test_origin_takes_precedence_over_referer(self):
        headers = {
            "Host": "nas:8686",
            "Origin": "http://evil.example",
            "Referer": "http://nas:8686/",
        }
        allowed, _ = backup.check_same_origin(headers)
        self.assertFalse(allowed)


class RateLimiterTests(unittest.TestCase):
    def test_window(self):
        now = [100.0]
        limiter = backup.RateLimiter(3, 60.0, clock=lambda: now[0])
        self.assertTrue(limiter.allow("a"))
        self.assertTrue(limiter.allow("a"))
        self.assertTrue(limiter.allow("a"))
        self.assertFalse(limiter.allow("a"))
        self.assertTrue(limiter.allow("b"))  # 不同 IP 互不影响
        now[0] += 59.0
        self.assertFalse(limiter.allow("a"))
        now[0] += 2.0  # 最早的三次都出窗口了
        self.assertTrue(limiter.allow("a"))


class HelperTests(unittest.TestCase):
    def test_parse_iso(self):
        self.assertIsNotNone(backup.parse_iso("2026-11-23T09:30:00+08:00"))
        self.assertIsNotNone(backup.parse_iso("2026-11-23T09:30:00Z"))
        self.assertIsNotNone(backup.parse_iso("2026-11-23 09:30:00"))
        self.assertIsNone(backup.parse_iso("不是时间"))
        self.assertIsNone(backup.parse_iso(None))
        self.assertIsNone(backup.parse_iso(123))

    def test_overall_level(self):
        items = [
            {"level": "green"},
            {"level": "grey"},
            {"level": "yellow"},
        ]
        self.assertEqual(backup.overall_level(items), "yellow")
        items.append({"level": "red"})
        self.assertEqual(backup.overall_level(items), "red")
        self.assertEqual(backup.overall_level([{"level": "grey"}]), "grey")
        self.assertEqual(backup.overall_level([]), "grey")
        self.assertEqual(backup.overall_level(None), "grey")

    def test_is_date(self):
        self.assertTrue(backup._is_date("2026-11-23"))
        self.assertFalse(backup._is_date("2026-02-30"))
        self.assertFalse(backup._is_date("2026-1-1"))
        self.assertFalse(backup._is_date("../etc/passwd"))

    def test_is_request_id(self):
        self.assertTrue(backup._is_request_id("20261123-140501-a1b2c3d4"))
        self.assertFalse(backup._is_request_id("20261123-140501-A1B2C3D4"))
        self.assertFalse(backup._is_request_id("20261332-140501-a1b2c3d4"))
        self.assertFalse(backup._is_request_id("../../x"))


if __name__ == "__main__":
    unittest.main()
