"""三期：schedule.json 的校验、窗口计算、保存备份，以及 set_schedule/pause 回执。"""
import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta

import helpers

import backupctl
import bc_schedule
from bc_util import TZ, iso, read_json


def dt(day=24, hour=1, minute=0, second=0):
    return datetime(2026, 11, day, hour, minute, second, tzinfo=TZ)


def with_upload(**overrides):
    schedule = bc_schedule.default_schedule()
    schedule["upload"].update(overrides)
    return schedule


class ValidationTests(unittest.TestCase):
    def problems(self, **upload):
        return bc_schedule.validate(with_upload(**upload))

    def test_defaults_pass(self):
        self.assertEqual(bc_schedule.validate(bc_schedule.default_schedule()), [])

    def test_bad_max_hours(self):
        for value in (0.4, 13, "7", True):
            self.assertTrue(self.problems(max_hours=value), value)

    def test_good_max_hours(self):
        for value in (0.5, 7, 7.5, 12):
            self.assertEqual(self.problems(max_hours=value), [], value)

    def test_bad_max_packages(self):
        for value in (-1, 11, 2.5, True):
            self.assertTrue(self.problems(max_packages=value), value)

    def test_bad_max_pending(self):
        for value in (0, 6, 2.5):
            schedule = with_upload()
            schedule["pack"]["max_pending"] = value
            self.assertTrue(bc_schedule.validate(schedule), value)
        schedule = with_upload()
        schedule["pack"]["max_pending"] = 5
        self.assertEqual(bc_schedule.validate(schedule), [])

    def test_bwlimit(self):
        for value in ("", "5M", "10.5K", "01:00,off 06:00,3M", "01:00,off 06:00,3M 07:00,1M"):
            self.assertEqual(self.problems(bwlimit=value), [], value)
        for value in ("5MB", "abc", "1:00,off", 5, None):
            self.assertTrue(self.problems(bwlimit=value), value)

    def test_bad_start(self):
        for value in ("25:00", "1:0", "", None, 1):
            self.assertTrue(self.problems(start=value), value)

    def test_bad_days(self):
        for value in ([0], [8], [1, 1], ["1"], "1", [] if False else None):
            self.assertTrue(self.problems(days=value), value)

    def test_empty_days_allowed(self):
        self.assertEqual(self.problems(days=[]), [])

    def test_pause_fields(self):
        schedule = with_upload()
        schedule["pause_until"] = "not-a-time"
        self.assertTrue(bc_schedule.validate(schedule))
        schedule["pause_until"] = None
        schedule["paused_forever"] = "yes"
        self.assertTrue(bc_schedule.validate(schedule))

    def test_upload_window_overlaps_pack(self):
        schedule = with_upload(start="01:00", max_hours=7)
        schedule["pack"]["start"] = "03:00"
        problems = bc_schedule.validate(schedule)
        self.assertTrue(any("重叠" in item for item in problems), problems)
        schedule["pack"]["start"] = "08:00"  # 窗口是 [01:00, 08:00)，不重叠
        self.assertEqual(bc_schedule.validate(schedule), [])

    def test_cross_midnight_overlap(self):
        schedule = with_upload(start="23:00", max_hours=3)
        schedule["pack"]["start"] = "01:00"
        self.assertTrue(any("重叠" in item for item in bc_schedule.validate(schedule)))

    def test_disabled_sections_do_not_overlap(self):
        schedule = with_upload(start="01:00", max_hours=7)
        schedule["pack"]["start"] = "03:00"
        schedule["upload"]["enabled"] = False
        self.assertEqual(bc_schedule.validate(schedule), [])

    def test_normalize_fills_missing(self):
        normalized = bc_schedule.normalize({"upload": {"max_hours": 5}})
        self.assertEqual(normalized["upload"]["max_hours"], 5)
        self.assertEqual(normalized["upload"]["start"], "01:00")
        self.assertEqual(normalized["pack"]["start"], "20:00")
        self.assertEqual(normalized["schema"], 1)

    # -- 字段白名单（第 2 条） --------------------------------------------
    def test_unknown_fields_detected_at_each_level(self):
        self.assertEqual(bc_schedule.unknown_fields({"secret": 1}), ["secret"])
        self.assertEqual(bc_schedule.unknown_fields(
            {"upload": {"secret": "x"}, "pack": {"nope": 2}}),
            ["upload.secret", "pack.nope"])
        self.assertEqual(bc_schedule.unknown_fields(bc_schedule.default_schedule()), [])
        self.assertEqual(bc_schedule.unknown_fields("x"), [])

    def test_validate_rejects_unknown_top_and_nested(self):
        schedule = bc_schedule.default_schedule()
        schedule["debug"] = True
        schedule["upload"]["secret"] = "hunter2"
        problems = bc_schedule.validate(schedule)
        self.assertTrue(any("不认识的字段" in item for item in problems), problems)
        text = "；".join(problems)
        self.assertIn("debug", text)
        self.assertIn("upload.secret", text)
        self.assertNotIn("hunter2", text)          # 只回字段名，不回显值

    def test_normalize_strips_unknown(self):
        normalized = bc_schedule.normalize(
            {"upload": {"secret": "x", "max_hours": 5}, "extra": 1})
        self.assertNotIn("extra", normalized)
        self.assertNotIn("secret", normalized["upload"])
        self.assertEqual(normalized["upload"]["max_hours"], 5)

    def test_merge_strips_unknown(self):
        merged = bc_schedule.merge(bc_schedule.default_schedule(),
                                   {"upload": {"secret": "x", "start": "02:00"}})
        self.assertNotIn("secret", merged["upload"])
        self.assertEqual(merged["upload"]["start"], "02:00")

    def test_strip_status_fields(self):
        payload = {"schema": 1, "generated_at": "2026-11-24T14:00:00+08:00",
                   "source": "agent", "upload": {"start": "01:00"},
                   "pause_until": None, "paused_forever": False}
        clean = bc_schedule.strip_status_fields(payload)
        self.assertNotIn("schema", clean)
        self.assertNotIn("generated_at", clean)
        self.assertNotIn("source", clean)
        self.assertEqual(clean["upload"], {"start": "01:00"})
        self.assertEqual(bc_schedule.unknown_fields(clean), [])

    def test_validation_messages_do_not_echo_values(self):
        schedule = bc_schedule.default_schedule()
        schedule["upload"]["bwlimit"] = "secret-value"
        schedule["upload"]["days"] = ["monday-secret"]
        problems = "；".join(bc_schedule.validate(schedule))
        self.assertIn("bwlimit", problems)
        self.assertIn("days", problems)
        self.assertNotIn("secret-value", problems)
        self.assertNotIn("monday-secret", problems)


def capturing_logger(name):
    import logging
    from io import StringIO
    stream = StringIO()
    logger = logging.getLogger("backupctl-schedule-capture-%s" % name)
    logger.handlers = []
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.stream = stream
    return logger


class WindowTests(unittest.TestCase):
    def test_default_window(self):
        upload = with_upload()["upload"]
        window = bc_schedule.window_for(dt(hour=3), upload)
        self.assertIsNotNone(window)
        self.assertEqual(window["start"], dt(hour=1))
        self.assertEqual(window["end"], dt(hour=8))
        self.assertEqual(window["date"], "2026-11-24")
        self.assertIsNone(bc_schedule.window_for(dt(hour=12), upload))
        self.assertIsNone(bc_schedule.window_for(dt(hour=0, minute=59), upload))

    def test_window_crosses_midnight(self):
        upload = with_upload(start="23:00", max_hours=7)["upload"]
        window = bc_schedule.window_for(dt(day=24, hour=3), upload)
        self.assertEqual(window["start"], dt(day=23, hour=23))
        self.assertEqual(window["end"], dt(day=24, hour=6))
        self.assertEqual(window["date"], "2026-11-23")

    def test_window_respects_days(self):
        # 11-24 是周二：窗口从周一 23:00 开始，days=[1] 仍算在窗口内
        upload = with_upload(start="23:00", max_hours=7, days=[1])["upload"]
        self.assertIsNotNone(bc_schedule.window_for(dt(day=24, hour=3), upload))
        upload["days"] = [2]
        self.assertIsNone(bc_schedule.window_for(dt(day=24, hour=3), upload))

    def test_paused(self):
        schedule = with_upload()
        now = dt(hour=3)
        self.assertEqual(bc_schedule.paused(schedule, now), (False, None))
        schedule["pause_until"] = iso(now + timedelta(hours=2))
        self.assertTrue(bc_schedule.paused(schedule, now)[0])
        schedule["pause_until"] = iso(now - timedelta(hours=2))
        self.assertFalse(bc_schedule.paused(schedule, now)[0])
        schedule["paused_forever"] = True
        self.assertTrue(bc_schedule.paused(schedule, now)[0])


class MondayHintTests(unittest.TestCase):
    def test_default_does_not_cover(self):
        self.assertFalse(bc_schedule.covers_monday_ten(with_upload()["upload"]))
        self.assertIsNone(bc_schedule.monday_update_hint(with_upload()))

    def test_sunday_late_window_covers(self):
        schedule = with_upload(start="23:00", max_hours=12, days=[7])
        self.assertTrue(bc_schedule.covers_monday_ten(schedule["upload"]))
        hint = bc_schedule.monday_update_hint(schedule)
        self.assertIn("周一 10:00", hint)
        self.assertIn("重启", hint)

    def test_monday_late_window_does_not_cover(self):
        # 周一开始的窗口覆盖的是周二 10:00，不是周一
        upload = with_upload(start="23:00", max_hours=12, days=[1])["upload"]
        self.assertFalse(bc_schedule.covers_monday_ten(upload))

    def test_disabled_upload_never_warns(self):
        upload = with_upload(start="23:00", max_hours=12, days=[7],
                             enabled=False)["upload"]
        self.assertFalse(bc_schedule.covers_monday_ten(upload))


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)
        self.paths = backupctl.AgentPaths(self.layout["backupctl"])
        self.paths.ensure()
        self.cfg = helpers.write_config(self.tmp, self.layout)
        self.now = dt(day=24, hour=14)
        self.store = bc_schedule.ScheduleStore(
            self.cfg, self.paths, now_fn=lambda: self.now)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_ensure_writes_default_only_once(self):
        self.assertTrue(self.store.ensure())
        self.assertFalse(self.store.ensure())
        data = read_json(self.store.path)
        self.assertEqual(data["upload"]["start"], "01:00")
        self.assertEqual(bc_schedule.validate(data), [])

    def test_load_missing_or_broken_returns_none(self):
        self.assertIsNone(self.store.load())
        with open(self.store.path, "w", encoding="utf-8") as fh:
            fh.write("{not json")
        self.assertIsNone(self.store.load())
        with open(self.store.path, "w", encoding="utf-8") as fh:
            json.dump({"upload": {"max_hours": 99}}, fh)
        self.assertIsNone(self.store.load(refresh=True))

    def test_load_normalizes_partial_file(self):
        with open(self.store.path, "w", encoding="utf-8") as fh:
            json.dump({"pack": {"start": "21:00"}}, fh)
        data = self.store.load()
        self.assertEqual(data["pack"]["start"], "21:00")
        self.assertEqual(data["upload"]["start"], "01:00")
        self.assertEqual(data["upload"]["max_hours"], 7)

    def test_load_drops_unknown_fields_and_logs(self):
        """第 2 条：旧文件里有未知字段时丢弃、记一行日志，不阻断调度。"""
        with open(self.store.path, "w", encoding="utf-8") as fh:
            json.dump({"upload": {"start": "02:00", "secret": "hunter2"},
                       "extra": {"x": 1}}, fh)
        logger = capturing_logger("load")
        store = bc_schedule.ScheduleStore(self.cfg, self.paths, logger=logger,
                                          now_fn=lambda: self.now)
        data = store.load()
        self.assertIsNotNone(data)                  # 照常加载，不阻断
        self.assertEqual(data["upload"]["start"], "02:00")
        self.assertNotIn("secret", data["upload"])
        self.assertNotIn("extra", data)
        text = logger.stream.getvalue()
        self.assertIn("未知字段", text)
        self.assertIn("upload.secret", text)
        self.assertIn("extra", text)
        self.assertNotIn("hunter2", text)

    def test_save_backs_up_and_prunes(self):
        self.store.ensure()
        old_text = read_json(self.store.path)
        # 造 31 个旧备份
        base = datetime(2026, 1, 1, 0, 0, 0, tzinfo=TZ)
        for index in range(31):
            name = "schedule.json." + (base + timedelta(seconds=index)).strftime(
                "%Y%m%d-%H%M%S")
            with open(os.path.join(self.paths.backups_dir, name), "w",
                      encoding="utf-8") as fh:
                fh.write("{}")
        schedule = bc_schedule.default_schedule()
        schedule["upload"]["max_hours"] = 5
        backup_id = self.store.save(schedule, reason="test")
        self.assertIsNotNone(backup_id)
        names = sorted(name for name in os.listdir(self.paths.backups_dir)
                       if name.startswith("schedule.json."))
        self.assertEqual(len(names), 30, names)
        # 新备份是改动前的内容
        backup = read_json(os.path.join(self.paths.backups_dir,
                                        "schedule.json." + backup_id))
        self.assertEqual(backup, old_text)
        # 正式文件是新内容
        self.assertEqual(read_json(self.store.path)["upload"]["max_hours"], 5)

    def test_save_backup_filters_unknown_fields(self):
        """建议改 4：旧计划里的未知字段不再原样复制进备份。"""
        with open(self.store.path, "w", encoding="utf-8") as fh:
            json.dump({"upload": {"start": "02:00", "secret": "hunter2"},
                       "junk": {"a": 1}}, fh)
        schedule = bc_schedule.default_schedule()
        schedule["upload"]["max_hours"] = 5
        backup_id = self.store.save(schedule, reason="test")
        backup = read_json(os.path.join(self.paths.backups_dir,
                                        "schedule.json." + backup_id))
        self.assertNotIn("secret", backup["upload"])
        self.assertNotIn("junk", backup)
        self.assertEqual(backup["upload"]["start"], "02:00")

    def test_save_rejects_invalid(self):
        self.store.ensure()
        schedule = bc_schedule.default_schedule()
        schedule["upload"]["max_hours"] = 99
        with self.assertRaises(ValueError):
            self.store.save(schedule)

    def test_status_payload_shape(self):
        payload = bc_schedule.status_payload(bc_schedule.default_schedule(), self.now)
        for key in ("upload", "pack", "inc", "remote_list", "spotcheck",
                    "pause_until", "paused_forever", "schema", "generated_at", "source"):
            self.assertIn(key, payload)


class SetScheduleThroughAgentTests(unittest.TestCase):
    """请求 → 计划文件 → status 副本 → 审计。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)
        self.agent, self.runner, self.paths = helpers.make_agent(
            self.layout, now=dt(day=24, hour=14), phase=3,
            scheduling_enabled=True, notify=False)
        self.assertEqual(self.agent.run_once(skip_tree=True, notify=False), [])
        self.counter = 0

    def tearDown(self):
        self.agent.stop_event.set()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def send(self, action, params=None):
        self.counter += 1
        request_id = "20261124-1400%02d-%08x" % (self.counter % 60, self.counter)
        helpers.write_request(self.paths.requests_dir, request_id, action,
                              params if params is not None else {})
        self.agent.request_processor.scan_once()
        path = os.path.join(self.paths.done_dir, request_id + ".result.json")
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def test_root_schedule_created(self):
        data = read_json(os.path.join(self.paths.root, "schedule.json"))
        self.assertEqual(data["upload"]["start"], "01:00")
        status = read_json(os.path.join(self.paths.status_dir, "schedule.json"))
        self.assertEqual(status["source"], "agent")
        self.assertEqual(status["pack"]["start"], "20:00")

    def test_set_schedule_partial_merge(self):
        receipt = self.send("set_schedule", {"schedule": {
            "upload": {"start": "02:00", "max_hours": 5}}})
        self.assertEqual(receipt["status"], "done", receipt)
        data = read_json(os.path.join(self.paths.root, "schedule.json"))
        self.assertEqual(data["upload"]["start"], "02:00")
        self.assertEqual(data["upload"]["max_hours"], 5)
        self.assertEqual(data["upload"]["bwlimit"], "")   # 没给的保留原值
        self.assertEqual(data["pack"]["start"], "20:00")
        # status 副本立刻跟上
        status = read_json(os.path.join(self.paths.status_dir, "schedule.json"))
        self.assertEqual(status["upload"]["start"], "02:00")
        self.assertIn("generated_at", status)
        # 备份 + 审计
        names = os.listdir(self.paths.backups_dir)
        self.assertTrue(any(name.startswith("schedule.json.") for name in names))
        with open(self.paths.audit_log, "r", encoding="utf-8") as fh:
            audit = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(audit[-1]["action"], "set_schedule")
        self.assertEqual(audit[-1]["status"], "done")

    def test_set_schedule_monday_hint(self):
        receipt = self.send("set_schedule", {"schedule": {
            "upload": {"start": "23:00", "max_hours": 12, "days": [7]}}})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("周一 10:00", receipt["message"])
        self.assertIn("周一 10:00", receipt["warning"])

    def test_set_schedule_invalid_keeps_file(self):
        path = os.path.join(self.paths.root, "schedule.json")
        with open(path, "rb") as fh:
            before = fh.read()
        receipt = self.send("set_schedule", {"schedule": {
            "upload": {"max_hours": 20}}})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertTrue(receipt["problems"])
        with open(path, "rb") as fh:
            self.assertEqual(fh.read(), before)

    def test_set_schedule_overlap_rejected(self):
        receipt = self.send("set_schedule", {"schedule": {
            "pack": {"start": "03:00"}}})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("重叠", receipt["message"])

    def test_set_schedule_accepts_status_roundtrip(self):
        """网页把 status/schedule.json 整份复制回来提交（带 generated_at/source/schema）。

        这是前端 bkCollectSchedule 的实际做法：确认这些 status 专有字段会被剔除，
        不会因此被拒，也不会写进计划。
        """
        status = read_json(os.path.join(self.paths.status_dir, "schedule.json"))
        self.assertIn("generated_at", status)
        status["upload"]["start"] = "02:00"
        receipt = self.send("set_schedule", {"schedule": status})
        self.assertEqual(receipt["status"], "done", receipt)
        data = read_json(os.path.join(self.paths.root, "schedule.json"))
        self.assertEqual(data["upload"]["start"], "02:00")
        self.assertNotIn("generated_at", data)
        self.assertNotIn("source", data)

    def test_set_schedule_rejects_unknown_top_field(self):
        """第 2 条：未知字段 → rejected，回执只报字段名。"""
        path = os.path.join(self.paths.root, "schedule.json")
        with open(path, "rb") as fh:
            before = fh.read()
        receipt = self.send("set_schedule", {"schedule": {
            "debug": True, "upload": {"start": "02:00"}}})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("debug", receipt["message"])
        self.assertIn("不认识的字段", receipt["message"])
        with open(path, "rb") as fh:
            self.assertEqual(fh.read(), before)       # 文件没动
        self.assertNotIn("02:00", read_json(path)["upload"]["start"])

    def test_set_schedule_rejects_nested_unknown_without_echo(self):
        receipt = self.send("set_schedule", {"schedule": {
            "upload": {"secret": "hunter2"}}})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("upload.secret", receipt["message"])
        self.assertNotIn("hunter2", json.dumps(receipt, ensure_ascii=False))
        data = read_json(os.path.join(self.paths.root, "schedule.json"))
        self.assertNotIn("secret", data["upload"])

    def test_pause_and_resume(self):
        until = dt(day=25, hour=0)
        receipt = self.send("pause", {"until": iso(until)})
        self.assertEqual(receipt["status"], "done", receipt)
        self.assertIn("已暂停到", receipt["message"])
        data = read_json(os.path.join(self.paths.root, "schedule.json"))
        self.assertEqual(data["pause_until"], iso(until))
        self.assertFalse(data["paused_forever"])
        receipt = self.send("resume", {})
        self.assertEqual(receipt["status"], "done", receipt)
        data = read_json(os.path.join(self.paths.root, "schedule.json"))
        self.assertIsNone(data["pause_until"])
        self.assertFalse(data["paused_forever"])

    def test_pause_forever_and_past_rejected(self):
        receipt = self.send("pause", {"until": None})
        self.assertEqual(receipt["status"], "done", receipt)
        data = read_json(os.path.join(self.paths.root, "schedule.json"))
        self.assertTrue(data["paused_forever"])
        receipt = self.send("pause", {"until": iso(dt(day=23))})
        self.assertEqual(receipt["status"], "rejected", receipt)
        self.assertIn("将来", receipt["message"])

    def test_m3_param_validation(self):
        cases = [
            ("set_schedule", {"schedule": []}),
            ("pause", {}),
            ("resume", {"until": None}),
            ("run_upload_now", {"max_hours": 13}),
            ("run_upload_now", {"bwlimit": "5MB"}),
            ("run_pack_now", {"package": "BAD NAME"}),
        ]
        for action, params in cases:
            receipt = self.send(action, params)
            self.assertEqual(receipt["status"], "rejected", (action, receipt))

    def test_actions_rejected_at_phase2(self):
        agent, _runner, _paths = helpers.make_agent(
            self.layout, now=dt(day=24, hour=14), phase=2)
        self.counter += 1
        request_id = "20261124-1419%02d-%08x" % (self.counter % 60, self.counter)
        helpers.write_request(self.paths.requests_dir, request_id, "set_schedule",
                              {"schedule": {"upload": {"max_hours": 5}}})
        agent.request_processor.scan_once()
        with open(os.path.join(self.paths.done_dir,
                               request_id + ".result.json"),
                  "r", encoding="utf-8") as fh:
            receipt = json.load(fh)
        self.assertEqual(receipt["status"], "rejected")
        self.assertIn("未启用", receipt["message"])


if __name__ == "__main__":
    unittest.main()
