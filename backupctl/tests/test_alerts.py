import datetime as dt
import os
import shutil
import tempfile
import unittest

import helpers

import bc_alerts
from bc_config import Config
from bc_notify import Notifier
from bc_util import iso, read_json


class AlertEngineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.runner = helpers.FakeRunner()
        cfg = Config({"notify": {"task_id": 21}})
        self.notify_state = os.path.join(self.tmp, "notify_state.json")
        self.alerts_state = os.path.join(self.tmp, "alerts_state.json")
        self.queue_path = os.path.join(self.tmp, "notify_queue.txt")
        self.now = [helpers.FIXED_NOW]
        self.notifier = Notifier(
            cfg, self.runner, self.notify_state, queue_path=self.queue_path,
            now_fn=lambda: self.now[0])
        self.engine = bc_alerts.AlertEngine(
            self.alerts_state, self.notifier, now_fn=lambda: self.now[0])

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _def(self, code, level, obj=None, title=None):
        return bc_alerts._def(code, level, title or ("%s 告警" % code),
                              detail="细节", advice="建议", link_tab="overview", obj=obj)

    def queue_lines(self):
        try:
            with open(self.queue_path, "r", encoding="utf-8") as fh:
                return [line for line in fh.read().splitlines() if line]
        except OSError:
            return []

    def advance(self, seconds=61):
        self.now[0] = self.now[0] + dt.timedelta(seconds=seconds)

    # --- 通知改道后的行为 ----------------------------------------------
    def test_new_red_notifies_once(self):
        active = self.engine.evaluate([self._def("disk_low", "red")])
        self.assertEqual(len(active), 1)
        self.assertEqual(len(self.runner.notifications), 1)  # 触发一次 DSM 任务
        lines = self.queue_lines()
        self.assertEqual(len(lines), 1)
        self.assertIn("[红]", lines[0])
        self.assertIn("disk_low", lines[0])
        self.assertIn("细节", lines[0])
        self.engine.evaluate([self._def("disk_low", "red")])
        self.assertEqual(len(self.runner.notifications), 1)
        self.assertEqual(len(self.queue_lines()), 1)
        self.assertEqual(active[0]["first_seen"], iso(helpers.FIXED_NOW))
        self.assertEqual(active[0]["level"], "red")

    def test_new_yellow_notifies(self):
        self.engine.evaluate([self._def("uncovered", "yellow")])
        self.assertEqual(len(self.runner.notifications), 1)
        self.assertIn("[黄]", self.queue_lines()[0])

    def test_escalation_to_red_queues_within_one_minute(self):
        self.engine.evaluate([self._def("disk_low", "yellow")])
        self.engine.evaluate([self._def("disk_low", "red")])
        # 同一分钟内的第二条只进队列，不重复触发任务
        self.assertEqual(len(self.runner.notifications), 1)
        lines = self.queue_lines()
        self.assertEqual(len(lines), 2)
        self.assertIn("[黄]", lines[0])
        self.assertIn("[红]", lines[1])
        # 冷却结束后由 flush_due 补触发
        self.advance()
        self.assertTrue(self.notifier.flush_due()[0])
        self.assertEqual(len(self.runner.notifications), 2)

    def test_ack_mutes_but_shows(self):
        muted_until = self.engine.ack("disk_low", 24)
        active = self.engine.evaluate([self._def("disk_low", "red")])
        self.assertEqual(len(self.runner.notifications), 0)
        self.assertEqual(self.queue_lines(), [])
        self.assertEqual(active[0]["muted_until"], muted_until)
        self.assertTrue(active[0]["first_seen"])

    def test_ack_unknown_alert_before_it_appears(self):
        self.engine.ack("future_alert", 1)
        self.engine.evaluate([self._def("future_alert", "red")])
        self.assertEqual(len(self.runner.notifications), 0)

    def test_red_recovery_notifies(self):
        self.engine.evaluate([self._def("disk_low", "red")])
        # 恢复要连续缺失够 resolve_seconds（默认 180 秒）才算，防止抖动来回报
        self.engine.evaluate([])
        self.advance(61)
        self.engine.evaluate([])
        self.assertFalse(any("已恢复" in line for line in self.queue_lines()))
        self.advance(120)
        self.engine.evaluate([])
        lines = self.queue_lines()
        self.assertTrue(any("已恢复" in line for line in lines))
        state = read_json(self.alerts_state)
        self.assertIsNotNone(state["alerts"]["disk_low"]["resolved_at"])

    def test_yellow_recovery_silent(self):
        self.engine.evaluate([self._def("uncovered", "yellow")])
        count = len(self.queue_lines())
        self.engine.evaluate([])
        self.advance(200)
        self.engine.evaluate([])
        self.assertEqual(len(self.queue_lines()), count)

    def test_reappear_after_recovery_notifies_again(self):
        """真恢复以后又出现：renotify_seconds（默认 6 小时）内不再打扰。"""
        self.engine.evaluate([self._def("disk_low", "red")])
        self.advance(61)
        self.engine.evaluate([])                       # 开始计时缺失
        self.advance(181)
        self.engine.evaluate([])                       # 缺失够 180 秒，算恢复
        count = len(self.queue_lines())
        state = read_json(self.alerts_state)
        self.assertIsNotNone(state["alerts"]["disk_low"]["resolved_at"])
        self.advance(61)
        self.engine.evaluate([self._def("disk_low", "red")])   # 一分钟后抖动回来
        self.assertEqual(len(self.queue_lines()), count)        # 不再通知
        self.advance(6 * 3600 + 60)
        self.engine.evaluate([self._def("disk_low", "red")])   # 6 小时后还在：算新告警
        self.assertEqual(len(self.queue_lines()), count + 1)

    def test_flapping_short_gap_does_not_renotify(self):
        """11-26 夜里的问题：告警消失一轮又出现，旧逻辑每次都当新告警再通知一次。"""
        self.engine.evaluate([self._def("upload_stuck", "red", obj="full-data-04")])
        base = len(self.queue_lines())
        for _ in range(5):
            self.engine.evaluate([])                  # 缺失 30 秒
            self.advance(30)
            self.engine.evaluate([self._def("upload_stuck", "red", obj="full-data-04")])
            self.advance(30)
        self.assertEqual(len(self.queue_lines()), base)

    def test_escalation_still_notifies(self):
        self.engine.evaluate([self._def("disk_low", "yellow")])
        self.advance(61)
        self.engine.evaluate([self._def("disk_low", "red")])
        self.assertTrue(any("[红]" in line for line in self.queue_lines()))

    def test_hourly_cap(self):
        engine = bc_alerts.AlertEngine(
            os.path.join(self.tmp, "alerts_cap.json"), self.notifier,
            now_fn=lambda: self.now[0], max_per_hour=3)
        for index in range(6):
            engine.evaluate([self._def("code_%d" % index, "red")])
            self.advance(2)
        # 上限按"通知条数"算（触发 DSM 任务另有 60 秒冷却，不在这里数）
        self.assertEqual(len(self.queue_lines()), 3)
        state = read_json(os.path.join(self.tmp, "alerts_cap.json"))
        self.assertTrue(any(entry.get("notify_suppressed")
                            for entry in state["alerts"].values()))

    def test_smart_increased_is_immediate(self):
        """硬约束：SMART 关键属性增加要立刻提醒，不受确认期影响。"""
        engine = bc_alerts.AlertEngine(
            os.path.join(self.tmp, "alerts_confirm.json"), self.notifier,
            now_fn=lambda: self.now[0], confirm_seconds=600)
        engine.evaluate([self._def("smart_increased", "red", obj="/dev/sata1")])
        self.assertTrue(any("SMART" in line or "smart" in line
                            for line in self.queue_lines()))
        before = len(self.queue_lines())
        engine.evaluate([self._def("disk_low", "red")])   # 普通告警要等确认期
        self.assertEqual(len(self.queue_lines()), before)


    def test_digest(self):
        self.engine.evaluate([self._def("disk_low", "red")])
        self.assertTrue(self.engine.digest())
        self.assertTrue(any("每日汇总" in line for line in self.queue_lines()))

    def test_digest_skips_muted(self):
        self.engine.evaluate([self._def("disk_low", "red")])
        self.engine.ack("disk_low", 24)
        count = len(self.queue_lines())
        self.assertFalse(self.engine.digest())
        self.assertEqual(len(self.queue_lines()), count)

    def test_state_persists_across_engine_instances(self):
        self.engine.evaluate([self._def("disk_low", "red")])
        engine2 = bc_alerts.AlertEngine(
            self.alerts_state, self.notifier, now_fn=lambda: self.now[0])
        active = engine2.evaluate([self._def("disk_low", "red")])
        self.assertEqual(len(self.queue_lines()), 1)
        self.assertEqual(active[0]["first_seen"], iso(helpers.FIXED_NOW))

    def test_trigger_command_contains_task_id(self):
        self.notifier.send("测试通知", "正文")
        self.assertEqual(len(self.runner.notifications), 1)
        args = self.runner.notifications[0]
        self.assertEqual(os.path.basename(args[0]), "synowebapi")
        self.assertIn("api=SYNO.Core.TaskScheduler", args)
        self.assertIn("method=run", args)
        self.assertIn('tasks=[{"id":21,"real_owner":"root"}]', args)

    def test_trigger_failure_recorded_and_retried_once(self):
        self.runner.notify_ok = False
        ok, error = self.notifier.send("测试通知")
        self.assertFalse(ok)
        self.assertTrue(error)
        state = read_json(self.notify_state)
        self.assertEqual(state["last_error"], error)
        self.assertIsNone(state.get("last_sent_at"))
        # 冷却期内不重试
        self.assertTrue(self.notifier.flush_due()[0])  # 排队中，未触发
        self.assertEqual(len(self.runner.notifications), 1)
        self.advance()
        self.runner.notify_ok = True
        ok, _error = self.notifier.flush_due()
        self.assertTrue(ok)
        self.assertEqual(len(self.runner.notifications), 2)
        state = read_json(self.notify_state)
        self.assertIsNone(state.get("last_error"))
        self.assertIsNotNone(state.get("last_sent_at"))

    def test_queue_capped_at_4kb(self):
        for index in range(20):
            self.notifier.send("标题 %d" % index, "正文" * 200)
        size = os.path.getsize(self.queue_path)
        self.assertLessEqual(size, 4096)
        self.assertGreater(size, 0)

    def test_empty_queue_does_not_trigger(self):
        self.assertTrue(self.notifier.flush_due()[0])
        self.assertEqual(self.runner.notifications, [])


class AlertDefTests(unittest.TestCase):
    def base_metrics(self, packages, runs=None):
        cfg = Config({"thresholds": {"disk_avail_yellow_gib": 300,
                                     "disk_avail_red_gib": 100}})
        return {
            "cfg": cfg,
            "now": helpers.FIXED_NOW,
            "runs": runs or [],
            "running": None,
            "packages": packages,
            "tree": {"uncovered": []},
            "storage": {"volume": {"avail": 3000 * 1024 ** 3, "error": None},
                        "staging": {"outbox_packages": [], "outbox_total": 0},
                        "next_pack": None},
            "health": {"smart": [], "tailscale": {"iface_up": True,
                                                  "backend_state": "Running"},
                       "containers": []},
            "cookie_check": {"at": iso(helpers.FIXED_NOW), "ok": True, "detail": ""},
            "schedule": {"pack": {"max_pending": 2}},
            "status_alerts": [],
            "excluded_paths": [],
        }

    def failed_pack_run(self, detail="error: source path does not exist: photo/x"):
        return {
            "id": "pack-20261122-2000", "kind": "pack",
            "started_at": "2026-11-22T20:00:01+08:00",
            "ended_at": "2026-11-22T20:00:05+08:00", "result": "failed",
            "exit_code": 2, "detail": detail, "packages": ["full-photo-04"],
        }

    def codes(self, packages, detail=None):
        m = self.base_metrics(packages, [self.failed_pack_run(detail or
                                                              "error: source path does not exist: photo/x")])
        return {item["code"] for item in bc_alerts.build_alert_defs(m)}

    def test_build_defs_from_metrics(self):
        cfg = Config({"thresholds": {"disk_avail_yellow_gib": 300,
                                     "disk_avail_red_gib": 100}})
        runs = [
            {"id": "upload-20261122-0100", "kind": "upload",
             "started_at": "2026-11-22T01:00:01+08:00",
             "ended_at": "2026-11-22T06:52:28+08:00", "result": "failed",
             "exit_code": 1, "detail": "boom", "avg_bytes_per_s": 1,
             "packages": ["full-data-02"]},
            self.failed_pack_run(),
        ]
        packages = [{"name": "full-photo-04", "state": "path_missing",
                     "missing_entries": ["photo/x"]}]
        tree = {"uncovered": [{"path": "ideas", "bytes": 1, "files": 1, "kind": "share"}]}
        m = self.base_metrics(packages, runs)
        m.update({
            "tree": tree,
            "storage": {"volume": {"avail": 50 * 1024 ** 3, "error": None},
                        "staging": {"outbox_packages": [], "outbox_total": 0},
                        "next_pack": None},
            "status_alerts": [{"code": "pending_too_old", "message": "最早的待传包太旧"}],
        })
        defs = bc_alerts.build_alert_defs(m)
        codes = {item["code"] for item in defs}
        self.assertIn("upload_failed", codes)
        self.assertIn("pack_failed", codes)
        self.assertIn("batch_path_missing", codes)
        self.assertIn("disk_low", codes)
        self.assertIn("uncovered", codes)
        self.assertIn("dsm_status_alert", codes)
        disk = [item for item in defs if item["code"] == "disk_low"][0]
        self.assertEqual(disk["level"], "red")
        missing = [item for item in defs if item["code"] == "batch_path_missing"][0]
        self.assertEqual(missing["id"], "batch_path_missing:full-photo-04")

    def test_pack_failed_kept_while_paths_missing(self):
        packages = [{"name": "full-photo-04", "state": "path_missing",
                     "missing_entries": ["photo/x"]}]
        self.assertIn("pack_failed", self.codes(packages))

    def test_pack_failed_clears_when_paths_restored(self):
        packages = [{"name": "full-photo-04", "state": "to_pack",
                     "missing_entries": []}]
        self.assertNotIn("pack_failed", self.codes(packages))

    def test_pack_failed_clears_when_packed(self):
        for state in ("in_outbox", "packing", "uploading", "uploaded"):
            packages = [{"name": "full-photo-04", "state": state,
                         "missing_entries": []}]
            self.assertNotIn("pack_failed", self.codes(packages), state)
        # 已上传的包即使 missing_entries 照算，也不再报 pack_failed
        packages = [{"name": "full-photo-04", "state": "uploaded",
                     "missing_entries": ["photo/x"]}]
        self.assertNotIn("pack_failed", self.codes(packages))

    def test_pack_failed_kept_for_non_path_failure(self):
        packages = [{"name": "full-photo-04", "state": "to_pack",
                     "missing_entries": []}]
        self.assertIn("pack_failed",
                      self.codes(packages, detail="7z: data error"))

    def test_pack_failed_kept_when_package_unknown(self):
        self.assertIn("pack_failed", self.codes([]))

    def test_uploaded_package_missing_is_ignored(self):
        m = self.base_metrics([{"name": "full-photo-01", "state": "uploaded",
                                "missing_entries": ["photo/x"]}])
        defs = bc_alerts.build_alert_defs(m)
        self.assertNotIn("batch_path_missing", {item["code"] for item in defs})

    def test_container_down_detected_when_missing(self):
        m = self.base_metrics([])
        m["docker"] = {"containers": [], "services": {}, "error": None}
        defs = bc_alerts.build_alert_defs(m)
        down = [item for item in defs if item["code"] == "container_down"]
        self.assertEqual({item["id"] for item in down},
                         {"container_down:openlist", "container_down:downlink"})
        levels = {item["id"]: item["level"] for item in defs}
        self.assertEqual(levels["container_down:openlist"], "red")
        self.assertEqual(levels["container_down:downlink"], "yellow")


if __name__ == "__main__":
    unittest.main()
