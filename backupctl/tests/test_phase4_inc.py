"""四期：月度增量（bc_inc）、按计划打增量、增量告警、runs 的 kind=inc。"""
import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta

import helpers

import bc_inc
import bc_logs
import bc_schedule
import schema
from bc_util import TZ, iso, read_json
from test_m3_jobs import M3JobsBase

# fixtures/state/packer.json 里的 inc_since（2026-11-02 左右）
INC_SINCE = 1793666133.871785
GIB = 1024 ** 3

DEC_2000 = datetime(2026, 12, 1, 20, 0, 30, tzinfo=TZ)     # 周二，增量时间
DEC_1900 = datetime(2026, 12, 1, 19, 0, 0, tzinfo=TZ)
NOV_2000 = datetime(2026, 11, 24, 20, 0, 30, tzinfo=TZ)
DEC_0200 = datetime(2026, 12, 2, 1, 0, 0, tzinfo=TZ)


def make_estimate(now, **overrides):
    payload = {
        "schema": 1,
        "generated_at": iso(now),
        "inc_since": INC_SINCE,
        "inc_since_at": bc_inc.since_iso(INC_SINCE),
        "bytes": 10 * GIB,
        "files": 12,
        "scan_seconds": 3,
        "source": "tree",
        "truncated": False,
        "error": None,
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------
# 纯函数：估算、时机、包判定
# ---------------------------------------------------------------------------


class IncModuleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_read_inc_since(self):
        state = os.path.join(self.tmp, "state")
        os.makedirs(state)
        self.assertIsNone(bc_inc.read_inc_since(state))
        with open(os.path.join(state, "packer.json"), "w", encoding="utf-8") as fh:
            json.dump({"inc_since": 123.5}, fh)
        self.assertEqual(bc_inc.read_inc_since(state), 123.5)
        for bad in ("x", True, None, -1, 0):
            with open(os.path.join(state, "packer.json"), "w", encoding="utf-8") as fh:
                json.dump({"inc_since": bad}, fh)
            self.assertIsNone(bc_inc.read_inc_since(state), bad)
        with open(os.path.join(state, "packer.json"), "w", encoding="utf-8") as fh:
            fh.write("{broken")
        self.assertIsNone(bc_inc.read_inc_since(state))

    def test_since_iso(self):
        self.assertIsNone(bc_inc.since_iso(None))
        self.assertTrue(bc_inc.since_iso(INC_SINCE).endswith("+08:00"))

    def test_estimator_filters_by_time_and_share(self):
        est = bc_inc.Estimator(100, ["photo", "Document"])
        est.add("photo", 99, 1000)          # 早于 inc_since
        est.add("photo", 100, 2000)         # 正好等于
        est.add("Document", 200, 3000)
        est.add("ideas", 300, 9000)        # 没挂进 packer
        self.assertEqual((est.bytes, est.files), (5000, 2))
        any_share = bc_inc.Estimator(100)
        any_share.add("ideas", 300, 9000)
        self.assertEqual(any_share.bytes, 9000)

    def test_scan_walks_shares_and_skips_metadata(self):
        volume = os.path.join(self.tmp, "volume")
        os.makedirs(os.path.join(volume, "photo", "@eaDir"))
        os.makedirs(os.path.join(volume, "photo", "sub"))
        os.makedirs(os.path.join(volume, "文档"))
        for path, size in ((os.path.join(volume, "photo", "a.jpg"), 10),
                           (os.path.join(volume, "photo", "sub", "b.jpg"), 20),
                           (os.path.join(volume, "photo", "@eaDir", "t.jpg"), 500),
                           (os.path.join(volume, "文档", "c.txt"), 30)):
            with open(path, "wb") as fh:
                fh.write(b"x" * size)

        class Cfg:
            volume_dir = volume

        payload = bc_inc.scan(Cfg(), ["photo"], 0, nice=False,
                              now_fn=lambda: DEC_2000)
        self.assertEqual(payload["bytes"], 30)       # 只算 photo，跳过 @eaDir
        self.assertEqual(payload["files"], 2)
        self.assertEqual(payload["source"], "scan")
        self.assertFalse(payload["truncated"])
        # 未来的 inc_since：什么都不算
        empty = bc_inc.scan(Cfg(), ["photo"], 2 ** 40, nice=False)
        self.assertEqual((empty["bytes"], empty["files"]), (0, 0))

    def test_scan_timeout_marks_truncated(self):
        volume = os.path.join(self.tmp, "volume")
        share = os.path.join(volume, "big")
        os.makedirs(share)
        for index in range(600):
            with open(os.path.join(share, "f%04d" % index), "wb") as fh:
                fh.write(b"x")
        class Cfg:
            volume_dir = volume

        payload = bc_inc.scan(Cfg(), ["big"], 0, deadline_seconds=0, nice=False)
        self.assertTrue(payload["truncated"])
        self.assertTrue(payload["error"])

    def test_estimate_matching_and_freshness(self):
        now = DEC_2000
        estimate = make_estimate(now)
        self.assertTrue(bc_inc.estimate_matches(estimate, INC_SINCE))
        self.assertFalse(bc_inc.estimate_matches(estimate, INC_SINCE + 5))
        self.assertFalse(bc_inc.estimate_matches(None, INC_SINCE))
        self.assertTrue(bc_inc.estimate_fresh(estimate, INC_SINCE, now, 24))
        stale = make_estimate(now - timedelta(hours=30))
        self.assertFalse(bc_inc.estimate_fresh(stale, INC_SINCE, now, 24))
        self.assertFalse(bc_inc.estimate_fresh(
            make_estimate(now, truncated=True), INC_SINCE, now, 24))
        self.assertFalse(bc_inc.estimate_fresh(
            make_estimate(now, error="boom"), INC_SINCE, now, 24))
        self.assertFalse(bc_inc.estimate_fresh(estimate, None, now, 24))

    def test_due_and_late_window(self):
        plan = {"enabled": True, "day_of_month": 1, "start": "20:00"}
        self.assertEqual(bc_inc.this_month_due(plan, DEC_1900), DEC_2000.replace(
            hour=20, minute=0, second=0))
        self.assertFalse(bc_inc.is_due(plan, DEC_1900, 4))
        self.assertTrue(bc_inc.is_due(plan, DEC_2000, 4))
        late = datetime(2026, 12, 1, 23, 59, tzinfo=TZ)
        self.assertTrue(bc_inc.is_due(plan, late, 4))
        past = datetime(2026, 12, 2, 0, 30, tzinfo=TZ)
        self.assertFalse(bc_inc.is_due(plan, past, 4))
        # 过了补打期限：due_at 指向下个月（网页显示"下次增量"）
        self.assertEqual(bc_inc.due_at(plan, past, 4).strftime("%Y-%m-%d"),
                         "2027-01-01")
        # 还没到点：due_at 就是本月
        self.assertEqual(bc_inc.due_at(plan, DEC_1900, 4).strftime("%Y-%m-%d"),
                         "2026-12-01")

    def test_day_of_month_clamped_to_month_length(self):
        plan = {"enabled": True, "day_of_month": 31, "start": "20:00"}
        now = datetime(2026, 11, 1, 0, 0, tzinfo=TZ)     # 11 月只有 30 天
        due = bc_inc.this_month_due(plan, now)
        self.assertEqual(due.day, 30)
        self.assertEqual(bc_inc.attempt_key(due), "2026-11")

    def test_blocking_full_packages(self):
        base = lambda name, state, kind="full": {"name": name, "state": state, "kind": kind}
        packages = [base("full-1", "uploaded"), base("full-2", "skipped"),
                    base("full-3", "in_outbox"), base("full-4", "uploading"),
                    base("inc-1", "to_pack", "inc")]
        self.assertEqual(bc_inc.blocking_full_packages(packages), [])
        for state in ("to_pack", "failed", "path_missing", "packing"):
            packages.append(base("full-5", state))
            self.assertEqual(bc_inc.blocking_full_packages(packages), ["full-5"], state)
            packages.pop()

    def test_pending_inc_and_first_inc(self):
        packages = [{"name": "inc-202611", "kind": "inc", "state": "in_outbox"},
                    {"name": "inc-202610", "kind": "inc", "state": "uploaded"}]
        self.assertEqual(bc_inc.pending_inc_packages(packages), ["inc-202611"])
        self.assertTrue(bc_inc.first_inc({}))
        self.assertTrue(bc_inc.first_inc({"full-photo-01": {}}))
        self.assertFalse(bc_inc.first_inc({"inc-202611": {}}))

    def test_last_inc_and_days(self):
        packages = [
            {"name": "inc-202609", "kind": "inc", "state": "uploaded",
             "uploaded_at": "2026-09-05T02:00:00+08:00"},
            {"name": "inc-202610", "kind": "inc", "state": "uploaded",
             "uploaded_at": "2026-10-06T02:00:00+08:00"},
            {"name": "full-1", "kind": "full", "state": "uploaded",
             "uploaded_at": "2026-11-20T02:00:00+08:00"},
        ]
        last = bc_inc.last_inc(packages, {})
        self.assertEqual(last["package"], "inc-202610")
        self.assertEqual(bc_inc.days_since_last(last, DEC_2000), 56)
        self.assertEqual(bc_inc.days_since_last(None, DEC_2000,
                                                "2026-11-21T02:00:00+08:00"), 10)
        self.assertIsNone(bc_inc.days_since_last(None, DEC_2000))
        # 没有包记录时退回打包日志里的 run
        runs = [{"kind": "inc", "kind_of_pack": "inc", "result": "completed",
                 "ended_at": "2026-11-25T03:00:00+08:00", "packages": ["inc-202611"]}]
        self.assertEqual(bc_inc.last_inc([], {}, runs)["package"], "inc-202611")


# ---------------------------------------------------------------------------
# 按计划打增量（假 launcher，不起真进程）
# ---------------------------------------------------------------------------


class IncScheduleTests(M3JobsBase):
    def ready(self, now=DEC_2000, estimate=None, clear_queue=True, **overrides):
        """造一个"全量都传完了、增量到时间了"的假 NAS。"""
        agent, runner, paths = self.make(
            now, outbox=overrides.pop("outbox", None),
            schedule=overrides.pop("schedule", None),
            config_overrides=overrides.pop("config_overrides", None),
            runner=overrides.pop("runner", None))
        if clear_queue:
            self.clear_full_queue()
        if estimate is not None:
            self.write_estimate(estimate)
        agent.refresh_packages()
        agent.refresh_storage()
        return agent, runner, paths

    def clear_full_queue(self):
        batches = read_json(os.path.join(self.layout["packer"], "batches.json"))
        path = os.path.join(self.paths.state_dir, "skipped.json")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"packages": list(batches["full"])}, fh)

    def write_estimate(self, payload):
        path = os.path.join(self.paths.state_dir, bc_inc.ESTIMATE_FILE)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)

    def test_inc_starts_at_schedule(self):
        agent, _runner, _paths = self.ready(estimate=make_estimate(DEC_2000))
        started = agent.maybe_start_jobs(DEC_2000)
        self.assertEqual(started, ["inc"])
        self.assertEqual(len(self.launcher.starts), 1)
        start = self.launcher.starts[0]
        self.assertEqual(start["args"],
                         ["sh", os.path.join(self.paths.root, "agent", "job_wrapper.sh"),
                          "pack", "--allow-pending", "inc"])
        self.assertEqual(start["cwd"], self.layout["nasbackup"])
        state = self.jobs_state()
        self.assertEqual(state["pending_confirm"]["kind"], "pack")
        self.assertEqual(state["pending_confirm"]["attempt_kind"], "inc")
        self.assertEqual(state["pending_confirm"]["key"], "2026-12")
        self.assertIsNone(state["attempts"].get("inc"))
        # 确认启动后才记 attempt（每月一次），audit 是 run_inc
        self.confirm(agent, kind="pack", now=DEC_2000)
        state = self.jobs_state()
        self.assertEqual(state["attempts"]["inc"]["date"], "2026-12")
        actions = [item["action"] for item in self.audit()]
        self.assertIn("run_inc", actions)
        # 同一个月不再打
        for _ in range(3):
            self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_inc_not_before_time(self):
        agent, _runner, _paths = self.ready(now=DEC_1900,
                                            estimate=make_estimate(DEC_1900))
        self.assertEqual(agent.maybe_start_jobs(DEC_1900), [])

    def test_inc_waits_for_full_queue(self):
        agent, _runner, _paths = self.ready(estimate=make_estimate(DEC_2000),
                                            clear_queue=False)
        # 全量队列没清空：增量不打，但打包照常（先清全量）
        started = agent.maybe_start_jobs(DEC_2000)
        self.assertNotIn("inc", started)
        self.assertEqual([start for start in self.launcher.starts
                          if "inc" in start["args"]], [])
        agent.refresh_overview(notify=False)
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        schema.overview(overview)
        inc = overview["inc"]
        self.assertFalse(inc["full_queue_clear"])
        self.assertTrue(inc["blocking_packages"])
        self.assertIn("全量队列", inc["blocked_reason"])
        self.assertEqual(self.jobs_state().get("attempts", {}).get("inc"), None)

    def test_inc_disabled_by_config(self):
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000),
            config_overrides={"inc": {"enabled": False}})
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(self.launcher.starts, [])
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        self.assertFalse(overview["inc"]["enabled"])

    def test_inc_disabled_by_schedule(self):
        schedule = bc_schedule.default_schedule()
        schedule["inc"]["enabled"] = False
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000), schedule=schedule)
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(self.launcher.starts, [])

    def test_inc_past_late_window_skips_month(self):
        now = DEC_0200          # 12-01 20:00 + 4 小时之后
        agent, _runner, _paths = self.ready(now=now, estimate=make_estimate(now))
        self.assertEqual(agent.maybe_start_jobs(now), [])
        self.assertEqual(self.launcher.starts, [])
        # 过了补打期限只记日志、不写 jobs.json（写失败会拖累打包/上传），也不打增量
        self.assertIsNone(self.jobs_state().get("attempts", {}).get("inc"))
        self.assertEqual(agent._inc_context(now)["blocked_reason"], None)
        self.assertFalse(agent._inc_context(now)["due_now"])

    def test_inc_waits_for_previous_inc(self):
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000), outbox=["inc-202611"])
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(self.launcher.starts, [])
        agent.refresh_overview(notify=False)
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        self.assertEqual(overview["inc"]["pending_packages"], ["inc-202611"])

    def test_inc_outbox_full_waits(self):
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000),
            outbox=["full-data-02", "full-data-03"])
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(self.launcher.starts, [])

    def test_inc_estimate_missing_starts_scan(self):
        agent, _runner, _paths = self.ready(estimate=None)
        calls = []
        agent.start_inc_scan = lambda callback=None: calls.append(1) or True
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(calls, [1])
        self.assertEqual(self.launcher.starts, [])
        # 估算过期也一样去扫
        agent2, _r2, _p2 = self.ready(estimate=make_estimate(
            DEC_2000 - timedelta(hours=30)))
        calls2 = []
        agent2.start_inc_scan = lambda callback=None: calls2.append(1) or True
        self.assertEqual(agent2.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(calls2, [1])

    def test_inc_no_new_files_skips_month(self):
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000, bytes=0, files=0))
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(self.launcher.starts, [])
        attempt = self.jobs_state()["attempts"]["inc"]
        self.assertEqual(attempt["date"], "2026-12")
        self.assertIn("没有新文件", attempt["reason"])

    def test_inc_first_too_large(self):
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000, bytes=400 * GIB, files=9999))
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(self.launcher.starts, [])
        attempt = self.jobs_state()["attempts"]["inc"]
        self.assertIn("第一次增量", attempt["reason"])
        agent.refresh_overview(notify=False)
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        schema.overview(overview)
        codes = {item["code"] for item in overview["alerts"]}
        self.assertIn("inc_too_large", codes)
        self.assertNotIn("inc_no_space", codes)

    def test_inc_not_first_can_be_large(self):
        """已经有增量传过：超过 300 GiB 也不再拦（那是拦截"第一次"的规则）。"""
        with open(os.path.join(self.layout["volume"], "backup_staging", "state",
                               "uploaded.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"package": "inc-202611", "kind": "inc",
                                 "verified_at": "2026-11-10T02:00:00+00:00",
                                 "files": 10, "bytes": 1}) + "\n")
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000, bytes=400 * GIB))
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), ["inc"])

    def test_inc_no_space(self):
        agent, _runner, _paths = self.ready(
            estimate=make_estimate(DEC_2000, bytes=30 * GIB))
        agent.m["storage"]["volume"]["avail"] = 1024 ** 3      # 只剩 1 GiB
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        self.assertEqual(self.launcher.starts, [])
        agent.refresh_overview(notify=False)
        overview = read_json(os.path.join(self.paths.status_dir, "overview.json"))
        codes = {item["code"] for item in overview["alerts"]}
        self.assertIn("inc_no_space", codes)

    def test_inc_takes_precedence_over_pack(self):
        agent, _runner, _paths = self.ready(estimate=make_estimate(DEC_2000))
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), ["inc"])
        self.assertEqual(len(self.launcher.starts), 1)
        self.assertIn(" inc", " " + " ".join(self.launcher.starts[0]["args"]))
        self.assertNotIn(" full ", " " + " ".join(self.launcher.starts[0]["args"]))

    def test_inc_yield_backs_off_by_month(self):
        agent, _runner, _paths = self.ready(estimate=make_estimate(DEC_2000))
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), ["inc"])
        pid = self.launcher.starts[0]["pid"]
        self.launcher.exit(pid, 200)        # wrapper 让位：锁被占/容器在跑
        self.assertEqual(agent.maybe_start_jobs(DEC_2000), [])
        state = self.jobs_state()
        self.assertIsNone(state["attempts"].get("inc"))
        self.assertEqual(state["backoff"]["kind"], "inc")
        self.assertEqual(state["backoff"]["key"], "2026-12")
        # 退避期内不再启动
        self.assertEqual(agent.maybe_start_jobs(DEC_2000 + timedelta(minutes=1)), [])
        self.assertEqual(len(self.launcher.starts), 1)

    def test_tree_scan_writes_estimate(self):
        agent, _runner, _paths = self.make(NOV_2000)
        # inc_since 设成 1（所有文件都算变化），验证树扫描顺手累加
        path = os.path.join(self.layout["volume"], "backup_staging", "state",
                            "packer.json")
        data = read_json(path)
        data["inc_since"] = 1.0
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(data, fh)
        agent._perform_tree_scan()
        estimate = read_json(os.path.join(self.paths.state_dir, bc_inc.ESTIMATE_FILE))
        self.assertEqual(estimate["source"], "tree")
        self.assertEqual(estimate["inc_since"], 1.0)
        self.assertGreater(estimate["bytes"], 0)
        self.assertGreater(estimate["files"], 0)


# ---------------------------------------------------------------------------
# 增量告警
# ---------------------------------------------------------------------------


class IncAlertTests(M3JobsBase):
    def build(self, bytes_=10 * GIB, days_old=None, avail=None, now=DEC_2000):
        agent, runner, paths = self.make(now)
        self.clear_full_queue()
        if days_old is not None:
            # 把全量包的 verified_at 改老，模拟"很久没做增量"
            path = os.path.join(self.layout["volume"], "backup_staging", "state",
                                "uploaded.jsonl")
            rows = []
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    item = json.loads(line)
                    item["verified_at"] = days_old
                    rows.append(item)
            with open(path, "w", encoding="utf-8") as fh:
                for item in rows:
                    fh.write(json.dumps(item) + "\n")
        estimate = make_estimate(now, bytes=bytes_)
        with open(os.path.join(paths.state_dir, bc_inc.ESTIMATE_FILE), "w",
                  encoding="utf-8") as fh:
            json.dump(estimate, fh)
        agent.refresh_packages()
        agent.refresh_storage()
        if avail is not None:
            agent.m["storage"]["volume"]["avail"] = avail
        agent.refresh_overview(notify=False)
        overview = read_json(os.path.join(paths.status_dir, "overview.json"))
        schema.overview(overview)
        return agent, overview

    def clear_full_queue(self):
        batches = read_json(os.path.join(self.layout["packer"], "batches.json"))
        with open(os.path.join(self.paths.state_dir, "skipped.json"), "w",
                  encoding="utf-8") as fh:
            json.dump({"packages": list(batches["full"])}, fh)

    def codes(self, overview):
        return {item["code"]: item for item in overview["alerts"]}

    def test_backlog_by_bytes(self):
        _agent, overview = self.build(bytes_=30 * GIB)
        self.assertIn("inc_backlog", self.codes(overview))

    def test_backlog_by_days(self):
        _agent, overview = self.build(bytes_=1 * GIB,
                                      days_old="2026-10-01T02:00:00+00:00")
        alerts = self.codes(overview)
        self.assertIn("inc_backlog", alerts)
        self.assertIn("天没做增量", alerts["inc_backlog"]["detail"])

    def test_no_backlog_when_small(self):
        _agent, overview = self.build(bytes_=1 * GIB)
        self.assertNotIn("inc_backlog", self.codes(overview))

    def test_no_backlog_before_full_queue_clears(self):
        agent, _runner, paths = self.make(DEC_2000)
        with open(os.path.join(paths.state_dir, bc_inc.ESTIMATE_FILE), "w",
                  encoding="utf-8") as fh:
            json.dump(make_estimate(DEC_2000, bytes=30 * GIB), fh)
        agent.refresh_packages()
        agent.refresh_overview(notify=False)
        overview = read_json(os.path.join(paths.status_dir, "overview.json"))
        self.assertNotIn("inc_backlog", self.codes(overview))
        self.assertTrue(overview["inc"]["active"])
        self.assertFalse(overview["inc"]["full_queue_clear"])

    def test_overview_inc_block(self):
        _agent, overview = self.build()
        inc = overview["inc"]
        self.assertTrue(inc["active"])
        self.assertEqual(inc["next_run_at"][:10], "2026-12-01")
        self.assertEqual(inc["estimate"]["bytes"], 10 * GIB)
        self.assertTrue(inc["estimate_fresh"])
        self.assertTrue(inc["first"])
        self.assertEqual(inc["start"], "20:00")
        self.assertEqual(inc["day_of_month"], 1)


# ---------------------------------------------------------------------------
# 日志解析：增量包的 run 记 kind=inc
# ---------------------------------------------------------------------------


INC_LOG = """=== 2026-12-01 20:00:02 pack ===
packing inc-202612: 12 files, 10737418240 bytes (10.0 GiB)
verifying inc-202612 with 7z and par2
index rebuilt: 3 file(s), 1.2 MiB
{"package": "inc-202612", "kind": "inc", "files": 12, "bytes": 10737418240, "volumes": 5, "elapsed": 600.0, "created": "2026-12-01T12:00:00+00:00", "skipped": {"symlinks": 0, "other": 0, "excluded_dirs": 0}}
"""


class IncLogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.path = os.path.join(self.tmp, "packer-202612.log")
        with open(self.path, "w", encoding="utf-8") as fh:
            fh.write(INC_LOG)

    def test_inc_run_kind(self):
        analysis = bc_logs.analyze_file(self.path, 0)
        runs = analysis.finished_runs()
        self.assertEqual(len(runs), 1)
        run = runs[0]
        self.assertEqual(run["kind"], "inc")
        self.assertEqual(run["kind_of_pack"], "inc")
        self.assertEqual(run["packages"], ["inc-202612"])
        self.assertEqual(run["result"], "completed")

    def test_merge_does_not_duplicate_pack_and_inc(self):
        """打包进行中先解析成 pack，结束后的 inc 段必须认成同一条。"""
        existing = [{"id": "pack-20261201-2000", "kind": "pack",
                     "started_at": "2026-12-01T20:00:02+08:00", "source": "agent"}]
        analysis = bc_logs.analyze_file(self.path, 0)
        merged = bc_logs.merge_runs(existing, analysis.finished_runs())
        self.assertEqual(len(merged), 1)
        self.assertEqual(merged[0]["id"], "pack-20261201-2000")
        self.assertEqual(merged[0]["kind"], "inc")
        self.assertEqual(merged[0]["source"], "agent")


if __name__ == "__main__":
    unittest.main()
