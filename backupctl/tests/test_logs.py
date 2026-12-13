import os
import shutil
import tempfile
import unittest
from datetime import timedelta

import helpers

import bc_logs
from bc_util import iso, parse_iso

UPLOAD_LOG = os.path.join(helpers.SAMPLES, "logs", "uploader-202611.log")
PACKER_LOG = os.path.join(helpers.SAMPLES, "logs", "packer-202611.log")
PACK_LOG = os.path.join(helpers.SAMPLES, "logs", "pack-202611.log")


class UploadLogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.analysis = bc_logs.analyze_file(UPLOAD_LOG, 0)
        cls.runs = cls.analysis.finished_runs()

    def test_segment_count(self):
        self.assertEqual(len(self.analysis.segments), 13)

    def test_dry_run_is_not_a_run(self):
        started = [run["started_at"] for run in self.runs]
        self.assertNotIn("2026-11-04T07:56:50+08:00", started)
        self.assertEqual(len(self.runs), 12)

    def test_all_runs_are_finished_with_end_time(self):
        for run in self.runs:
            self.assertTrue(run["ended_at"])
            self.assertIsNotNone(bc_logs.parse_iso(run["ended_at"]))
            self.assertIn(run["result"], ("completed", "time_limit", "failed",
                                          "interrupted", "nothing", "stopped"))

    def test_first_run_nothing(self):
        run = self.runs[0]
        self.assertEqual(run["started_at"], "2026-11-03T01:00:02+08:00")
        self.assertEqual(run["result"], "nothing")
        self.assertEqual(run["packages"], [])

    def test_time_limit_run(self):
        run = [item for item in self.runs if item["started_at"] == "2026-11-04T01:00:02+08:00"][0]
        self.assertEqual(run["result"], "time_limit")
        self.assertEqual(run["exit_code"], 1)
        self.assertEqual(run["packages"], ["full-photo-01"])  # _INDEX 不算包

    def test_interrupted_137(self):
        run = [item for item in self.runs if item["started_at"] == "2026-11-04T09:00:27+08:00"][0]
        self.assertEqual(run["result"], "interrupted")
        self.assertEqual(run["exit_code"], 137)

    def test_dsm_update_interruption(self):
        run = [item for item in self.runs if item["started_at"] == "2026-11-16T01:00:14+08:00"][0]
        self.assertEqual(run["result"], "interrupted")
        self.assertEqual(run["exit_code"], 137)

    def test_run_with_progress_and_clock_conversion(self):
        run = [item for item in self.runs if item["started_at"] == "2026-11-20T01:00:01+08:00"][0]
        self.assertEqual(run["result"], "time_limit")
        self.assertEqual(run["packages"], ["full-photo-01", "full-photo-02"])
        self.assertGreater(run["peak_bytes_per_s"], 1)
        # rclone 的 18:33 UTC 是 +08:00 的次日 02:33
        self.assertEqual(run["ended_at"], "2026-11-20T02:33:14+08:00")

    def test_big_run_nov22(self):
        run = [item for item in self.runs if item["started_at"] == "2026-11-22T01:00:01+08:00"][0]
        self.assertEqual(run["result"], "completed")
        self.assertEqual(run["packages"], ["full-photo-02", "full-photo-03"])
        self.assertEqual(run["ended_at"], "2026-11-22T06:52:28+08:00")
        self.assertFalse(run["ended_at_estimated"])  # 有 rclone 时间戳
        self.assertGreater(run["bytes"], 100 * 1000 ** 3)
        self.assertGreater(run["avg_bytes_per_s"], 5 * 1000 * 1000)
        self.assertEqual(run["exit_code"], 0)

    def test_estimated_end_flags(self):
        by_start = {run["started_at"]: run for run in self.runs}
        # 没有 rclone 进度行 → 结束时间是估的
        self.assertTrue(by_start["2026-11-15T01:00:01+08:00"]["ended_at_estimated"])
        self.assertTrue(by_start["2026-11-17T01:00:01+08:00"]["ended_at_estimated"])
        self.assertTrue(by_start["2026-11-23T01:00:01+08:00"]["ended_at_estimated"])
        # 有进度行 → 准的
        self.assertFalse(by_start["2026-11-20T01:00:01+08:00"]["ended_at_estimated"])
        pack_runs = [run for run in self.runs if run["kind"] == "pack"]
        for run in pack_runs:
            self.assertIn("ended_at_estimated", run)

    def test_last_run_nothing(self):
        run = self.runs[-1]
        self.assertEqual(run["started_at"], "2026-11-23T01:00:01+08:00")
        self.assertEqual(run["result"], "nothing")

    def test_speed_points(self):
        big = [item for item in self.runs if item["started_at"] == "2026-11-22T01:00:01+08:00"][0]
        self.assertGreater(big["bytes"], 0)
        points = []
        for segment in self.analysis.segments:
            if segment.started == parse_iso("2026-11-22T01:00:01+08:00"):
                points = segment.progress
        self.assertGreater(len(points), 100)
        self.assertEqual(points[0].ts.astimezone(helpers.bc_util.TZ).strftime("%H:%M"), "01:01")


class PackLogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.analysis = bc_logs.analyze_file(PACKER_LOG, 0)
        cls.runs = cls.analysis.finished_runs()
        cls.events = bc_logs.pick_pack_events(PACK_LOG)

    def test_five_pack_runs(self):
        self.assertEqual(len(self.runs), 5)

    def test_docker_not_found(self):
        run = self.runs[0]
        self.assertEqual(run["result"], "failed")
        self.assertEqual(run["exit_code"], 127)
        self.assertIn("docker", run["detail"])

    def test_completed_pack_uses_elapsed(self):
        run = [item for item in self.runs if item["started_at"] == "2026-11-03T20:00:02+08:00"][0]
        self.assertEqual(run["result"], "completed")
        self.assertEqual(run["bytes"], 103349302485)
        self.assertEqual(run["ended_at"], "2026-11-03T23:11:01+08:00")
        self.assertFalse(run["ended_at_estimated"])  # JSON 里的 elapsed 是准的
        self.assertEqual(run["volumes"], 49)

    def test_failed_pack_missing_source(self):
        run = [item for item in self.runs if item["started_at"] == "2026-11-22T20:00:01+08:00"][0]
        self.assertEqual(run["result"], "failed")
        self.assertEqual(run["exit_code"], 2)
        self.assertTrue(run["ended_at_estimated"])
        self.assertIn("source path does not exist", run["detail"])

    def test_attach_package_from_pick_log(self):
        self.assertTrue(self.events)
        runs = bc_logs.attach_pack_packages(list(self.runs), self.events)
        failed = [item for item in runs if item["started_at"] == "2026-11-22T20:00:01+08:00"][0]
        self.assertEqual(failed["packages"], ["full-photo-04"])
        # 已经带包名的段不被覆盖
        ok = [item for item in runs if item["started_at"] == "2026-11-20T20:00:01+08:00"][0]
        self.assertEqual(ok["packages"], ["full-photo-03"])

    def test_pick_events(self):
        starts = [event for event in self.events if event["action"] == "start"]
        skips = [event for event in self.events if event["action"] == "skip"]
        self.assertEqual(len(starts), 6)
        self.assertEqual(len(skips), 6)
        self.assertTrue(all(event["package"] for event in starts))


class IncrementalTests(unittest.TestCase):
    def test_idempotent_full_parse(self):
        first = bc_logs.analyze_file(UPLOAD_LOG, 0).finished_runs()
        second = bc_logs.analyze_file(UPLOAD_LOG, 0).finished_runs()
        self.assertEqual(first, second)

    def test_incremental_only_new_segment(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "uploader-202611.log")
            shutil.copyfile(UPLOAD_LOG, path)
            first = bc_logs.analyze_file(path, 0)
            self.assertGreater(len(first.finished_runs()), 5)
            with open(path, "a", encoding="utf-8") as fh:
                fh.write("\n=== 2026-11-24 01:00:01 upload ===\n")
                fh.write("remote root reachable: quark:NAS备份\n")
                fh.write("uploading full-data-02 to quark:NAS备份/full-data-02\n")
                fh.write("uploader failed with exit code 137\n")
            second = bc_logs.analyze_file(path, first.parse_from)
            runs = second.finished_runs()
            # 会重读上一段（11-23）+ 新段；合并后按 started_at 去重
            self.assertEqual([run["started_at"] for run in runs],
                             ["2026-11-23T01:00:01+08:00", "2026-11-24T01:00:01+08:00"])
            self.assertEqual(runs[-1]["started_at"], "2026-11-24T01:00:01+08:00")
            self.assertEqual(runs[-1]["result"], "interrupted")
            self.assertEqual(runs[-1]["packages"], ["full-data-02"])
            merged = bc_logs.merge_runs(first.finished_runs(), runs)
            self.assertEqual(len(merged), len(first.finished_runs()) + 1)

    def test_stale_open_segment_becomes_interrupted(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "uploader-202611.log")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("=== 2026-11-23 01:00:01 upload ===\n")
                fh.write("remote root reachable: quark:NAS备份\n")
                fh.write("uploading full-photo-09 to quark:NAS备份/full-photo-09\n")
            old = (
                helpers.FIXED_NOW - timedelta(hours=5)).timestamp()
            os.utime(path, (old, old))
            analysis = bc_logs.analyze_file(path, 0, stale_after_seconds=3600,
                                            now_dt=helpers.FIXED_NOW)
            runs = analysis.finished_runs()
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0]["result"], "interrupted")

    def test_open_segment_not_written(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "uploader-202611.log")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("=== 2026-11-23 01:00:01 upload ===\n")
                fh.write("remote root reachable: quark:NAS备份\n")
                fh.write("uploading full-photo-09 to quark:NAS备份/full-photo-09\n")
            analysis = bc_logs.analyze_file(path, 0, stale_after_seconds=86400,
                                            now_dt=helpers.FIXED_NOW)
            self.assertEqual(analysis.finished_runs(), [])
            self.assertEqual(len(analysis.open_segments()), 1)


class MergeTests(unittest.TestCase):
    def _run(self, kind, started, packages=("full-photo-01",)):
        return {"id": None, "kind": kind, "started_at": started,
                "ended_at": iso(parse_iso(started) + timedelta(minutes=5)),
                "packages": list(packages), "bytes": 1, "avg_bytes_per_s": 1,
                "peak_bytes_per_s": 1, "exit_code": 0, "result": "completed",
                "detail": "", "source": "dsm_task"}

    def test_duplicate_minute_ids(self):
        runs = [self._run("pack", "2026-11-03T08:35:01+08:00"),
                self._run("pack", "2026-11-03T08:35:28+08:00")]
        merged = bc_logs.merge_runs([], runs)
        ids = [run["id"] for run in merged]
        self.assertEqual(ids, ["pack-20261103-0835", "pack-20261103-0835-2"])

    def test_update_keeps_id_and_source(self):
        existing = [dict(self._run("upload", "2026-11-23T01:00:01+08:00"),
                         id="upload-20261123-0100", source="agent", result="nothing")]
        updated = self._run("upload", "2026-11-23T01:00:01+08:00")
        merged = bc_logs.merge_runs(existing, [updated])
        self.assertEqual(len(merged), 1)
        self.assertEqual(merged[0]["id"], "upload-20261123-0100")
        self.assertEqual(merged[0]["source"], "agent")
        self.assertEqual(merged[0]["result"], "completed")

    def test_sorting(self):
        merged = bc_logs.merge_runs([], [
            self._run("upload", "2026-11-05T01:00:01+08:00"),
            self._run("upload", "2026-11-04T01:00:01+08:00"),
        ])
        self.assertEqual([run["started_at"] for run in merged],
                         ["2026-11-04T01:00:01+08:00", "2026-11-05T01:00:01+08:00"])


if __name__ == "__main__":
    unittest.main()
