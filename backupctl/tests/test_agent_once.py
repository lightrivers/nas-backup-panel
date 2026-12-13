import json
import os
import shutil
import tempfile
import unittest

import helpers

import bc_tree
import schema
from bc_util import read_json


class AgentOnceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp()
        cls.layout = helpers.build_fake_nas(cls.tmp)
        cls.agent, cls.runner, cls.paths = helpers.make_agent(cls.layout)
        cls.errors = cls.agent.run_once(skip_tree=False, notify=True)
        cls.status = cls.paths.status_dir

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_no_errors(self):
        self.assertEqual(self.errors, [])

    def test_all_files_present(self):
        expected = ["overview.json", "packages.json", "runs.jsonl", "tree.json",
                    "storage.json", "health.json", "schedule.json", "batches.json",
                    "batches_versions.json", "log_tail.json"]
        for name in expected:
            self.assertTrue(os.path.exists(os.path.join(self.status, name)), name)
        speed_dir = os.path.join(self.status, "speed")
        self.assertIn("2026-11-22.json", os.listdir(speed_dir))

    def test_schemas(self):
        schema.overview(read_json(os.path.join(self.status, "overview.json")))
        schema.packages(read_json(os.path.join(self.status, "packages.json")))
        schema.tree(read_json(os.path.join(self.status, "tree.json")))
        schema.storage(read_json(os.path.join(self.status, "storage.json")))
        schema.health(read_json(os.path.join(self.status, "health.json")))
        schema.schedule(read_json(os.path.join(self.status, "schedule.json")))
        schema.batches_versions(read_json(os.path.join(self.status,
                                                      "batches_versions.json")))
        schema.speed(read_json(os.path.join(self.status, "speed", "2026-11-22.json")))
        schema.log_tail(read_json(os.path.join(self.status, "log_tail.json")))
        with open(os.path.join(self.status, "runs.jsonl"), "r", encoding="utf-8") as fh:
            runs = [json.loads(line) for line in fh if line.strip()]
        schema.runs(runs)

    def test_overview_content(self):
        overview = read_json(os.path.join(self.status, "overview.json"))
        self.assertEqual(overview["agent"]["phase"], 1)
        self.assertFalse(overview["agent"]["scheduling_enabled"])
        self.assertEqual(overview["totals"]["packages_total"], 11)
        self.assertEqual(overview["totals"]["uploaded"], 3)
        self.assertEqual(overview["totals"]["in_outbox"], 0)
        self.assertEqual(overview["totals"]["to_pack"], 8)
        self.assertIsNone(overview["running"])
        self.assertIsNone(overview["ratio"])
        self.assertEqual(overview["tonight"]["pack"]["package"], "full-data-02")
        self.assertEqual(overview["tonight"]["pack"]["at"][11:16], "20:00")
        self.assertEqual(overview["tonight"]["upload"]["at"][11:16], "01:00")
        self.assertEqual(overview["tonight"]["upload"]["packages"], [])
        self.assertEqual(overview["tonight"]["upload"]["reason"], "outbox 没有待传包")
        items = {item["key"]: item for item in overview["health"]["items"]}
        self.assertEqual(set(items), {"upload", "cookie", "disk", "smart", "tailscale",
                                      "containers", "batches", "coverage", "verify",
                                      "agent"})
        self.assertEqual(items["batches"]["level"], "red")
        self.assertIn("full-photo-04", items["batches"]["text"])
        self.assertEqual(items["coverage"]["level"], "yellow")
        self.assertEqual(items["verify"]["level"], "grey")
        self.assertEqual(items["agent"]["level"], "green")
        self.assertIn(overview["health"]["overall"], ("red", "yellow"))
        alert_ids = {alert["id"]: alert for alert in overview["alerts"]}
        self.assertIn("batch_path_missing:full-photo-04", alert_ids)
        self.assertEqual(alert_ids["batch_path_missing:full-photo-04"]["level"], "red")
        self.assertIn("pack_failed:pack-20261122-2000", alert_ids)
        self.assertIn("uncovered", alert_ids)

    def test_packages_content(self):
        packages = read_json(os.path.join(self.status, "packages.json"))["packages"]
        by_name = {item["name"]: item for item in packages}
        self.assertEqual(by_name["full-photo-04"]["state"], "path_missing")
        self.assertEqual(by_name["full-data-02"]["state"], "to_pack")
        self.assertGreater(by_name["full-data-02"]["bytes"], 0)

    def test_tree_content(self):
        tree = read_json(os.path.join(self.status, "tree.json"))
        paths = [item["path"] for item in tree["uncovered"]]
        self.assertIn("ideas", paths)
        missing = [item for item in tree["missing_entries"] if item["package"] == "full-photo-04"]
        self.assertEqual(len(missing), 1)
        self.assertTrue(missing[0]["candidates"])

    def test_runs_content(self):
        with open(os.path.join(self.status, "runs.jsonl"), "r", encoding="utf-8") as fh:
            runs = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(len(runs), 17)
        uploads = [run for run in runs if run["kind"] == "upload"]
        self.assertEqual(len(uploads), 12)
        failed_pack = [run for run in runs if run["id"] == "pack-20261122-2000"][0]
        self.assertEqual(failed_pack["result"], "failed")
        self.assertEqual(failed_pack["packages"], ["full-photo-04"])

    def test_notifications_sent(self):
        queue_path = os.path.join(self.paths.state_dir, "notify_queue.txt")
        with open(queue_path, "r", encoding="utf-8") as fh:
            lines = [line for line in fh.read().splitlines() if line]
        joined = "\n".join(lines)
        self.assertTrue(any("full-photo-04" in line for line in lines))
        self.assertIn("打包失败", joined)
        # 同一分钟内多条告警只触发一次 DSM 任务
        self.assertEqual(len(self.runner.notifications), 1)
        args = self.runner.notifications[0]
        self.assertIn('tasks=[{"id":20,"real_owner":"root"}]', args)
        health = read_json(os.path.join(self.status, "health.json"))
        self.assertIsNotNone(health["dsm_notify"]["last_sent_at"])
        self.assertIsNone(health["dsm_notify"]["last_error"])

    def test_entry_stats_persisted_for_restart(self):
        saved = read_json(os.path.join(self.paths.state_dir, "entry_stats.json"))
        self.assertIsInstance(saved, dict)
        entries = saved["entries"]
        # 文件型条目（不在树节点里）也要有精确大小，重启后估算包大小用
        self.assertIn("photo/Thumbs.db", entries)
        size, files = entries["photo/Thumbs.db"]
        self.assertEqual(files, 1)
        self.assertEqual(size, os.path.getsize(os.path.join(
            self.layout["volume"], "photo", "Thumbs.db")))
        _tree, flat = self.agent._tree_from_disk()
        self.assertEqual(bc_tree.entry_size(flat, "photo/Thumbs.db"), (size, 1))

    def test_no_credentials_in_status(self):
        for name in os.listdir(self.status):
            path = os.path.join(self.status, name)
            if not os.path.isfile(path):
                continue
            with open(path, "r", encoding="utf-8", errors="replace") as fh:
                text = fh.read()
            for needle in ("cookie=", "SECRET", "Bearer", "token="):
                self.assertNotIn(needle, text, "%s 里有 %s" % (name, needle))

    def test_no_jobs_started(self):
        text = self.runner.all_arg_text()
        self.assertNotIn("run_job.sh", text)
        self.assertNotIn("pack.py", text)
        self.assertNotIn("--max-hours", text)
        self.assertEqual(self.runner.compose_calls, [])

    def test_second_once_is_stable(self):
        with open(os.path.join(self.status, "runs.jsonl"), "r", encoding="utf-8") as fh:
            before = fh.read()
        speed_before = read_json(os.path.join(self.status, "speed", "2026-11-22.json"))
        notifications_before = len(self.runner.notifications)
        errors = self.agent.run_once(skip_tree=False, notify=True)
        self.assertEqual(errors, [])
        with open(os.path.join(self.status, "runs.jsonl"), "r", encoding="utf-8") as fh:
            after = fh.read()
        self.assertEqual(before, after)
        self.assertEqual(read_json(os.path.join(self.status, "speed", "2026-11-22.json")),
                         speed_before)
        self.assertEqual(len(self.runner.notifications), notifications_before)


class SkipTreeOnceTests(unittest.TestCase):
    def test_skip_tree(self):
        tmp = tempfile.mkdtemp()
        try:
            layout = helpers.build_fake_nas(tmp)
            agent, _runner, paths = helpers.make_agent(layout)
            errors = agent.run_once(skip_tree=True, notify=False)
            self.assertEqual(errors, [])
            self.assertFalse(os.path.exists(os.path.join(paths.status_dir, "tree.json")))
            overview = read_json(os.path.join(paths.status_dir, "overview.json"))
            self.assertIsNotNone(overview)
            items = {item["key"]: item for item in overview["health"]["items"]}
            self.assertEqual(items["coverage"]["level"], "grey")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
