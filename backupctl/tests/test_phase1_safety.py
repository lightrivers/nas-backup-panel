import os
import shutil
import tempfile
import unittest
from datetime import datetime

import helpers

import backupctl
from bc_util import TZ


class Phase1SafetyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _job_like_calls(self, runner):
        bad = []
        for call in runner.calls:
            text = " ".join(call["args"])
            if "run_job.sh" in text:
                bad.append(text)
            if "pack.py" in text:
                bad.append(text)
            if "/app/upload.py" in text and "--dry-run" not in text:
                bad.append(text)
            if "run_pack_now" in text or "--max-hours" in text:
                bad.append(text)
        return bad

    def test_phase1_ticks_never_start_jobs(self):
        # 14:00：19:30/18:00 的定时动作都还没到（09:00 SMART、09:30 汇总会跑，但不是任务）
        now = datetime(2026, 11, 23, 14, 0, 0, tzinfo=TZ)
        agent, runner, _paths = helpers.make_agent(self.layout, now=now, phase=1)
        for _ in range(4):
            agent.tick()
        self.assertEqual(self._job_like_calls(runner), [])
        self.assertEqual(runner.compose_calls, [])
        self.assertEqual(agent.maybe_start_jobs(now), [])

    def test_even_with_phase4_and_enabled_nothing_starts(self):
        # 14:00：定时动作还没到，避免后台线程干扰断言
        now = datetime(2026, 11, 23, 14, 0, 0, tzinfo=TZ)
        agent, runner, _paths = helpers.make_agent(
            self.layout, now=now, phase=1, scheduling_enabled=False)
        # 直接在配置上把开关打开（模拟误配置）；本版本仍不能启动任务
        agent.cfg.raw["phase"] = 4
        agent.cfg.raw["scheduling_enabled"] = True
        for _ in range(3):
            agent.tick()
        self.assertEqual(self._job_like_calls(runner), [])
        self.assertEqual(agent.maybe_start_jobs(now), [])
        self.assertEqual(runner.compose_calls, [])

    def test_no_jobs_in_once(self):
        agent, runner, _paths = helpers.make_agent(self.layout, phase=4,
                                                   scheduling_enabled=True)
        agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(self._job_like_calls(runner), [])
        self.assertEqual(runner.compose_calls, [])

    def test_start_scripts_use_flock(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        agent_dir = os.path.join(root, "agent")
        for name in ("start.sh", "watchdog.sh", "fallback_upload.sh"):
            path = os.path.join(agent_dir, name)
            with open(path, "r", encoding="utf-8") as fh:
                text = fh.read()
            self.assertIn("flock", text, name)
        with open(os.path.join(agent_dir, "start.sh"), "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertIn("agent.log", text)
        self.assertIn("backupctl.py", text)


if __name__ == "__main__":
    unittest.main()
