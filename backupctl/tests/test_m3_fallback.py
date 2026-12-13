"""兜底上传脚本 fallback_upload.sh：防重入，然后把互斥交给 job_wrapper.sh。

脚本是 /bin/sh；用本机 sh + 假 docker/flock/run_job 跑真实行为。所有调用都显式设
DOCKER_BIN，避免 NAS 上默认的 /usr/local/bin/docker 绕过假 docker。

退出码（第三轮修复）：200 → 0（让位不算错）、201 → 1（不确定要提醒）、其他原样。
自锁（第四轮修复）：`flock -n 9` 退 1（另一份兜底在跑）→ 0；其他非零（flock 故障）→ 1。
"""
import os
import time
import unittest

import test_m3_wrapper
from test_m3_wrapper import MKDIR_FLOCK, ScriptCase


class StaticTests(unittest.TestCase):
    def test_script_content(self):
        with open(test_m3_wrapper.FALLBACK, "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertTrue(text.startswith("#!/bin/sh"))
        self.assertIn("flock -n 9", text)
        self.assertIn("self_rc=$?", text)
        self.assertIn("另一份兜底正在运行", text)
        self.assertIn("flock 失败", text)             # 自锁故障要报错，不能静默跳过
        # 自锁持有到 wrapper 返回：只对 wrapper 那次调用关 fd，不在父进程里 exec 9>&-
        self.assertIn('sh "$WRAPPER" upload "$@" 9>&-', text)
        self.assertNotIn("exec 9>&-", text)
        self.assertIn("200) exit 0", text)          # 让位不触发 DSM 报错
        self.assertIn("201) exit 1", text)          # 不确定要报错
        self.assertIn("job_wrapper.sh", text)
        # 上一版自己查 jobs.json 的 /proc 分支已经全部删掉
        self.assertNotIn("12 小时", text)
        self.assertNotIn("start_time", text)
        self.assertNotIn("75)", text)
        self.assertNotIn("76)", text)


class FallbackTests(ScriptCase):
    scripts = ("job_wrapper.sh", "fallback_upload.sh")

    def fallback(self):
        return os.path.join(self.agent_dir, "fallback_upload.sh")

    def test_execs_wrapper_when_idle(self):
        result = self._run(self.fallback(), ["--bwlimit", "", "--max-hours", "7"])
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = self._marker_lines()
        self.assertNotIn("<fd8-open>", lines)         # 任务锁没传给 run_job.sh
        self.assertNotIn("<fd9-open>", lines)         # 兜底自锁也没传
        self.assertEqual(lines, ["<upload>", "<--bwlimit>", "<>", "<--max-hours>", "<7>"])
        text = self._log_text()
        self.assertIn("[fallback]", text)
        self.assertIn("[wrapper]", text)
        self.assertIn("交给任务包装", text)

    def test_run_job_exit_code_passed_through(self):
        result = self._run(self.fallback(), FAKE_RUN_RC="3")
        self.assertEqual(result.returncode, 3)

    def test_missing_wrapper(self):
        os.remove(self.wrapper())
        result = self._run(self.fallback())
        self.assertEqual(result.returncode, 1)
        self.assertIn("找不到", self._log_text())

    def test_missing_run_job(self):
        os.remove(os.path.join(self.nasbackup, "run_job.sh"))
        result = self._run(self.fallback())
        self.assertEqual(result.returncode, 1)
        self.assertIn("run_job.sh", self._log_text())

    def test_other_fallback_running_skips(self):
        result = self._run(self.fallback(), FAKE_FLOCK_RC="1")
        self.assertEqual(result.returncode, 0)
        self.assertIsNone(self._marker_lines())
        self.assertIn("另一份兜底正在运行", self._log_text())

    def test_self_lock_flock_fault_reports_error(self):
        """评审第四轮核对 4：自锁 flock 返回非 1 的故障不能当成"另一份在跑"静默跳过。"""
        result = self._run(self.fallback(), FAKE_FLOCK_RC="2")
        self.assertEqual(result.returncode, 1)
        self.assertIsNone(self._marker_lines())
        text = self._log_text()
        self.assertIn("flock 失败", text)
        self.assertNotIn("另一份兜底正在运行", text)

    def test_scheduler_crash_after_popen_still_blocks(self):
        """调度器 Popen 后立刻崩溃，wrapper 仍持锁 → 兜底让位（200 → 0）。

        锁归任务包装进程，不归调度器；这里用"任务锁被占"模拟那个还活着的 wrapper。
        """
        result = self._run(self.fallback(), FAKE_UPLOAD_LOCK_RC="1")
        self.assertEqual(result.returncode, 0)   # 让位不算出错
        self.assertIsNone(self._marker_lines())
        self.assertIn("已有同类任务", self._log_text())

    def test_uploader_container_running_yields(self):
        result = self._run(self.fallback(),
                           FAKE_DOCKER_OUT="nasbackup-uploader-run-abc123")
        self.assertEqual(result.returncode, 0)   # 让位不算出错
        self.assertIsNone(self._marker_lines())
        self.assertIn("已有 uploader 容器在运行", self._log_text())

    def test_docker_query_failure_does_not_start(self):
        result = self._run(self.fallback(), FAKE_DOCKER_RC="1")
        self.assertEqual(result.returncode, 1)   # 不确定 → 让 DSM 报错提醒
        self.assertIsNone(self._marker_lines())
        self.assertIn("docker ps 失败", self._log_text())

    def test_no_timeout_reports_error(self):
        """没有 timeout 按 201 处理 → 兜底翻成 1（让 DSM 出错通知提醒）。"""
        result = self._run(self.fallback(),
                           BACKUPCTL_TIMEOUT_BIN="no-such-timeout-binary")
        self.assertEqual(result.returncode, 1)
        self.assertIsNone(self._marker_lines())
        self.assertIn("没有 timeout", self._log_text())


class SelfLockTests(ScriptCase):
    """评审第三轮第 6 条：兜底自锁要保持到 wrapper 返回（不是只保护入口）。"""

    scripts = ("job_wrapper.sh", "fallback_upload.sh")

    def fallback(self):
        return os.path.join(self.agent_dir, "fallback_upload.sh")

    def test_self_lock_held_until_wrapper_returns(self):
        self._write(self.bin, "flock", MKDIR_FLOCK)   # 用 mkdir 模拟"持有锁"
        self._write(self.nasbackup, "run_job.sh", "#!/bin/sh\nexit 0\n")
        # 假 wrapper：跑 1 秒，期间两次看兜底自锁标记在不在
        self._write(self.agent_dir, "job_wrapper.sh", (
            "#!/bin/sh\n"
            "if [ -d \"$FAKE_FALLBACK_LOCK_DIR\" ]; then"
            " printf 'held-before\\n' >> \"$FAKE_MARKER\"; fi\n"
            "sleep 1\n"
            "if [ -d \"$FAKE_FALLBACK_LOCK_DIR\" ]; then"
            " printf 'held-during\\n' >> \"$FAKE_MARKER\"; fi\n"
            "exit 0\n"))
        result = self._run(self.fallback(), ["--max-hours", "7"])
        self.assertEqual(result.returncode, 0, result.stderr)
        # wrapper 已经开始跑（甚至跑到一半）时，兜底自锁还在
        self.assertEqual(self._marker_lines(), ["held-before", "held-during"])
        # 兜底退出后自锁才释放（看门进程删掉 mkdir 标记）
        for _ in range(50):
            if not os.path.isdir(self.fallback_lock_dir):
                break
            time.sleep(0.1)
        self.assertFalse(os.path.isdir(self.fallback_lock_dir))


if __name__ == "__main__":
    unittest.main()
