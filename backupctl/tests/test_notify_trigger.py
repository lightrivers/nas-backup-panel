"""通知触发：DSM 任务 20 的触发频率（11-26 日间修补）。

11-26 夜里 `agent.log` 里"已触发 DSM 告警任务 20"20 次，而真通知只有十来条：
旧逻辑只看"队列非空"，从不确认任务 20 有没有把队列消费掉；DSM 又不允许同一任务
并发，上一趟还在跑时新的触发是空转（`synowebapi` 照样返回 0）。

这里的用例把"任务消费了队列"实现成"把队列文件清空"，覆盖：
- 队列没被消费：按 5/15/60 分钟退避，不再每 tick 重发；
- 队列被消费：计数清零，下一条通知照常；
- 有新内容：按 60 秒冷却触发；
- 触发失败：按 60 秒冷却重试（不是退避）；
- 退避期间只记一次日志（不刷屏）。
"""
import datetime as dt
import os
import shutil
import tempfile
import unittest

import helpers

from bc_config import Config
from bc_notify import Notifier
from bc_util import iso, read_json


class RecordingLogger:
    def __init__(self):
        self.info_lines = []
        self.warning_lines = []

    def info(self, fmt, *args):
        self.info_lines.append(fmt % args if args else fmt)

    def warning(self, fmt, *args):
        self.warning_lines.append(fmt % args if args else fmt)


class NotifierTriggerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.runner = helpers.FakeRunner()
        self.state_path = os.path.join(self.tmp, "notify_state.json")
        self.queue_path = os.path.join(self.tmp, "notify_queue.txt")
        self.logger = RecordingLogger()
        self.now = [helpers.FIXED_NOW]

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def notifier(self, **notify_cfg):
        cfg = Config({"notify": dict({"task_id": 21}, **notify_cfg)})
        return Notifier(cfg, self.runner, self.state_path, queue_path=self.queue_path,
                        logger=self.logger, now_fn=lambda: self.now[0])

    def advance(self, seconds):
        self.now[0] = self.now[0] + dt.timedelta(seconds=seconds)

    def consume(self):
        """模拟 DSM 任务 20：打印并清空队列。"""
        with open(self.queue_path, "w", encoding="utf-8"):
            pass

    def state(self):
        return read_json(self.state_path)

    # --- 没被消费 ------------------------------------------------------
    def test_unchanged_queue_backs_off(self):
        notifier = self.notifier()
        notifier.send("第一条")
        self.assertEqual(len(self.runner.notifications), 1)
        # 冷却期内不重发
        self.advance(61)
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 1)
        # 内容没变 = 没被消费：第一次退避 5 分钟
        self.advance(240)
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 2)
        self.assertEqual(self.state()["unconsumed_count"], 1)
        # 第二次退避 15 分钟：5 分钟内不再试
        self.advance(301)
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 2)
        self.advance(600)
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 3)
        self.assertEqual(self.state()["unconsumed_count"], 2)

    def test_unconsumed_warning_logged_once_per_half_hour(self):
        notifier = self.notifier()
        notifier.send("第一条")
        self.advance(301)
        notifier.flush_due()                     # 第 1 次"没消费"
        warnings = len(self.logger.warning_lines)
        self.advance(901)
        notifier.flush_due()                     # 第 2 次（15 分钟后）
        self.assertEqual(len(self.logger.warning_lines), warnings)

    def test_consumed_queue_resets_backoff(self):
        notifier = self.notifier()
        notifier.send("第一条")
        notifier.flush_due()
        self.consume()                           # 任务 20 跑过了
        self.advance(61)
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 1)
        self.assertEqual(self.state()["unconsumed_count"], 0)
        # 下一条通知照常按 60 秒冷却触发
        notifier.send("第二条")
        self.assertEqual(len(self.runner.notifications), 2)

    def test_new_content_triggers_after_cooldown(self):
        notifier = self.notifier()
        notifier.send("第一条")
        self.consume()
        notifier.send("第二条")                   # 冷却期内：只进队列
        self.assertEqual(len(self.runner.notifications), 1)
        self.advance(61)
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 2)

    def test_failure_retries_after_cooldown_not_backoff(self):
        notifier = self.notifier()
        self.runner.notify_ok = False
        notifier.send("第一条")
        self.assertTrue(self.state()["last_error"])
        self.runner.notify_ok = True
        self.advance(61)
        notifier.flush_due()                     # 失败按 60 秒冷却重试
        self.assertEqual(len(self.runner.notifications), 2)
        self.assertIsNone(self.state()["last_error"])

    def test_backoff_configurable(self):
        notifier = self.notifier(retry_backoff_seconds=[120, 240], cooldown_seconds=30)
        notifier.send("第一条")
        self.advance(31)
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 1)
        self.advance(100)                        # 总共 131 秒 ≥ 120
        notifier.flush_due()
        self.assertEqual(len(self.runner.notifications), 2)

    def test_health_fields(self):
        notifier = self.notifier()
        notifier.send("第一条")
        fields = notifier.health_fields()
        self.assertGreater(fields["queue_bytes"], 0)
        self.assertEqual(fields["unconsumed_count"], 0)
        self.advance(301)
        notifier.flush_due()
        self.assertEqual(notifier.health_fields()["unconsumed_count"], 1)
        self.assertTrue(notifier.health_fields()["unconsumed_since"])

    def test_state_keeps_last_queue_hash(self):
        notifier = self.notifier()
        notifier.send("第一条")
        state = self.state()
        self.assertTrue(state["last_queue_hash"])
        self.assertTrue(state["last_trigger_at"])
        self.assertEqual(state["last_sent_at"], iso(helpers.FIXED_NOW))


if __name__ == "__main__":
    unittest.main()
