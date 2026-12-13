"""DSM 通知：写队列 + 触发 DSM 任务（`synowebapi`）。

DSM 7.4 的 `synodsmnotify` 只接受系统 i18n 词条，自定义标题/正文一律报错，所以改道：
1. 通知文字追加到 `<backupctl>/state/notify_queue.txt`，每行一条
   `"[红/黄] 标题：详情"`；文件总量控制在 4 KB 以内（超了丢最旧的整行）。
2. 执行
   `/usr/syno/bin/synowebapi --exec api=SYNO.Core.TaskScheduler method=run version=2
    tasks='[{"id":20,"real_owner":"root"}]'`
   触发 DSM 任务 20（脚本 `agent/notify_task.sh` 读队列、打印、清空并 exit 1，
   借"出错时通知"把内容发到 DSM 通知中心和邮件）。
3. 同一分钟内多条通知只触发一次任务；被压下的通知留在队列里，由 Agent 每次 tick
   调用 `flush_due()` 在冷却结束后补触发，不会丢。
4. 触发之后要看队列**有没有被消费**（内容指纹不变=没消费，通常是 DSM 任务 20
   还在跑或跑失败），没消费就按 5/15/60 分钟退避重试，不再每 tick 空转（11-26 修补）。

失败只记录到 `state/notify_state.json` 的 `last_error`，不重试刷屏。
"""
from __future__ import annotations

import hashlib
import os
import tempfile

from bc_util import iso, now as util_now, parse_iso, read_json, write_json_if_changed

SYNOWEBAPI = "/usr/syno/bin/synowebapi"
QUEUE_FILENAME = "notify_queue.txt"
QUEUE_LIMIT = 4096
TRIGGER_COOLDOWN = 60.0
LINE_LIMIT = 3900  # 单行也要留出 JSON/换行的余量
# 队列没被任务 20 消费时的退避（秒）：60s → 5min → 15min → 1h（之后一直是 1h）
DEFAULT_RETRY_BACKOFF = (300, 900, 3600)
UNCONSUMED_LOG_INTERVAL = 1800.0


class Notifier:
    """写通知队列 + 触发 DSM 任务。

    11-26 夜里的问题：同一个队列被反复触发（01:03–03:12 共 20 次，实际通知只有十来条）。
    原因是我们只判断"队列非空"就触发，从不确认任务 20 真的把队列消费掉；而 DSM 同一
    任务不许并发（`can run task same time=0`），上一趟还没跑完时新的触发是空转，
    `synowebapi` 却仍然返回 0。

    现在：
    - 记下触发时队列的**内容指纹**；内容没变就说明没被消费，按退避（5/15/60 分钟）
      再试，绝不每 tick 重发；
    - 内容有新行（新告警）仍按 cooldown（默认 60 秒）触发一次；
    - 队列被消费掉后计数清零，并在 agent.log 记一行；
    - `state/notify_state.json` 里保留 unconsumed_count / unconsumed_since，health.json
      的 dsm_notify 会带给网页（队列一直没人消费时能看出来）。
    """

    def __init__(self, cfg, runner, state_path, queue_path=None, logger=None,
                 now_fn=util_now):
        self.cfg = cfg
        self.runner = runner
        self.state_path = state_path
        self.queue_path = queue_path or os.path.join(
            os.path.dirname(state_path), QUEUE_FILENAME)
        self.logger = logger
        self.now_fn = now_fn
        self.cooldown = _positive(cfg.get("notify.cooldown_seconds"), TRIGGER_COOLDOWN)
        self.backoff = _backoff(cfg.get("notify.retry_backoff_seconds"),
                                self.cooldown)
        state = read_json(state_path, {})
        self._state = state if isinstance(state, dict) else {}

    def _save(self):
        write_json_if_changed(self.state_path, self._state)

    def send(self, title, body=None):
        """排队一条通知，必要时触发 DSM 任务；返回 (ok, error)。"""
        line = _one_line(title)[:180]
        if body:
            line = "%s：%s" % (line, _one_line(body)[:900])
        line = _clip_line(line, LINE_LIMIT)
        self._append(line)
        return self._trigger_if_due(self.now_fn())

    def flush_due(self, now=None):
        """冷却结束且队列非空时补触发一次（Agent 主循环每秒调用）。"""
        return self._trigger_if_due(now or self.now_fn())

    def health_fields(self):
        """给 health.json 的 dsm_notify 用的附加字段（队列有没有被消费）。"""
        return {
            "queue_bytes": int(self._state.get("last_queue_bytes") or 0),
            "unconsumed_count": int(self._state.get("unconsumed_count") or 0),
            "unconsumed_since": self._state.get("unconsumed_since"),
        }

    # --- 内部 ---------------------------------------------------------
    def _trigger_if_due(self, now):
        signature = self._signature()
        if signature is None:
            # 队列空 = 任务 20 已经消费掉了（或本来就没内容）
            if self._state.get("unconsumed_count") or self._state.get("last_queue_hash"):
                if self.logger is not None and self._state.get("unconsumed_count"):
                    self.logger.info("DSM 告警任务已消费通知队列（之前重试过 %s 次）",
                                     self._state.get("unconsumed_count"))
                self._state.update({"last_queue_hash": None, "last_queue_bytes": 0,
                                    "unconsumed_count": 0, "unconsumed_since": None})
                self._save()
            return True, None
        same = signature == self._state.get("last_queue_hash")
        last = parse_iso(self._state.get("last_trigger_at"))
        if last is not None:
            if same and not self._state.get("last_error"):
                attempt = int(self._state.get("unconsumed_count") or 0)
                delay = self.backoff[min(attempt, len(self.backoff) - 1)]
            else:
                delay = self.cooldown
            if (now - last).total_seconds() < delay:
                return True, None   # 已排队，等冷却/退避结束后再触发
        return self._trigger(now, signature, same)

    def _trigger(self, now, signature=None, unconsumed=False):
        task_id = self.cfg.get("notify.task_id", 20)
        try:
            task_id = int(task_id)
        except (TypeError, ValueError):
            task_id = 20
        args = [
            SYNOWEBAPI, "--exec",
            "api=SYNO.Core.TaskScheduler", "method=run", "version=2",
            'tasks=[{"id":%d,"real_owner":"root"}]' % task_id,
        ]
        result = self.runner.run(args, timeout=30)
        ok = result.ok
        error = None
        if not ok:
            error = (result.err or result.out or "synowebapi 触发失败").strip()[:400]
        self._state["last_trigger_at"] = iso(now)
        self._state["last_queue_hash"] = signature
        self._state["last_queue_bytes"] = self._queue_bytes()
        if unconsumed:
            # 上一趟触发后队列内容没变 = DSM 没跑或没消费：记次数，按退避再来
            self._state["unconsumed_count"] = int(self._state.get("unconsumed_count") or 0) + 1
            if not self._state.get("unconsumed_since"):
                self._state["unconsumed_since"] = self._state.get("last_trigger_at")
        else:
            self._state["unconsumed_count"] = 0
            self._state["unconsumed_since"] = None
        if ok:
            self._state["last_sent_at"] = iso(now)
            self._state["last_error"] = None
        else:
            self._state["last_error"] = error
        self._save()
        if self.logger is not None:
            if ok:
                self.logger.info("已触发 DSM 告警任务 %s", task_id)
            else:
                self.logger.warning("触发 DSM 告警任务失败：%s", error)
            if unconsumed:
                self._log_unconsumed(now, task_id)
        return ok, error

    def _log_unconsumed(self, now, task_id):
        """同一件事 30 分钟内只警告一次，免得日志自己变成刷屏源。"""
        last = parse_iso(self._state.get("last_unconsumed_log_at"))
        if last is not None and (now - last).total_seconds() < UNCONSUMED_LOG_INTERVAL:
            return
        self._state["last_unconsumed_log_at"] = iso(now)
        self._save()
        if self.logger is not None:
            self.logger.warning(
                "DSM 告警任务 %s 没有消费通知队列（%d 字节，已重试 %s 次，%s 起），"
                "改用退避重试；看 DSM 任务历史确认任务有没有报错",
                task_id, self._queue_bytes(), self._state.get("unconsumed_count"),
                self._state.get("unconsumed_since") or "-")

    def _signature(self):
        """队列内容指纹（大小 + sha1）；空队列或读不到返回 None。"""
        try:
            with open(self.queue_path, "rb") as fh:
                data = fh.read()
        except OSError:
            return None
        if not data:
            return None
        return "%d:%s" % (len(data), hashlib.sha1(data).hexdigest())

    def _queue_bytes(self):
        try:
            return os.path.getsize(self.queue_path)
        except OSError:
            return 0

    def _append(self, line):
        lines = []
        try:
            with open(self.queue_path, "r", encoding="utf-8") as fh:
                lines = [item for item in fh.read().splitlines() if item]
        except OSError:
            lines = []
        lines.append(line)
        # 队列总量 ≤ 4 KB：超了丢最旧的整行；如果单行仍超，截断该行。
        while len(lines) > 1 and _queue_size(lines) > QUEUE_LIMIT:
            lines.pop(0)
        if lines and _queue_size(lines) > QUEUE_LIMIT:
            lines[-1] = _clip_line(lines[-1], QUEUE_LIMIT - 1)
        _atomic_write(self.queue_path, ("\n".join(lines) + "\n").encode("utf-8"))

    def _has_queue(self):
        """队列里还有内容（兼容旧调用；内部改用 _signature()）。"""
        return self._signature() is not None


def _positive(value, default):
    """配置里的秒数：不是正数就用默认值。"""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return float(default)
    return number if number > 0 else float(default)


def _backoff(value, cooldown):
    """退避序列：配置成数组就用它（每项至少 cooldown 秒），否则用默认 5/15/60 分钟。"""
    items = []
    if isinstance(value, (list, tuple)):
        for item in value:
            try:
                number = float(item)
            except (TypeError, ValueError):
                continue
            if number > 0:
                items.append(max(number, cooldown))
    return tuple(items) if items else tuple(
        max(float(item), cooldown) for item in DEFAULT_RETRY_BACKOFF)


def _queue_size(lines):
    return len(("\n".join(lines) + "\n").encode("utf-8"))


def _clip_line(line, limit):
    """按 UTF-8 字节截断一行，避免多字节字符被劈开。"""
    data = line.encode("utf-8")
    if len(data) <= limit:
        return line
    return data[:limit].decode("utf-8", errors="ignore")


def _atomic_write(path, data):
    directory = os.path.dirname(os.path.abspath(path)) or "."
    try:
        os.makedirs(directory, exist_ok=True)
    except OSError:
        pass
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def _one_line(text):
    return " ".join(str(text or "").split())


def notify_state_path(paths):
    return os.path.join(paths.state_dir, "notify_state.json")


def notify_queue_path(paths):
    return os.path.join(paths.state_dir, QUEUE_FILENAME)
