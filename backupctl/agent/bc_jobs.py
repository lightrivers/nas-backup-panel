"""三期：启动打包/上传、手动动作、卡住重试需要的进程与状态。

三条约束（任务书 M3 / 交接 M2 §5）：
- 启动真实进程只能用 `subprocess.Popen`：`CommandRunner` 会等命令结束，上传要跑一整晚；
- 真实进程只在 `ProcessLauncher` 里创建，测试注入假 launcher，一个真进程都不起；
- `phase < 3` 或 `scheduling_enabled=false` 时**绝不启动**（`JobsOps` 与 Agent 各有一道）。

**互斥归任务包装进程**（`agent/job_wrapper.sh`，M3 第二轮修复后）：调度器 Popen 的是
`sh job_wrapper.sh <kind> …`，wrapper 自己用 `state/<kind>.lock` 和容器检查挡住重复启动，
锁由 wrapper 持有到任务结束、不传给 `run_job.sh`。调度器只做**非阻塞试探**判断"在不在跑"，
自己不再持锁；它崩溃、重启、写 `jobs.json` 失败都不影响互斥。

`state/jobs.json` 记：
- active：我们启动的 wrapper（pid + 身份），只用于展示和关联 runs，**不参与互斥**；
- pending_confirm：已 Popen、还没确认"任务真的起来了"的那一趟（带 pid、启动令牌和要
  提交的内容）；
- backoff：wrapper 没有启动任务后的退避，退避期内不再启动（带窗口 `key`）；
- attempts：当天（或本上传窗口）已经确认启动过，避免每个 tick 重复决定；
- catchup：窗口内重启补启动只做一次；
- stuck：卡住自动重试的次数（真正启动成功才计次）；
- pending_retry：卡住后已停容器、等锁释放/容器消失再重试的待办（带窗口 `key`）；
- overrides：把日志解析出的 run 结果改成 `stuck_retry` / `stopped`；
- launches：启动记录，用来把日志解析出的 run 的 `source` 改成 `agent` / `user`。

**启动确认**（M3 第四轮修复：启动令牌 + 已启动标记）：`Popen` 成功只算"已发起"，
调度器生成随机令牌经 `BACKUPCTL_LAUNCH_TOKEN` 传给 wrapper；wrapper 在**所有预检通过、
即将运行 `run_job.sh`** 时原子写 `state/<kind>.started`（token/pid/时间）。只有标记里的
token 与 `pending_confirm` 的 token 一致才算"已启动"，这时才提交 `attempts`/`catchup`/
重试计次/来源记录；锁被占、容器出现、退出码都**不能**用来推断启动。详见
`Agent._resolve_confirm`。

`backoff`、`pending_retry`、`pending_confirm` 都带窗口 key（kind + 窗口日期）：只继承
同 key 的退避次数；旧 key 的记录只按它自己的窗口结算，然后清掉，当前窗口按全新处理。
"""
from __future__ import annotations

import os
import re
import subprocess
import time
from datetime import timedelta
from types import SimpleNamespace

import bc_logs
from bc_batches import package_problem, pack_candidate
from bc_util import (TZ, ensure_dir, iso, now as util_now, parse_iso, read_json,
                     write_json_if_changed)
import bc_schedule

ACTIVE_STALE_SECONDS = 600          # 身份不完整的 active 最多保留 10 分钟（展示用）
LAUNCH_MATCH_SECONDS = 300          # 启动时刻与日志段开头的最大差（run_job.sh 立刻写段头）
LAUNCH_KEEP_DAYS = 14
OVERRIDE_KEEP_DAYS = 90
WRAPPER_SCRIPT = "job_wrapper.sh"    # 真正持有任务锁的包装脚本（在 <root>/agent/ 下）
# wrapper 的退出码（和脚本里的 YIELD_CODE/UNSURE_CODE 一致；run_job.sh 正常不会返回这两个）
# 第四轮修复后这两个码**只用于日志/告警文案**，不再用来判断"启动没启动"（看启动标记）。
WRAPPER_YIELD_CODE = 200            # 让位：锁被占 / 同类容器在跑（没启动）
WRAPPER_UNSURE_CODE = 201           # 不确定：docker 查询失败 / 没有 timeout / flock 故障（没启动）
LAUNCH_RETRY_SECONDS = 300          # 没启动之后隔多久再启动（5 分钟）
LAUNCH_MAX_RETRIES = 3              # 同一窗口最多这样退避重试几次
TOKEN_RE = re.compile(r"^[0-9a-f]{4,64}$")  # 启动令牌：只接受十六进制
STARTED_MARKER_SUFFIX = ".started"  # wrapper 真正要跑任务时写的启动标记
LAUNCH_TOKEN_BYTES = 8              # 启动令牌长度（8 字节 = 16 位 hex）
LAUNCH_TOKEN_ENV = "BACKUPCTL_LAUNCH_TOKEN"   # 调度器 → wrapper 传令牌的环境变量

STATE_TEXT = {
    "uploaded": "已上传",
    "in_outbox": "已在 outbox",
    "packing": "正在打包",
    "uploading": "正在上传",
    "skipped": "已手动跳过",
    "path_missing": "源路径失效",
    "to_pack": "待打包",
    "failed": "上次失败",
}


# ---------------------------------------------------------------------------
# 启动器
# ---------------------------------------------------------------------------

CMD_SUMMARY_CHARS = 200          # cmdline 摘要长度（和兜底脚本里的 python 片段一致）


def cmdline_summary(argv):
    """命令摘要：前 3 个参数用空格连起来、截断 200 字符。

    `fallback_upload.sh` 里的 python 片段用同样的规则算，改动这里要同步改那边。
    """
    parts = [str(item) for item in (argv or [])][:3]
    return " ".join(parts)[:CMD_SUMMARY_CHARS]


def new_launch_token():
    """每次 Popen wrapper 都换一个随机令牌（16 位 hex）；写进 `pending_confirm` 并传给 wrapper。"""
    return os.urandom(LAUNCH_TOKEN_BYTES).hex()


class ProcessLauncher:
    """唯一创建真实子进程的地方。`sh run_job.sh ...` 在后台跑，不等它结束。"""

    def __init__(self, logger=None, popen=None, posix=None, kill=None,
                 proc_root="/proc", waitpid=None, sleep=None):
        self.logger = logger
        self._popen = popen or subprocess.Popen
        # 测试注入：posix=False 模拟 Windows；kill 可以换成会抛 ProcessLookupError 的假函数。
        self._posix = (os.name == "posix") if posix is None else posix
        self._kill = kill or os.kill
        self._proc_root = proc_root        # None = 当作没有 /proc（只信 kill）
        self._waitpid = waitpid or os.waitpid
        self._sleep = sleep or time.sleep
        self._procs = {}                   # pid -> Popen（僵尸时用它回收）
        self._exits = {}                   # pid -> 退出码（身份读取顺手收掉僵尸时先存这里）

    def start(self, args, cwd, env=None):
        """启动并立刻返回 pid；stdout/stderr 丢弃（run_job.sh 自己写日志）。"""
        proc = self._popen(
            [str(item) for item in args],
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
            env=env,
        )
        pid = getattr(proc, "pid", None)
        if pid is not None:
            self._procs[pid] = proc
        return pid

    # -- 进程身份（pid + 启动时刻 + cmdline） ---------------------------
    def _proc_available(self):
        return bool(self._proc_root) and os.path.isdir(self._proc_root)

    def _read_proc(self, pid):
        """读 /proc/<pid>；进程不在、读不了或是僵尸（Z）返回 None（僵尸顺手回收）。"""
        base = os.path.join(self._proc_root, str(int(pid)))
        try:
            with open(os.path.join(base, "stat"), "r", encoding="utf-8",
                      errors="replace") as fh:
                raw = fh.read()
        except (OSError, ValueError, TypeError):
            return None
        # comm 里可能有空格和括号，从最后一个 ')' 后面开始才是字段 3（state）。
        try:
            rest = raw[raw.rindex(")") + 1:].split()
            state = rest[0]
            start_time = int(rest[19])     # 字段 22 = 去掉前两项后的第 19 个
        except (ValueError, IndexError):
            return None
        if state == "Z":
            self._reap(pid)
            return None
        try:
            with open(os.path.join(base, "cmdline"), "rb") as fh:
                parts = [part for part in
                         fh.read().decode("utf-8", "replace").split("\x00") if part]
        except (OSError, ValueError, TypeError):
            parts = []
        return {"start_time": start_time,
                "cmdline": " ".join(parts[:3])[:CMD_SUMMARY_CHARS],
                "state": state}

    def _reap(self, pid):
        """回收自己的子进程（僵尸）；不是自己起的进程 waitpid 会报错，忽略。

        退出码存进 `_exits`，留给 `reap_all` 交出去（第三轮修复：身份读取先碰到僵尸时
        不能把退出码丢掉，否则调度器认不出 200/201）。
        """
        proc = self._procs.pop(pid, None)
        if proc is not None:
            try:
                code = proc.poll()
            except (OSError, ValueError):
                code = None
            if code is not None:
                self._exits[int(pid)] = code
            return
        try:
            self._waitpid(int(pid), getattr(os, "WNOHANG", 1))
        except (ChildProcessError, OSError, ValueError, TypeError):
            pass

    def reap_all(self):
        """回收所有已退出的子进程（每个 tick 都做）。返回 [(pid, 退出码)]。

        包装器退出（正常、失败、或让位直接退 200/201）都在这里收掉；互斥不依赖这一步，
        它只负责让 active 展示准确、僵尸不堆积。统一用 `Popen.poll()` 拿退出码：身份
        读取时顺手收掉的僵尸（存进 `_exits`）也一起交出来，不会丢。
        """
        done = [(pid, code) for pid, code in self._exits.items()]
        self._exits.clear()
        for pid, proc in list(self._procs.items()):
            try:
                code = proc.poll()
            except (OSError, ValueError):
                code = None
            if code is None:
                continue
            self._procs.pop(pid, None)
            done.append((pid, code))
        return done

    # -- 进程身份（boot_id + 启动时刻 + cmdline；只用于展示/关联） ---------
    def _read_boot_id(self):
        try:
            with open(os.path.join(self._proc_root, "sys/kernel/random/boot_id"),
                      "r", encoding="utf-8", errors="replace") as fh:
                return fh.read().strip() or None
        except (OSError, ValueError, TypeError):
            return None

    def identity(self, pid, expected=None, retries=5, delay=0.02):
        """进程身份 `{boot_id, start_time, cmdline, complete}`；读不到返回 None。

        三项齐全、且（给了 `expected` 时）最后一次读到的 cmdline 与预期一致，才算"完整
        身份"（`complete=True`）；缺任何一项或 cmdline 对不上都标 incomplete。
        `expected`（要执行的 argv）用来避开 fork 完还没 exec 的窗口：cmdline 换成
        目标命令之前重复读几次。
        """
        if pid is None or not self._posix or not self._proc_available():
            return None
        want = cmdline_summary(expected) if expected is not None else None
        info = None
        for attempt in range(max(1, retries)):
            info = self._read_proc(pid)
            if info is None:
                return None
            if want is None or info.get("cmdline") == want:
                break
            if attempt + 1 < retries:
                self._sleep(delay)
        identity = dict(info)
        identity["boot_id"] = self._read_boot_id()
        # 评审第三轮第 11 条：cmdline 与预期不符（读到的还是别的进程）不算完整身份。
        identity["complete"] = bool(identity.get("boot_id")
                                    and identity.get("start_time") is not None
                                    and identity.get("cmdline")
                                    and (want is None
                                         or identity.get("cmdline") == want))
        identity.pop("state", None)
        return identity

    def alive(self, pid, identity=None):
        """pid 是否还活着，且（给了完整身份时）boot_id/启动时刻/cmdline 都对得上。

        不确定时返回 True；没有 /proc 时只信 kill。**只用于展示**，互斥看锁和容器。
        """
        if pid is None:
            return False
        try:
            pid = int(pid)
        except (TypeError, ValueError):
            return False
        if not self._posix:
            return True
        try:
            self._kill(pid, 0)
        except ProcessLookupError:
            return False
        except (OSError, ValueError, TypeError):
            return True
        if not self._proc_available():
            return True
        info = self._read_proc(pid)
        if info is None:                   # 僵尸或 /proc 里已经没了
            return False
        if isinstance(identity, dict) and identity.get("complete"):
            boot = identity.get("boot_id")
            if boot and boot != self._read_boot_id():
                return False               # 上一轮开机留下的记录
            started = identity.get("start_time")
            if started is not None and info.get("start_time") != started:
                return False               # pid 被复用
            cmd = identity.get("cmdline")
            if cmd and info.get("cmdline") != cmd:
                return False               # 不是我们起的那个进程
        return True


# ---------------------------------------------------------------------------
# 锁（上传/打包各一把；调度器用 fcntl，兜底脚本用 flock 命令）
# ---------------------------------------------------------------------------


class FileLock:
    """单个锁文件的非阻塞独占锁。

    posix 用 `fcntl.flock`（`job_wrapper.sh` 里的 `flock` 命令锁的是同一个文件，两边
    互斥）；其他平台（测试用）用 `msvcrt.locking`，同样是跨句柄互斥。
    """

    def __init__(self, path):
        self.path = path
        self._fh = None

    def acquire(self):
        if self._fh is not None:
            return True
        ensure_dir(os.path.dirname(self.path))
        try:
            fh = open(self.path, "a+")
        except OSError:
            return False
        try:
            if os.name == "posix":
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:
                import msvcrt
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            try:
                fh.close()
            except OSError:
                pass
            return False
        self._fh = fh
        return True

    def release(self):
        fh = self._fh
        self._fh = None
        if fh is None:
            return
        try:
            if os.name == "posix":
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            else:
                import msvcrt
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
        try:
            fh.close()
        except OSError:
            pass

    def __del__(self):                     # 进程退出/测试回收时别把句柄漏着
        try:
            self.release()
        except Exception:  # noqa: BLE001
            pass


class JobLockProbe:
    """非阻塞试探 `state/<kind>.lock`：被占 = 有任务包装进程正在启动/运行。

    M3 第二轮修复后锁归 `job_wrapper.sh`（flock 命令），调度器只试探、不持有：
    `busy()` 拿到锁说明没人持锁，立刻释放并返回 False；拿不到说明任务在跑。
    """

    def __init__(self, paths):
        self.state_dir = paths.state_dir

    def lock_path(self, kind):
        return os.path.join(self.state_dir, "%s.lock" % kind)

    def busy(self, kind):
        lock = FileLock(self.lock_path(kind))
        if not lock.acquire():
            return True
        lock.release()
        return False



# ---------------------------------------------------------------------------
# 内部状态
# ---------------------------------------------------------------------------


class JobState:
    def __init__(self, paths, logger=None, now_fn=util_now):
        self.path = os.path.join(paths.state_dir, "jobs.json")
        self.state_dir = paths.state_dir
        self.logger = logger
        self.now_fn = now_fn
        data = read_json(self.path, {})
        self.state = data if isinstance(data, dict) else {}
        self._normalize()

    def _normalize(self):
        state = self.state
        state["schema"] = 1
        for key in ("active", "attempts", "catchup", "stuck", "pending_retry",
                    "pending_confirm", "backoff"):
            if not isinstance(state.get(key), dict):
                state[key] = {}
        # 文件被手改坏时别让个别坏条目把整个调度搞挂
        for key in ("active", "attempts"):
            state[key] = {name: value for name, value in state[key].items()
                          if isinstance(value, dict)}
        for key in ("overrides", "launches"):
            if not isinstance(state.get(key), list):
                state[key] = []
            state[key] = [item for item in state[key] if isinstance(item, dict)]

    def save(self):
        ensure_dir(os.path.dirname(self.path))
        write_json_if_changed(self.path, self.state)

    # --- active（只看展示/关联，不做互斥） ------------------------------
    def active(self, kind):
        return self.state["active"].get(kind)

    def set_active(self, kind, pid, argv, source, now=None, identity=None):
        now = now or self.now_fn()
        entry = {
            "pid": pid,
            "at": iso(now),
            "argv": list(argv or []),
            "source": source,
        }
        if isinstance(identity, dict):
            entry["identity"] = {
                "boot_id": identity.get("boot_id"),
                "start_time": identity.get("start_time"),
                "cmdline": identity.get("cmdline"),
                "complete": bool(identity.get("complete")),
            }
        self.state["active"][kind] = entry

    def clear_active(self, kind):
        if self.state["active"].pop(kind, None) is not None:
            return True
        return False

    def clear_active_by_pid(self, pid):
        """自己启动的 wrapper 退出后清掉 active；返回被清掉的 kind 列表。"""
        cleared = []
        for kind, entry in list(self.state["active"].items()):
            if isinstance(entry, dict) and entry.get("pid") == pid:
                self.state["active"].pop(kind, None)
                cleared.append(kind)
        return cleared

    def entry_identity(self, entry):
        if not isinstance(entry, dict):
            return None
        identity = entry.get("identity")
        return identity if isinstance(identity, dict) else None

    def active_reason(self, kind, launcher, now):
        """active 里的任务是否还在跑（展示用）；顺手清掉确定已经结束的记录。

        调度器自己起的 wrapper 由 `ProcessLauncher.reap_all` 回收后调用
        `clear_active_by_pid` 清；这里主要处理调度器重启前留下的旧记录：
        身份完整时核对 /proc，身份不完整时最多保留 `ACTIVE_STALE_SECONDS`。
        """
        entry = self.state["active"].get(kind)
        if not entry:
            return None
        identity = self.entry_identity(entry)
        if identity is not None and identity.get("complete"):
            if launcher.alive(entry.get("pid"), identity):
                return entry
            self.clear_active(kind)
            return None
        started = parse_iso(entry.get("at"))
        if started is not None and (now - started).total_seconds() < ACTIVE_STALE_SECONDS:
            return entry
        self.clear_active(kind)
        return None

    # --- 当天尝试 -----------------------------------------------------
    def attempt(self, kind):
        entry = self.state["attempts"].get(kind)
        return entry if isinstance(entry, dict) else {}

    def mark_attempt(self, kind, key, reason=None, now=None):
        now = now or self.now_fn()
        self.state["attempts"][kind] = {
            "date": key,
            "at": iso(now),
            "reason": reason,
        }

    # --- 窗口内重构补启动 ----------------------------------------------
    def catchup_date(self):
        return (self.state.get("catchup") or {}).get("date")

    def mark_catchup(self, key, reason=None, now=None):
        now = now or self.now_fn()
        self.state["catchup"] = {"date": key, "at": iso(now), "reason": reason}

    # --- 卡住重试 -----------------------------------------------------
    def stuck_count(self, key):
        entry = self.state.get("stuck") or {}
        if entry.get("key") != key:
            return 0
        try:
            return int(entry.get("count") or 0)
        except (TypeError, ValueError):
            return 0

    def bump_stuck(self, key, now=None):
        now = now or self.now_fn()
        count = self.stuck_count(key) + 1
        self.state["stuck"] = {"key": key, "count": count, "at": iso(now)}
        return count

    def reset_stuck(self, key, now=None):
        now = now or self.now_fn()
        self.state["stuck"] = {"key": key, "count": 0, "at": iso(now)}

    # --- 卡住重试待办（停容器后等锁释放再启动） --------------------------
    def pending_retry(self):
        entry = self.state.get("pending_retry")
        return entry if isinstance(entry, dict) and entry.get("kind") else None

    def set_pending_retry(self, payload, now=None):
        payload = dict(payload or {})
        payload.setdefault("at", iso(now or self.now_fn()))
        self.state["pending_retry"] = payload
        return payload

    def clear_pending_retry(self):
        if self.state.get("pending_retry"):
            self.state["pending_retry"] = {}
            return True
        return False

    # --- 启动确认（Popen 成功只算"已发起"） ----------------------------
    def pending_confirm(self):
        """已 Popen、还没确认启动的那一趟（同一时刻最多一条）。"""
        entry = self.state.get("pending_confirm")
        return entry if isinstance(entry, dict) and entry.get("kind") else None

    def set_pending_confirm(self, payload, now=None):
        payload = dict(payload or {})
        payload.setdefault("at", iso(now or self.now_fn()))
        self.state["pending_confirm"] = payload
        return payload

    def clear_pending_confirm(self):
        if self.state.get("pending_confirm"):
            self.state["pending_confirm"] = {}
            return True
        return False

    def cancel_confirm_retry(self, kind):
        """用户点了停止：这趟启动即使让位（200/201）也不要再退避重试。"""
        entry = self.pending_confirm()
        if entry is None or entry.get("kind") != kind:
            return False
        entry["retry"] = False
        return True

    # --- 已启动标记（wrapper 真正要跑任务时写的，第四轮） ------------------
    def started_marker_path(self, kind):
        return os.path.join(self.state_dir, "%s%s" % (kind, STARTED_MARKER_SUFFIX))

    def started_marker_token_path(self, kind, token):
        return os.path.join(self.state_dir, "%s%s.%s" % (kind, STARTED_MARKER_SUFFIX, token))

    def remove_started_marker_token(self, kind, token):
        """确认/结算后删掉按令牌命名的标记（不存在就算了）。"""
        if not token or not TOKEN_RE.match(str(token)):
            return
        try:
            os.remove(self.started_marker_token_path(kind, token))
        except OSError:
            pass

    def prune_started_markers(self, keep_tokens=(), max_age_seconds=3 * 86400, now_ts=None):
        """清理过期的按令牌命名的标记（防止 state/ 里越积越多）。"""
        now_ts = time.time() if now_ts is None else now_ts
        keep = set(t for t in keep_tokens if t)
        try:
            names = os.listdir(self.state_dir)
        except OSError:
            return
        for name in names:
            for kind in ("pack", "upload"):
                prefix = "%s%s." % (kind, STARTED_MARKER_SUFFIX)
                if not name.startswith(prefix):
                    continue
                token = name[len(prefix):]
                if not TOKEN_RE.match(token) or token in keep:
                    continue
                path = os.path.join(self.state_dir, name)
                try:
                    if now_ts - os.path.getmtime(path) > max_age_seconds:
                        os.remove(path)
                except OSError:
                    pass

    def started_marker(self, kind, token=None):
        """读 `state/<kind>.started`：`{token, pid, at}`；没有/读不了返回 None。

        wrapper 用"先写 `.tmp` 再 `mv`"的方式原子写，这里读到的要么是完整的一份，要么
        是上一次的（token 对不上就不会被当成这次的启动）。任务结束时不删除，下次启动覆盖。
        """
        # 第五轮：给了令牌就只读按令牌命名的那份——兜底等别的启动覆盖不到它。
        if token is not None:
            if not token or not TOKEN_RE.match(str(token)):
                return None
            path = self.started_marker_token_path(kind, token)
        else:
            path = self.started_marker_path(kind)
        try:
            with open(path, "r", encoding="utf-8",
                      errors="replace") as fh:
                text = fh.read(4096)
        except (OSError, ValueError, TypeError):
            return None
        data = {}
        for line in text.splitlines():
            name, sep, value = line.partition("=")
            if sep:
                data[name.strip()] = value.strip()
        if not data:
            return None
        data.setdefault("token", "")
        return data

    # --- 让位/不确定后的退避 --------------------------------------------
    def launch_backoff(self, kind=None):
        entry = self.state.get("backoff")
        if not isinstance(entry, dict) or not entry.get("kind"):
            return None
        if kind is not None and entry.get("kind") != kind:
            return None
        return entry

    def set_backoff(self, kind, key, until, tries, reason, now=None):
        entry = {"kind": kind, "key": key, "until": iso(until), "tries": int(tries),
                 "reason": reason, "at": iso(now or self.now_fn())}
        self.state["backoff"] = entry
        return entry

    def clear_backoff(self, kind=None):
        entry = self.launch_backoff(kind)
        if entry is None:
            return False
        self.state["backoff"] = {}
        return True

    def backoff_blocked(self, kind, now, key=None):
        """退避期内不让再启动；返回生效的退避条目（调用方只用来记日志）。

        给了 `key` 时只认同一个窗口的退避：上一晚/上一窗口留下的记录不拦当前窗口。
        """
        entry = self.launch_backoff(kind)
        if entry is None:
            return None
        if key is not None and entry.get("key") != key:
            return None
        until = parse_iso(entry.get("until"))
        if until is not None and now < until:
            return entry
        return None

    def backoff_tries(self, kind, key):
        """同一窗口已经退避重试过几次；旧窗口的记录不继承（第四轮）。"""
        entry = self.launch_backoff(kind)
        if entry is None or key is None or entry.get("key") != key:
            return 0
        try:
            return int(entry.get("tries") or 0)
        except (TypeError, ValueError):
            return 0

    # --- runs 覆盖 / 来源 ---------------------------------------------
    def add_override(self, kind, started_at, result, detail, now=None, not_before=None):
        """登记一条结果覆盖。

        `started_at` 精确匹配那一条 run；日志段还没写出来、不知道这次 run 的
        `started_at` 时给 `not_before`（本次启动时刻），匹配"它之后开始的第一条 run"，
        匹配上以后不再往下一趟标（`matched_started_at`）。
        """
        now = now or self.now_fn()
        entry = {"kind": kind, "started_at": started_at, "result": result,
                 "detail": detail, "at": iso(now)}
        if not_before is not None:
            entry["not_before"] = not_before
        for existing in self.state["overrides"]:
            if (existing.get("kind") == kind
                    and existing.get("started_at") == started_at
                    and existing.get("not_before") == entry.get("not_before")):
                existing.update(entry)
                return existing
        self.state["overrides"].append(entry)
        return entry

    def add_launch(self, kind, source, now=None):
        now = now or self.now_fn()
        entry = {"kind": kind, "at": iso(now), "source": source, "claimed_by": None}
        self.state["launches"].append(entry)
        return entry

    def annotate_runs(self, runs):
        """给 runs 补 source、应用 stuck/stopped 覆盖；有变化返回 True（并保存）。"""
        changed = False
        # 1) 启动记录 → run.source（按启动时刻就近认领，一条记录只认一次）
        for launch in self.state["launches"]:
            if launch.get("claimed_by"):
                continue
            launch_at = parse_iso(launch.get("at"))
            if launch_at is None:
                continue
            best = None
            for run in runs:
                # 四期：增量包的 run 记 kind=inc，调度器发起的那次是 pack
                if (bc_logs.run_key_kind(run.get("kind"))
                        != bc_logs.run_key_kind(launch.get("kind"))):
                    continue
                run_at = parse_iso(run.get("started_at"))
                if run_at is None:
                    continue
                delta = abs((run_at - launch_at).total_seconds())
                if delta <= LAUNCH_MATCH_SECONDS and (best is None or delta < best[0]):
                    best = (delta, run)
            if best is not None:
                run = best[1]
                run["source"] = launch.get("source") or "agent"
                launch["claimed_by"] = run.get("id") or run.get("started_at")
                changed = True
        # 2) 结果覆盖（卡住重试 / 用户停止）
        for override in self.state["overrides"]:
            if override.get("matched_started_at"):
                continue                   # not_before 已经认领过一趟，别再标到下一趟
            kind = override.get("kind", "upload")
            started = parse_iso(override.get("started_at"))
            not_before = parse_iso(override.get("not_before"))
            if started is None and not_before is None:
                continue
            target = None
            if started is not None:
                for run in runs:
                    if bc_logs.run_key_kind(run.get("kind")) != bc_logs.run_key_kind(kind):
                        continue
                    if parse_iso(run.get("started_at")) == started:
                        target = run
                        break
            if target is None and not_before is not None:
                earliest = None
                for run in runs:
                    if bc_logs.run_key_kind(run.get("kind")) != bc_logs.run_key_kind(kind):
                        continue
                    run_at = parse_iso(run.get("started_at"))
                    if run_at is None or run_at < not_before:
                        continue
                    if earliest is None or run_at < earliest[0]:
                        earliest = (run_at, run)
                if earliest is not None:
                    target = earliest[1]
                    override["matched_started_at"] = target.get("started_at")
                    changed = True
            if target is None:
                continue
            if (target.get("result") != override.get("result")
                    or target.get("detail") != override.get("detail")):
                target["result"] = override.get("result")
                target["detail"] = override.get("detail")
                changed = True
        if changed:
            self.save()
        return changed

    # --- 清理 ---------------------------------------------------------
    def prune(self, now=None):
        now = now or self.now_fn()
        cutoff_launch = now - timedelta(days=LAUNCH_KEEP_DAYS)
        cutoff_override = now - timedelta(days=OVERRIDE_KEEP_DAYS)
        launches = []
        for entry in self.state["launches"]:
            at = parse_iso(entry.get("at"))
            if at is None or (entry.get("claimed_by") and at < cutoff_launch):
                continue
            launches.append(entry)
        overrides = []
        for entry in self.state["overrides"]:
            at = parse_iso(entry.get("at"))
            if at is None or at >= cutoff_override:
                overrides.append(entry)
        if launches != self.state["launches"] or overrides != self.state["overrides"]:
            self.state["launches"] = launches
            self.state["overrides"] = overrides
            self.save()


# ---------------------------------------------------------------------------
# 动作（set_schedule / pause / resume / run_upload_now / stop_upload / run_pack_now）
# ---------------------------------------------------------------------------


def format_hours(value):
    """7.0 → "7"，6.5 → "6.5"（传给 upload.py --max-hours）。"""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "7"
    if abs(number - round(number)) < 1e-9:
        return str(int(round(number)))
    return ("%.2f" % number).rstrip("0").rstrip(".")


def _summarize(problems, limit=3):
    text = "；".join(problems[:limit])
    if len(problems) > limit:
        text += "（共 %d 个问题）" % len(problems)
    return text


def _done(message, **extra):
    return {"status": "done", "message": message, "extra": extra}


def _rejected(message, **extra):
    return {"status": "rejected", "message": message, "extra": extra}


def _failed(message, **extra):
    return {"status": "failed", "message": message, "extra": extra}


class JobsOps:
    """三期动作的实现；使用方（bc_requests）只关心返回的 dict。"""

    def __init__(self, cfg, paths, runner, launcher, jobs, schedules, logger=None,
                 now_fn=util_now, hooks=None, lock_probe=None):
        self.cfg = cfg
        self.paths = paths
        self.runner = runner
        self.launcher = launcher
        self.jobs = jobs
        self.schedules = schedules
        self.logger = logger
        self.now_fn = now_fn
        self.lock_probe = lock_probe if lock_probe is not None else JobLockProbe(paths)
        # hooks: running_services / refresh_inputs / on_schedule_changed /
        #        current_upload_started_at /
        #        probe_service(service) -> True/False/None / container_id(service)
        self.hooks = SimpleNamespace(**hooks) if isinstance(hooks, dict) else hooks

    # -- 公共小工具 -----------------------------------------------------
    def _gate_reason(self):
        if self.cfg.phase < 3:
            return "该功能未启用（phase<3）"
        if not self.cfg.scheduling_enabled:
            return "调度未启用（config.scheduling_enabled=false）"
        return None

    def _services(self):
        try:
            return (self.hooks.running_services or (lambda: {}))() or {}
        except Exception:  # noqa: BLE001 - 查不到就当没在跑，后面启动会失败并回执
            if self.logger is not None:
                self.logger.exception("查询容器状态失败")
            return {}

    def _probe(self, service):
        """互斥用的快速容器查询：True/False/None（None = 查询失败，不确定）。"""
        hook = getattr(self.hooks, "probe_service", None)
        if hook is None:
            return None
        try:
            return hook(service)
        except Exception:  # noqa: BLE001
            if self.logger is not None:
                self.logger.exception("查询容器状态失败")
            return None

    def _lock_busy(self, kind):
        try:
            return bool(self.lock_probe.busy(kind))
        except Exception:  # noqa: BLE001 - 试探失败按"在跑"处理，不启动
            if self.logger is not None:
                self.logger.exception("试探 %s 锁失败", kind)
            return True

    def _refresh_inputs(self):
        try:
            return (self.hooks.refresh_inputs or (lambda: {}))() or {}
        except Exception:  # noqa: BLE001
            if self.logger is not None:
                self.logger.exception("刷新包状态失败")
            return {"packages": [], "outbox": {}}

    def _busy(self, now):
        """手动动作前的互斥判断：容器（快速查询）+ 任务锁 + 未确认的启动 + 待重试。"""
        for service, label in (("packer", "打包"), ("uploader", "上传"),
                               ("spotcheck", "抽查")):
            state = self._probe(service)
            if state is None:
                return "无法确认容器状态（docker ps 失败），稍后再试"
            if state:
                return "有%s正在运行，稍后再试" % label
        for kind, label in (("pack", "打包"), ("upload", "上传")):
            if self._lock_busy(kind):
                return "有%s正在启动或运行，稍后再试" % label
        confirm = self.jobs.pending_confirm()
        if confirm:
            label = "打包" if confirm.get("kind") == "pack" else "上传"
            return "有%s正在启动，稍后再试" % label
        if self.jobs.pending_retry():
            return "上传刚被停止、正在等它退出，稍后再试"
        return None

    def _notify_schedule_changed(self):
        hook = getattr(self.hooks, "on_schedule_changed", None)
        if hook is None:
            return
        try:
            hook()
        except Exception:  # noqa: BLE001 - 状态刷新失败不影响已经保存的计划
            if self.logger is not None:
                self.logger.exception("刷新计划相关状态失败")

    # -- 启动 -----------------------------------------------------------
    def launch_pack(self, package, source="agent", now=None, commit=None):
        body = ["--allow-pending", "full", str(package)]
        return self._launch("pack", body, source, now, commit=commit)

    def launch_upload(self, source="agent", max_hours=None, bwlimit=None,
                      max_packages=None, now=None, commit=None):
        schedule = self.schedules.current()
        plan = schedule.get("upload") or {}
        hours = plan.get("max_hours", 7) if max_hours is None else max_hours
        limit = "" if bwlimit is None else bwlimit
        packages = plan.get("max_packages", 2) if max_packages is None else max_packages
        body = ["--bwlimit", str(limit), "--max-hours", format_hours(hours),
                "--max-packages", str(int(packages))]
        body += [str(item) for item in (self.cfg.raw.get("upload_extra_args") or [])]
        return self._launch("upload", body, source, now, commit=commit)

    def launch_inc(self, source="agent", now=None, commit=None):
        """打月度增量：`--allow-pending inc`（包名由 pack.py 自己挑 `inc-YYYYMM`）。

        启动 kind 仍然是 pack（和打包共用 `state/pack.lock` 与 packer 容器互斥），
        记账用 `commit["attempt_kind"] = "inc"`（每月一次的 key）。
        """
        body = ["--allow-pending", "inc"]
        return self._launch("pack", body, source, now, commit=commit)

    def wrapper_argv(self, kind, body):
        """`sh <root>/agent/job_wrapper.sh <kind> …`：锁和容器检查都在 wrapper 里。"""
        return ["sh", os.path.join(self.paths.root, "agent", WRAPPER_SCRIPT),
                kind] + list(body)

    def _launch(self, kind, body, source, now, commit=None):
        """Popen 任务包装进程。

        `commit` 给"按计划启动"用：Popen 成功只算**已发起**，把要提交的内容记进
        `pending_confirm`（attempt/catchup/重试计次/来源记录/audit），等 Agent 看到
        wrapper 写的启动标记、且标记里的令牌就是这一次的令牌，才提交。
        `commit=None`（网页手动动作）照旧立刻记来源：用户当场要回执，不做自动重试。

        每次启动都生成一个随机令牌，经 `BACKUPCTL_LAUNCH_TOKEN` 传给 wrapper；wrapper
        只在"所有预检通过、即将运行 run_job.sh"时把它写进 `state/<kind>.started`。
        """
        now = now or self.now_fn()
        argv = self.wrapper_argv(kind, body)
        token = new_launch_token()
        env = dict(os.environ)
        env["BACKUPCTL_ROOT"] = self.paths.root
        env["NASBACKUP_DIR"] = self.cfg.nasbackup_dir
        env[LAUNCH_TOKEN_ENV] = token
        try:
            pid = self.launcher.start(argv, cwd=self.cfg.nasbackup_dir, env=env)
        except Exception as exc:  # noqa: BLE001 - 启动失败要回执，不能翻掉请求
            if self.logger is not None:
                self.logger.error("启动 %s 包装进程失败：%s（%s）", kind, exc,
                                  " ".join(argv))
            return {"ok": False, "pid": None, "argv": argv, "error": str(exc),
                    "pending": False}
        identity = None
        reader = getattr(self.launcher, "identity", None)
        if callable(reader):
            try:
                identity = reader(pid, expected=argv) if pid is not None else None
            except Exception:  # noqa: BLE001 - 读不到身份就只靠 pid/docker ps
                identity = None
        self.jobs.set_active(kind, pid, argv, source, now, identity=identity)
        if commit is not None:
            payload = dict(commit)
            payload.setdefault("retry", True)
            key = payload.get("key")
            # 增量用 pack 的包装进程启动，但尝试/退避按 inc 记账（attempt_kind）。
            attempt_kind = payload.get("attempt_kind") or kind
            payload.update({"kind": kind, "pid": pid, "source": source,
                            "identity": identity, "token": token,
                            # 退避次数只继承同一个窗口的（上一晚的 3 次不算）
                            "tries": self.jobs.backoff_tries(attempt_kind, key)})
            self.jobs.set_pending_confirm(payload, now)
        else:
            self.jobs.add_launch(kind, source, now)
        try:
            self.jobs.save()
        except (OSError, ValueError) as exc:
            # 写盘失败只影响展示/关联（互斥在 wrapper 的锁上，不依赖这里）。
            if self.logger is not None:
                self.logger.error(
                    "已启动 %s 包装进程（pid %s）但写 jobs.json 失败：%s；"
                    "互斥不受影响（锁在 wrapper 上）", kind, pid, exc)
            return {"ok": False, "pid": pid, "argv": argv,
                    "error": "写 jobs.json 失败：%s" % exc,
                    "pending": commit is not None}
        if self.logger is not None:
            self.logger.info("已启动%s包装进程（pid %s）：%s",
                             "打包" if kind == "pack" else "上传", pid, " ".join(argv))
        return {"ok": True, "pid": pid, "argv": argv, "error": None,
                "pending": commit is not None}

    # -- set_schedule ---------------------------------------------------
    def set_schedule(self, params):
        provided = params.get("schedule")
        if not isinstance(provided, dict):
            return _rejected("schedule 必须是对象")
        # 网页会把 status/schedule.json 整份复制回来提交，先剔除 status 专有字段。
        provided = bc_schedule.strip_status_fields(provided)
        unknown = bc_schedule.unknown_fields(provided)
        if unknown:
            # 只回字段名，不回显值（用户可能把密码之类的塞进未知字段）
            return _rejected("计划里有不认识的字段：%s" % "、".join(unknown[:5]),
                             fields=unknown[:20])
        base = self.schedules.current()
        merged = bc_schedule.merge(base, provided)
        merged["schema"] = 1
        problems = bc_schedule.validate(merged)
        if problems:
            return _rejected("计划校验未通过：%s" % _summarize(problems),
                             problems=problems)
        try:
            backup_id = self.schedules.save(merged, reason="set_schedule")
        except (OSError, ValueError) as exc:
            return _failed("保存计划失败：%s" % exc)
        self._notify_schedule_changed()
        hint = bc_schedule.monday_update_hint(merged)
        message = "计划已保存"
        if hint:
            message = "%s。%s" % (message, hint)
        extra = {"version": backup_id}
        if hint:
            extra["warning"] = hint
        return _done(message, **extra)

    # -- pause / resume -------------------------------------------------
    def pause(self, params):
        until = params.get("until")
        now = self.now_fn()
        schedule = self.schedules.current()
        if until is None:
            schedule["pause_until"] = None
            schedule["paused_forever"] = True
            message = "已暂停（一直）；要恢复请用网页上的“恢复”"
        else:
            if not isinstance(until, str):
                return _rejected("until 必须是 ISO8601 时间字符串或 null")
            target = parse_iso(until)
            if target is None:
                return _rejected("until 不是合法的 ISO8601 时间")
            if target <= now:
                return _rejected("until 必须是将来的时间（现在 %s）" % iso(now))
            schedule["pause_until"] = iso(target)
            schedule["paused_forever"] = False
            message = "已暂停到 %s" % target.astimezone(TZ).strftime("%m-%d %H:%M")
        try:
            backup_id = self.schedules.save(schedule, reason="pause")
        except (OSError, ValueError) as exc:
            return _failed("保存计划失败：%s" % exc)
        self._notify_schedule_changed()
        return _done(message, version=backup_id,
                     pause_until=schedule.get("pause_until"),
                     paused_forever=schedule.get("paused_forever"))

    def resume(self, params):
        schedule = self.schedules.current()
        schedule["pause_until"] = None
        schedule["paused_forever"] = False
        try:
            backup_id = self.schedules.save(schedule, reason="resume")
        except (OSError, ValueError) as exc:
            return _failed("保存计划失败：%s" % exc)
        self._notify_schedule_changed()
        return _done("已恢复调度", version=backup_id, paused_forever=False)

    # -- run_upload_now -------------------------------------------------
    def run_upload_now(self, params):
        gate = self._gate_reason()
        if gate:
            return _rejected(gate)
        now = self.now_fn()
        busy = self._busy(now)
        if busy:
            return _rejected(busy)
        schedule = self.schedules.current()
        plan = schedule.get("upload") or {}
        max_hours = params.get("max_hours", plan.get("max_hours", 7))
        bwlimit = params.get("bwlimit", plan.get("bwlimit", ""))
        problems = []
        if (isinstance(max_hours, bool) or not isinstance(max_hours, (int, float))
                or not 0.5 <= float(max_hours) <= 12):
            problems.append("max_hours 必须在 0.5–12 之间")
        if not isinstance(bwlimit, str) or not bc_schedule.BW_LIMIT_RE.match(bwlimit):
            problems.append("bwlimit 不符合 rclone 限速语法（示例：5M、01:00,off 06:00,3M）")
        if problems:
            return _rejected("；".join(problems), problems=problems)
        info = self._refresh_inputs()
        if not info.get("outbox"):
            return _rejected("outbox 没有待传包，先把待传的包打好")
        result = self.launch_upload(source="user", max_hours=max_hours,
                                    bwlimit=bwlimit, now=now)
        if not result["ok"]:
            return _failed("启动上传失败：%s" % result["error"])
        window = bc_schedule.window_for(now, plan)
        if window is not None:
            self.jobs.mark_attempt("upload", window["date"], "网页立即上传", now)
        self.jobs.save()
        return _done("已开始上传（--max-hours %s，--bwlimit %s）"
                     % (format_hours(max_hours), bwlimit or "不限"),
                     pid=result["pid"], max_hours=max_hours,
                     bwlimit=bwlimit, argv=result["argv"])

    # -- stop_upload ----------------------------------------------------
    def _cancel_upload_retries(self, now):
        """用户点了停止：别再让调度器自动把上传拉起来。

        作废：卡住重试的待办（pending_retry）、退避（backoff）、这趟启动的自动重试
        （pending_confirm 的 retry），并把本窗口记成"已尝试"，同一 tick 也不会再走
        正常启动/补启动（要马上再传只能用网页的"立即上传"）。
        """
        changed = False
        if self.jobs.pending_retry():
            changed = self.jobs.clear_pending_retry() or changed
        if self.jobs.cancel_confirm_retry("upload"):
            changed = True
        if self.jobs.clear_backoff("upload"):
            changed = True
        try:
            schedule = self.schedules.current() or {}
            window = bc_schedule.window_for(now, schedule.get("upload") or {})
        except Exception:  # noqa: BLE001 - 计划读不了也要把自动重试停掉
            if self.logger is not None:
                self.logger.exception("读取计划失败")
            window = None
        if window is not None:
            self.jobs.mark_attempt("upload", window["date"],
                                   "用户停止上传，本窗口不再自动启动", now)
            self.jobs.mark_catchup(window["date"], "用户停止上传，本窗口不补启动", now)
            changed = True
        if changed:
            self.jobs.save()
        return changed

    def stop_upload(self, params):
        gate = self._gate_reason()
        if gate:
            return _rejected(gate)
        now = self.now_fn()
        # 按容器 ID 停（名字也能停，但 ID 更不容易撞上重建中的容器）
        container_id = None
        finder = getattr(self.hooks, "container_id", None)
        if finder is not None:
            try:
                container_id = finder("uploader")
            except Exception:  # noqa: BLE001 - None/异常都按"查不到"处理，下面再判断
                if self.logger is not None:
                    self.logger.exception("查找 uploader 容器失败")
        probe = self._probe("uploader")
        if probe is None and container_id is None:
            return _failed("无法确认容器状态（docker ps 失败），稍后再试")
        confirm = self.jobs.pending_confirm()
        starting = bool(confirm and confirm.get("kind") == "upload")
        if container_id is None and not probe:
            if starting or self._lock_busy("upload"):
                # 调度器/兜底刚发起、容器还没出现在 docker ps 里：明确拒绝，别假装没有上传；
                # 同时取消这趟启动的自动重试（用户要停，让位后也不要再自动起来）。
                self._cancel_upload_retries(now)
                return _rejected("上传正在启动，稍后再停")
            if self.jobs.pending_retry():
                self._cancel_upload_retries(now)
                return _done("上传已停止，正在等它退出（容器已不在）")
            self._cancel_upload_retries(now)
            return _done("当前没有正在运行的上传")
        if container_id is None:
            return _failed("docker ps 里找不到 uploader 容器，停不下来；请到 NAS 上看一下")
        result = self.runner.run(
            [self.cfg.docker_bin(), "stop", container_id], timeout=180)
        text = result.text()
        if not result.ok and "No such container" not in text:
            detail = "；".join(text.strip().splitlines()[-3:]) or ("退出码 %s" % result.rc)
            return _failed("停止上传失败：%s" % detail)
        # 停成功了：卡住重试、退避、这趟启动的自动重试全部作废，否则会被重新拉起来。
        self._cancel_upload_retries(now)
        started_at = None
        getter = getattr(self.hooks, "current_upload_started_at", None)
        if getter is not None:
            try:
                started_at = getter()
            except Exception:  # noqa: BLE001
                started_at = None
        if started_at:
            self.jobs.add_override("upload", started_at, "stopped",
                                   "用户在网页上停止上传", now)
        else:
            # 日志段还没写出来（或拿到的还是上一趟）：按本次 active 的启动时刻认领，
            # 轮到它之后开始的那条 run 再标 stopped，不会标到上一趟。
            entry = self.jobs.active("upload")
            launch_at = (entry or {}).get("at")
            if launch_at:
                self.jobs.add_override("upload", None, "stopped",
                                       "用户在网页上停止上传", now,
                                       not_before=launch_at)
        # 刚停过容器：探测缓存作废；不立即清 active，等包装器退出后由回收清（互斥在 wrapper 锁上）
        invalidate = getattr(self.hooks, "invalidate_probe", None)
        if invalidate is not None:
            try:
                invalidate("uploader")
            except Exception:  # noqa: BLE001
                pass
        self.jobs.save()
        if self.logger is not None:
            self.logger.info("已按用户请求停止上传容器 %s", container_id)
        return _done("已停止上传（容器 %s）" % container_id)

    # -- run_pack_now ---------------------------------------------------
    def run_pack_now(self, params):
        gate = self._gate_reason()
        if gate:
            return _rejected(gate)
        now = self.now_fn()
        busy = self._busy(now)
        if busy:
            return _rejected(busy)
        package = params.get("package")
        info = self._refresh_inputs()
        packages = info.get("packages") or []
        if package is not None:
            problem = package_problem(package)
            if problem:
                return _rejected(problem)
            record = None
            for item in packages:
                if item.get("name") == package:
                    record = item
                    break
            if record is None:
                return _rejected("没有这个包：%s" % package)
            state = record.get("state")
            if state not in ("to_pack", "failed"):
                return _rejected("包 %s 现在是「%s」，不能打包"
                                 % (package, STATE_TEXT.get(state, state)))
        else:
            auto_skip = bool(self.cfg.get("auto_skip_bad_package", True))
            package, _skipped, reason = pack_candidate(packages, auto_skip)
            if package is None:
                return _rejected(reason or "没有待打包的包")
        result = self.launch_pack(package, source="user", now=now)
        if not result["ok"]:
            return _failed("启动打包失败：%s" % result["error"])
        return _done("已开始打包 %s" % package, pid=result["pid"],
                     package=package, argv=result["argv"])
