"""所有外部命令的唯一出口。

调度器不直接 subprocess.run：一层 CommandRunner 让测试可以完全离线运行，
也方便统一加超时、统一记录（不记录敏感输出）。
"""
from __future__ import annotations

import subprocess
import time


class CommandResult:
    __slots__ = ("args", "rc", "out", "err", "elapsed", "timed_out")

    def __init__(self, args, rc, out="", err="", elapsed=0.0, timed_out=False):
        self.args = list(args) if args else []
        self.rc = rc
        self.out = out or ""
        self.err = err or ""
        self.elapsed = elapsed
        self.timed_out = timed_out

    @property
    def ok(self):
        return self.rc == 0 and not self.timed_out

    def text(self):
        return (self.out or "") + ("\n" + self.err if self.err else "")

    def __repr__(self):
        return "<CommandResult rc=%r timed_out=%r args=%r>" % (
            self.rc, self.timed_out, self.args[:3])


class CommandRunner:
    """带超时地跑命令；任何异常都转成 CommandResult，不往调用者抛。"""

    def __init__(self, default_timeout=60, logger=None, env=None):
        self.default_timeout = default_timeout
        self.logger = logger
        self.env = env

    def run(self, args, cwd=None, timeout=None, ok_codes=(0,), input_text=None):
        args = [str(a) for a in args]
        limit = timeout if timeout is not None else self.default_timeout
        started = time.monotonic()
        if self.logger is not None:
            self.logger.debug("run: %s (cwd=%s, timeout=%ss)", " ".join(args), cwd, limit)
        try:
            proc = subprocess.run(
                args,
                cwd=cwd,
                timeout=limit,
                input=input_text,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=self.env,
            )
            elapsed = time.monotonic() - started
            return CommandResult(args, proc.returncode, proc.stdout, proc.stderr, elapsed)
        except subprocess.TimeoutExpired as exc:
            elapsed = time.monotonic() - started
            out = _as_text(exc.stdout)
            err = _as_text(exc.stderr)
            return CommandResult(args, -1, out, (err + "\n命令超时").strip(), elapsed, timed_out=True)
        except FileNotFoundError as exc:
            return CommandResult(args, 127, "", "找不到命令：%s" % exc, time.monotonic() - started)
        except OSError as exc:
            return CommandResult(args, -1, "", "执行失败：%s" % exc, time.monotonic() - started)


def _as_text(value):
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)
