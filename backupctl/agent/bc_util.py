"""通用小工具：时间、原子写 JSON、日志脱敏、文件尾巴读取。

只用 Python 3.8 标准库；时区固定 +08:00（NAS 时区，见接口约定 §2）。
"""
from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from datetime import datetime, timedelta, timezone

TZ = timezone(timedelta(hours=8))

# 日志脱敏：整行含这些词的丢掉；URL 的 ? 之后一律替换成 ?…
SENSITIVE_WORDS = ("cookie", "token", "authorization", "password", "passwd", "secret")

_HHMM_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


def now() -> datetime:
    """当前时间（+08:00）。测试里可以替换这个函数或传 now_fn。"""
    return datetime.now(TZ)


def iso(dt: datetime) -> str:
    """ISO8601，带 +08:00 时区，秒精度。"""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ)
    return dt.astimezone(TZ).replace(microsecond=0).isoformat()


def parse_iso(text):
    """解析 ISO8601；支持 Z 后缀；无时区的按 +08:00 处理。解析不了返回 None。"""
    if not isinstance(text, str):
        return None
    raw = text.strip()
    if not raw:
        return None
    if raw.endswith("Z") or raw.endswith("z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ)
    return dt.astimezone(TZ)


def parse_hhmm(text):
    """'19:30' -> (19, 30)；非法返回 None。"""
    if not isinstance(text, str):
        return None
    m = _HHMM_RE.match(text.strip())
    if not m:
        return None
    hour, minute = int(m.group(1)), int(m.group(2))
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None
    return hour, minute


def at_time(day: datetime, hour: int, minute: int) -> datetime:
    """把 day 的日期换成当天的 hour:minute（保持 +08:00 时区）。"""
    return day.astimezone(TZ).replace(hour=hour, minute=minute, second=0, microsecond=0)


def read_json(path, default=None):
    """读 JSON；文件不存在或损坏返回 default。"""
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def json_text(obj, indent=2) -> str:
    return json.dumps(obj, ensure_ascii=False, indent=indent)


def ensure_dir(path, mode=0o755):
    if path and not os.path.isdir(path):
        os.makedirs(path, mode=mode, exist_ok=True)
    return path


def _chmod_quiet(path, mode):
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def atomic_write_text(path, text, mode=0o644):
    """同目录写 .tmp 再 os.replace，保证读者永远看到完整文件。"""
    directory = os.path.dirname(os.path.abspath(path)) or "."
    ensure_dir(directory)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        _chmod_quiet(path, mode)
    except BaseException:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def atomic_write_json(path, obj, mode=0o644, indent=2):
    atomic_write_text(path, json_text(obj, indent=indent) + "\n", mode=mode)


def atomic_copy(src, dst, mode=0o644):
    """逐字节复制（先写同目录 .tmp 再 replace），用于 batches 历史版本。"""
    with open(src, "rb") as fh:
        data = fh.read()
    directory = os.path.dirname(os.path.abspath(dst)) or "."
    ensure_dir(directory)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, dst)
        _chmod_quiet(dst, mode)
    except BaseException:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def write_json_if_changed(path, obj, mode=0o644) -> bool:
    """内容没变就不写，避免每轮刷新都改 mtime（网页缓存靠 mtime 失效）。"""
    text = json_text(obj) + "\n"
    try:
        with open(path, "r", encoding="utf-8") as fh:
            if fh.read() == text:
                return False
    except OSError:
        pass
    atomic_write_text(path, text, mode=mode)
    return True


def write_status_json(path, obj, mode=0o644) -> bool:
    """状态文件专用：除 generated_at 外内容没变就不重写（保留旧时间戳）。"""
    existing = read_json(path, None)
    if isinstance(existing, dict) and isinstance(obj, dict):
        old = dict(existing)
        new = dict(obj)
        old.pop("generated_at", None)
        new.pop("generated_at", None)
        if old == new:
            return False
    return write_json_if_changed(path, obj, mode=mode)


def redact_lines(lines):
    """日志尾巴脱敏：删敏感整行；URL 查询串替换为 ?…。"""
    out = []
    for line in lines:
        if not isinstance(line, str):
            line = str(line)
        low = line.lower()
        if any(word in low for word in SENSITIVE_WORDS):
            continue
        q = line.find("?")
        if q >= 0:
            line = line[:q] + "?…"
        out.append(line.rstrip("\r\n"))
    return out


def tail_lines(path, count):
    """读文件最后 count 行；文件很大时从尾部读，避免整个读进内存。"""
    if not path or count <= 0:
        return []
    try:
        size = os.path.getsize(path)
    except OSError:
        return []
    if size <= 0:
        return []
    block = 64 * 1024
    try:
        with open(path, "rb") as fh:
            if size <= block * 4:
                data = fh.read()
            else:
                data = b""
                pos = size
                while pos > 0 and data.count(b"\n") <= count:
                    step = min(block, pos)
                    pos -= step
                    fh.seek(pos)
                    data = fh.read(step) + data
    except OSError:
        return []
    text = data.decode("utf-8", errors="replace")
    lines = text.splitlines()
    return lines[-count:] if count < len(lines) else lines


def human_bytes(num):
    """字节数转成人话，只用于通知/日志文字。"""
    try:
        value = float(num)
    except (TypeError, ValueError):
        return "-"
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(value) < 1024.0 or unit == "TiB":
            if unit == "B":
                return "%d B" % int(value)
            return "%.1f %s" % (value, unit)
        value /= 1024.0
    return "-"


def dir_size(path, skip_names=(), deadline=None, time_fn=None):
    """递归统计目录的字节数和文件数；跳过指定目录名；可传 deadline 提前中止。

    返回 (bytes, files)；deadline 超时抛 TimeoutError。
    """
    total_bytes = 0
    total_files = 0
    stack = [path]
    while stack:
        if deadline is not None and time_fn is not None and time_fn() > deadline:
            raise TimeoutError("directory scan timed out")
        current = stack.pop()
        try:
            entries = list(os.scandir(current))
        except OSError:
            continue
        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    if entry.name in skip_names or _match_skip_prefix(entry.name, skip_names):
                        continue
                    stack.append(entry.path)
                elif entry.is_file(follow_symlinks=False):
                    total_files += 1
                    total_bytes += entry.stat(follow_symlinks=False).st_size
            except OSError:
                continue
    return total_bytes, total_files


def _match_skip_prefix(name, skip_names):
    for pattern in skip_names:
        if pattern.endswith("*") and name.startswith(pattern[:-1]):
            return True
    return False


def file_stamp(path):
    """(dev, inode, size, mtime) 或 None；解析日志增量用。"""
    try:
        st = os.stat(path)
    except OSError:
        return None
    return (getattr(st, "st_dev", 0), getattr(st, "st_ino", 0), st.st_size, st.st_mtime)


def safe_div(a, b):
    try:
        if b:
            return a / b
    except ZeroDivisionError:
        pass
    return None


def log_timestamp():
    return now().strftime("%Y-%m-%d %H:%M:%S")


def percent(done, total):
    try:
        if total:
            return round(done * 100.0 / total, 1)
    except ZeroDivisionError:
        pass
    return None


def which_or_default(path_value, fallback):
    """配置里的可执行文件路径不存在时退到 fallback（测试/便携环境用）。"""
    if path_value:
        return path_value
    return fallback


def is_posix():
    return sys.platform != "win32"
