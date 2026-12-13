#!/usr/bin/env python3
"""网盘备份网页后端（B）。

本模块只做三件事（接口约定 §4）：

1. 只读 ``BACKUP_STATUS_DIR``（默认 ``/backupctl/status``）下调度器写出的状态
   文件，按 mtime 做 5 秒内存缓存，给网页提供 ``/api/backup/*`` 的 GET 接口；
2. 把网页的写操作（POST ``/api/backup/request``）做轻校验后写成
   ``BACKUP_REQUEST_DIR``（默认 ``/backupctl/requests``）里的请求文件，由 NAS 上
   的调度器（A）轮询处理；
3. 给总览补上刷下行的今日/当月上下行比例。

设计约束：
- 不执行任何命令、不接触 NAS 凭据，只读写两个挂载目录里的 JSON；
- 状态文件缺失/损坏/超大都不抛异常，按约定返回可显示的 JSON；
- 本模块的任何异常都在边界捕获，绝不影响 traffic.py 的下载线程和其他 API；
- 只使用 Python 标准库。
"""

from __future__ import annotations

import collections
import copy
import datetime as dt
import json
import logging
import os
import re
import secrets
import stat
import threading
import time
import urllib.parse
from typing import Any, Callable, Mapping, Optional

SCHEMA = 1

# 状态文件内存缓存时长（秒）。文件 mtime 变化会立刻失效，TTL 用来兜住
# “文件晚一点才出现”“目录里新增日期”这类不改变已有文件 mtime 的情况。
CACHE_TTL = 5.0

# 调度器超过这么久没有心跳就算离线（约定 §4）。
OFFLINE_SECONDS = 180

# 单个状态文件上限；超过就拒读（约定 §4）。
MAX_STATE_BYTES = 20 * 1024 * 1024

# 请求文件上限（约定 §3：调度器会拒绝 > 256 KiB 的请求，网页这边提前挡住）。
MAX_REQUEST_BYTES = 256 * 1024

# 未处理请求超过这个数时新请求直接 503（约定 §4）。
PENDING_LIMIT = 50

# 同一 IP 每分钟最多 30 个 POST（约定 §4）。
POST_RATE_LIMIT = 30
POST_RATE_WINDOW = 60.0

DEFAULT_STATUS_DIR = "/backupctl/status"
DEFAULT_REQUEST_DIR = "/backupctl/requests"

# 本地时区（NAS 与容器都固定 Asia/Shanghai）；naive 时间按它解释。
LOCAL_TZ = dt.timezone(dt.timedelta(hours=8), "Asia/Shanghai")

# 包名（约定 §3.2）。
PACKAGE_RE = re.compile(r"^(full|inc)-[a-z0-9][a-z0-9-]*$")
PACKAGE_MAX_LEN = 64
ENTRY_MAX_LEN = 512

# 请求 id：<YYYYMMDD-HHMMSS>-<8 位随机 hex>（约定 §3）。
REQUEST_ID_RE = re.compile(r"^(\d{8})-(\d{6})-([0-9a-f]{8})$")
# batches 历史版本 id / apply_batches 的 base_version。
VERSION_RE = re.compile(r"^\d{8}-\d{6}$")

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")

# rclone 限速语法（约定 §6）。
BW_LIMIT_RE = re.compile(
    r"^(|[0-9]+(\.[0-9]+)?[KMG]?|([0-9]{2}:[0-9]{2},(off|[0-9]+(\.[0-9]+)?[KMG]?)\s*){1,6})$"
)

# 健康灯等级，数字越大越严重；grey（未知/未启用）不参与 overall 计算。
LEVELS = {"green": 0, "yellow": 1, "red": 2}
LEVEL_UNKNOWN = "grey"

# 动作白名单及首次可用的期号（约定 §3.1）。B 只用来判断“认不认识”，
# 期号由调度器判断，B 不做期号过滤。
ACTIONS: dict[str, int] = {
    "ack_alert": 1,
    "run_path_check": 1,
    "test_notify": 1,
    "run_cookie_check": 1,
    "validate_batches": 2,
    "apply_batches": 2,
    "rollback_batches": 2,
    "set_share_mounted": 2,
    "set_excluded": 2,
    "skip_package": 2,
    "set_schedule": 3,
    "pause": 3,
    "resume": 3,
    "run_upload_now": 3,
    "stop_upload": 3,
    "run_pack_now": 3,
    "run_remote_list": 4,
    "run_spotcheck": 4,
}

# 直接读文件原样返回的 GET 路径。
STATE_FILES = {
    "packages": "packages.json",
    "tree": "tree.json",
    "storage": "storage.json",
    "health": "health.json",
    "schedule": "schedule.json",
    "log": "log_tail.json",
}

log = logging.getLogger("backup")


def error_text(exc: BaseException) -> str:
    """把异常转成一句可读的中文/英文文本，避免日志里出现空字符串。"""
    text = str(exc).strip()
    return text or exc.__class__.__name__


def _reject_constant(value: str) -> Any:
    """JSON 里的 NaN/Infinity 不是合法数值，统一当损坏处理。"""
    raise ValueError(f"非法数字 {value}")


def _json_loads(raw: bytes) -> Any:
    return json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)


def parse_iso(value: Any) -> Optional[dt.datetime]:
    """解析 A 写的 ISO8601 时间；解析不了返回 None。

    A 固定写带 +08:00 的时间。为容错也接受结尾 Z，以及没有时区的时间
    （按 Asia/Shanghai 解释）。
    """
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=LOCAL_TZ)
    return parsed


def _format_when(value: Optional[dt.datetime]) -> str:
    """给“最后心跳”用的短时间显示：11-23 09:30:00。"""
    if value is None:
        return "未知"
    return value.astimezone(LOCAL_TZ).strftime("%m-%d %H:%M:%S")


# 联动窗口最多认这么远的将来（调度器时钟快很多时不拿它算计划）
LINK_FUTURE_LIMIT = 24 * 3600


def build_uplink_plan(overview: Any, now: dt.datetime) -> dict[str, Any]:
    """把调度器的 `overview.tonight.upload` 归一成"今晚要传什么、多快"。

    返回给刷下行 traffic.py 做预估上行联动（只读，不写任何东西）：

    - ``available``：调度器在线且数据新鲜（心跳 ≤ 180 秒，和 overview 的健康灯同口径）；
    - ``active``：确实有包要传、没暂停、有窗口和速度；
    - ``window``：绝对时刻 ``{"start": ISO, "end": ISO, "max_hours": num, "running": bool}``；
      正在传时 start 是这次上传的开始时刻，否则是计划里的下一次开始时刻；
    - ``rate_bytes_per_s``：近 7 晚实测平均速度（调度器算的）；没有历史就用当前速度；
    - ``planned_bytes``：还要往上传的字节数（已传部分已扣掉）。
    ``available`` 为假时，traffic.py 退回手动填的预估上行值。
    """
    payload: dict[str, Any] = {
        "schema": SCHEMA,
        "generated_at": now.astimezone(LOCAL_TZ).isoformat(timespec="seconds"),
        "available": False,
        "reason": None,
        "active": False,
        "paused": False,
        "has_packages": False,
        "running": False,
        "window": None,
        "rate_bytes_per_s": None,
        "planned_bytes": None,
        "packages": [],
        "source": "agent",
    }
    if not isinstance(overview, dict):
        payload["reason"] = "没有调度器状态"
        return payload
    agent = overview.get("agent") if isinstance(overview.get("agent"), dict) else {}
    generated = parse_iso(overview.get("generated_at"))
    heartbeat = parse_iso(agent.get("heartbeat_at")) if agent else None
    stamps = [stamp for stamp in (generated, heartbeat) if stamp is not None]
    if not stamps:
        payload["reason"] = "调度器状态里没有时间"
        return payload
    if any((now - stamp).total_seconds() > OFFLINE_SECONDS for stamp in stamps):
        payload["reason"] = "调度器离线（最后心跳 %s）" % _format_when(
            heartbeat or generated
        )
        return payload
    if any((stamp - now).total_seconds() > LINK_FUTURE_LIMIT for stamp in stamps):
        payload["reason"] = "调度器时间比网页快太多，先不用联动数据"
        return payload
    payload["available"] = True

    tonight = (overview.get("tonight") or {}).get("upload") or {}
    running = overview.get("running") or {}
    if not isinstance(tonight, dict) or not isinstance(running, dict):
        payload["reason"] = "调度器状态格式不对"
        return payload
    packages = [str(name) for name in (tonight.get("packages") or []) if name]
    running_up = running.get("kind") == "upload"
    paused = bool(tonight.get("paused"))
    has_packages = bool(packages) or running_up
    payload.update({
        "paused": paused,
        "has_packages": has_packages,
        "running": running_up,
        "packages": packages,
    })

    # "今晚会不会传"：新调度器直接给 active；老调度器按 有包且没暂停 推断。
    active_flag = tonight.get("active")
    if not isinstance(active_flag, bool):
        active_flag = bool(packages) and not paused

    rate = tonight.get("est_bytes_per_s")
    if not isinstance(rate, int) or isinstance(rate, bool) or rate <= 0:
        rate = running.get("bytes_per_s") if running_up else None
    if not isinstance(rate, int) or isinstance(rate, bool) or rate <= 0:
        rate = None

    start: Optional[dt.datetime] = None
    if running_up:
        start = parse_iso(running.get("started_at"))
    if start is None:
        start = parse_iso(tonight.get("at"))

    planned = tonight.get("est_bytes")
    planned_bytes: Optional[int] = None
    if isinstance(planned, int) and not isinstance(planned, bool):
        planned_bytes = max(0, int(planned))
        if running_up:
            done = running.get("done_bytes")
            if isinstance(done, int) and not isinstance(done, bool) and done > 0:
                planned_bytes = max(0, planned_bytes - done)

    max_hours = tonight.get("max_hours")
    if not isinstance(max_hours, (int, float)) or isinstance(max_hours, bool):
        max_hours = 7
    max_hours = float(max_hours)

    payload.update({
        "rate_bytes_per_s": rate,
        "planned_bytes": planned_bytes,
    })
    if not (active_flag and not paused and has_packages):
        payload["reason"] = tonight.get("reason") or None
        return payload
    if start is None or rate is None:
        payload["reason"] = "调度器还没算出上传窗口或速度"
        return payload
    if planned_bytes is not None and planned_bytes <= 0:
        payload["reason"] = "没有需要再传的字节"
        return payload

    end = start + dt.timedelta(hours=max_hours)
    if planned_bytes is not None:
        # 按预估字节和速度算出真实会传多久：包少时窗口提前结束，
        # 免得刷下行按整晚估算多下。
        finish = start + dt.timedelta(seconds=planned_bytes / float(rate))
        end = min(end, finish)
    end = max(end, now)
    if end <= now:
        payload["reason"] = "这次上传已经结束"
        return payload
    payload["active"] = True
    payload["window"] = {
        "start": start.astimezone(LOCAL_TZ).isoformat(timespec="seconds"),
        "end": end.astimezone(LOCAL_TZ).isoformat(timespec="seconds"),
        "max_hours": max_hours,
        "running": running_up,
    }
    return payload


class BackupValidationError(ValueError):
    """网页提交的请求参数不合法（返回 400，文案直接给用户看）。"""


# ---------------------------------------------------------------------------
# 参数校验
# ---------------------------------------------------------------------------


def _field(params: Mapping[str, Any], key: str, label: str) -> Any:
    if key not in params:
        raise BackupValidationError(f"缺少参数 {label}")
    return params[key]


def _as_str(
    value: Any,
    label: str,
    *,
    max_len: int = 200,
    allow_empty: bool = False,
) -> str:
    if not isinstance(value, str):
        raise BackupValidationError(f"{label}必须是字符串")
    text = value
    if not allow_empty and not text.strip():
        raise BackupValidationError(f"{label}不能为空")
    if len(text) > max_len:
        raise BackupValidationError(f"{label}太长（最多 {max_len} 个字符）")
    if any(ord(ch) < 32 for ch in text):
        raise BackupValidationError(f"{label}含有控制字符")
    return text


def _as_bool(value: Any, label: str) -> bool:
    if not isinstance(value, bool):
        raise BackupValidationError(f"{label}必须是 true 或 false")
    return value


def _as_int(value: Any, label: str, minimum: int, maximum: int) -> int:
    # bool 是 int 的子类，要单独排除，否则 true 会被当成 1。
    if isinstance(value, bool) or not isinstance(value, int):
        raise BackupValidationError(f"{label}必须是整数")
    if not (minimum <= value <= maximum):
        raise BackupValidationError(f"{label}必须在 {minimum}–{maximum} 之间")
    return value


def _as_number(
    value: Any, label: str, minimum: float, maximum: float
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BackupValidationError(f"{label}必须是数字")
    number = float(value)
    if number != number or number in (float("inf"), float("-inf")):
        raise BackupValidationError(f"{label}必须是有限数字")
    if not (minimum <= number <= maximum):
        raise BackupValidationError(f"{label}必须在 {minimum}–{maximum} 之间")
    return number


def validate_hhmm(value: Any, label: str) -> str:
    if not isinstance(value, str) or not HHMM_RE.match(value):
        raise BackupValidationError(f"{label}必须是 HH:MM（00:00-23:59）")
    return value


def validate_bwlimit(value: Any, label: str = "限速") -> str:
    if not isinstance(value, str):
        raise BackupValidationError(f"{label}必须是字符串")
    if not BW_LIMIT_RE.match(value):
        raise BackupValidationError(
            f"{label}格式不对：留空表示不限，或填 5M、1.5M、01:00,off 06:00,3M"
        )
    return value


def validate_package_name(value: Any, label: str = "包名") -> str:
    if not isinstance(value, str):
        raise BackupValidationError(f"{label}必须是字符串")
    if len(value) > PACKAGE_MAX_LEN:
        raise BackupValidationError(f"{label}太长（最多 {PACKAGE_MAX_LEN} 个字符）")
    if not PACKAGE_RE.match(value):
        raise BackupValidationError(
            f"{label}不合法：{value!r}（应形如 full-photo-01，只用小写字母、数字和连字符）"
        )
    return value


def validate_share_name(value: Any, label: str = "共享名") -> str:
    if not isinstance(value, str):
        raise BackupValidationError(f"{label}必须是字符串")
    if not value.strip():
        raise BackupValidationError(f"{label}不能为空")
    if len(value) > 64:
        raise BackupValidationError(f"{label}太长（最多 64 个字符）")
    if "/" in value or "\\" in value or value in (".", ".."):
        raise BackupValidationError(f"{label}不能包含斜杠")
    if any(ord(ch) < 32 for ch in value):
        raise BackupValidationError(f"{label}含有控制字符")
    return value


def validate_entry_path(value: Any, label: str = "条目路径") -> str:
    """条目是相对共享根目录的路径，用 / 分隔（约定 §3.2）。"""
    if not isinstance(value, str):
        raise BackupValidationError(f"{label}必须是字符串")
    if not value:
        raise BackupValidationError(f"{label}不能为空")
    if len(value) > ENTRY_MAX_LEN:
        raise BackupValidationError(f"{label}太长（最多 {ENTRY_MAX_LEN} 个字符）")
    if "\\" in value:
        raise BackupValidationError(f"{label}不能包含反斜杠：{value!r}")
    if value.startswith("/"):
        raise BackupValidationError(f"{label}不能以 / 开头：{value!r}")
    if any(ord(ch) < 32 for ch in value):
        raise BackupValidationError(f"{label}含有控制字符")
    parts = value.split("/")
    for part in parts:
        if part in ("", ".", ".."):
            raise BackupValidationError(f"{label}含有空段或 . / ..：{value!r}")
    return value


def _entries_overlap(a: str, b: str) -> bool:
    """两个条目是否重叠：相同，或一个是另一个的前缀目录。"""
    if a == b:
        return True
    return a.startswith(b + "/") or b.startswith(a + "/")


def validate_batches(obj: Any) -> None:
    """轻校验一整套 batches 对象（结构、包名、条目路径、重叠）。

    只做网页能提前发现的问题；路径是否存在、已传包不可改、pack.py plan
    这些只有 NAS 上才能做的检查留给调度器（A）。
    """
    if not isinstance(obj, dict):
        raise BackupValidationError("batches 必须是对象")
    shares = obj.get("shares")
    if not isinstance(shares, list) or not shares:
        raise BackupValidationError("batches.shares 必须是非空数组")
    share_set: set[str] = set()
    for share in shares:
        name = validate_share_name(share, "batches.shares 里的共享名")
        if name in share_set:
            raise BackupValidationError(f"batches.shares 里共享名重复：{name}")
        share_set.add(name)

    full = obj.get("full")
    if not isinstance(full, dict):
        raise BackupValidationError("batches.full 必须是对象（包名 → 条目数组）")

    all_entries: list[tuple[str, str]] = []  # (包名, 条目)
    for name, entries in full.items():
        package = validate_package_name(name)
        if not isinstance(entries, list):
            raise BackupValidationError(f"包 {package} 的条目必须是数组")
        seen: set[str] = set()
        for entry in entries:
            path = validate_entry_path(entry, f"包 {package} 的条目")
            first = path.split("/", 1)[0]
            if first not in share_set:
                raise BackupValidationError(
                    f"包 {package} 的条目 {path!r} 不在 shares 里（第一段必须是共享名）"
                )
            if path in seen:
                raise BackupValidationError(f"包 {package} 里条目重复：{path}")
            seen.add(path)
            all_entries.append((package, path))

    # 包之间、包内条目不得重叠（前缀目录关系）。
    for i in range(len(all_entries)):
        package_a, path_a = all_entries[i]
        for j in range(i + 1, len(all_entries)):
            package_b, path_b = all_entries[j]
            if _entries_overlap(path_a, path_b):
                where = (
                    f"包 {package_a} 内部"
                    if package_a == package_b
                    else f"包 {package_a} 和 {package_b} 之间"
                )
                raise BackupValidationError(
                    f"{where}条目不重叠失败：{path_a!r} 与 {path_b!r}"
                )


def _minutes(hhmm: str) -> int:
    hour, minute = hhmm.split(":")
    return int(hour) * 60 + int(minute)


def _window_contains(start_minutes: int, end_minutes: int, point: int) -> bool:
    """上传窗口 [start, end) 是否包含某个时刻；支持跨午夜。"""
    if start_minutes == end_minutes:
        return False
    if start_minutes < end_minutes:
        return start_minutes <= point < end_minutes
    return point >= start_minutes or point < end_minutes


def validate_schedule(obj: Any) -> None:
    """校验上传/打包计划（约定 §6）。

    B 只做取值和结构检查；是否与现状一致、期号够不够由 A 判断。
    """
    if not isinstance(obj, dict):
        raise BackupValidationError("schedule 必须是对象")

    def section(key: str, label: str) -> dict[str, Any]:
        value = obj.get(key)
        if not isinstance(value, dict):
            raise BackupValidationError(f"schedule.{key}（{label}）必须是对象")
        return value

    def days(value: Any, label: str) -> list[int]:
        if not isinstance(value, list) or not value:
            raise BackupValidationError(f"{label}必须是非空数组（1=周一 … 7=周日）")
        seen: set[int] = set()
        for day in value:
            checked = _as_int(day, label, 1, 7)
            if checked in seen:
                raise BackupValidationError(f"{label}里有重复的星期 {checked}")
            seen.add(checked)
        return list(seen)

    upload = section("upload", "上传")
    _as_bool(_field(upload, "enabled", "upload.enabled"), "upload.enabled")
    upload_start = validate_hhmm(
        _field(upload, "start", "upload.start"), "upload.start"
    )
    max_hours = _as_number(
        _field(upload, "max_hours", "upload.max_hours"), "upload.max_hours", 0.5, 12
    )
    upload_days = days(_field(upload, "days", "upload.days"), "upload.days")
    _as_int(
        _field(upload, "max_packages", "upload.max_packages"),
        "upload.max_packages",
        0,
        10,
    )
    if "bwlimit" in upload:
        validate_bwlimit(upload.get("bwlimit"), "upload.bwlimit")

    pack = section("pack", "打包")
    _as_bool(_field(pack, "enabled", "pack.enabled"), "pack.enabled")
    pack_start = validate_hhmm(_field(pack, "start", "pack.start"), "pack.start")
    pack_days = days(_field(pack, "days", "pack.days"), "pack.days")
    _as_int(
        _field(pack, "max_pending", "pack.max_pending"), "pack.max_pending", 1, 5
    )

    inc = section("inc", "增量")
    _as_bool(_field(inc, "enabled", "inc.enabled"), "inc.enabled")
    _as_int(
        _field(inc, "day_of_month", "inc.day_of_month"),
        "inc.day_of_month",
        1,
        31,
    )
    validate_hhmm(_field(inc, "start", "inc.start"), "inc.start")

    remote_list = section("remote_list", "远端清单")
    _as_bool(
        _field(remote_list, "enabled", "remote_list.enabled"), "remote_list.enabled"
    )
    _as_int(
        _field(remote_list, "weekday", "remote_list.weekday"),
        "remote_list.weekday",
        1,
        7,
    )
    validate_hhmm(_field(remote_list, "start", "remote_list.start"), "remote_list.start")

    spotcheck = section("spotcheck", "抽查")
    _as_bool(_field(spotcheck, "enabled", "spotcheck.enabled"), "spotcheck.enabled")
    _as_int(
        _field(spotcheck, "weekday", "spotcheck.weekday"), "spotcheck.weekday", 1, 7
    )
    if "nth" in spotcheck:
        _as_int(spotcheck.get("nth"), "spotcheck.nth", 1, 5)
    validate_hhmm(_field(spotcheck, "start", "spotcheck.start"), "spotcheck.start")

    if "pause_until" in obj:
        until = obj.get("pause_until")
        if until is not None:
            if not isinstance(until, str) or parse_iso(until) is None:
                raise BackupValidationError(
                    "schedule.pause_until 必须是 ISO 时间或 null"
                )
    if "paused_forever" in obj:
        _as_bool(obj.get("paused_forever"), "schedule.paused_forever")

    # 上传窗口与打包开始时刻不得重叠（只在两边都启用、且有共同的星期时检查）。
    upload_enabled = bool(upload.get("enabled"))
    pack_enabled = bool(pack.get("enabled"))
    if upload_enabled and pack_enabled and set(upload_days) & set(pack_days):
        start_minutes = _minutes(upload_start)
        end_minutes = (start_minutes + int(round(max_hours * 60))) % (24 * 60)
        if _window_contains(start_minutes, end_minutes, _minutes(pack_start)):
            raise BackupValidationError(
                "上传窗口（%s 起 %s 小时）与打包开始时间 %s 重叠，请错开"
                % (upload_start, ("%g" % max_hours), pack_start)
            )


def validate_action(action: Any, params: Any) -> tuple[str, dict[str, Any]]:
    """校验一个网页请求，返回 (action, params)。

    不合法时抛 BackupValidationError，文案直接展示给用户。
    """
    if not isinstance(action, str) or not action:
        raise BackupValidationError("action 必须是非空字符串")
    if action not in ACTIONS:
        raise BackupValidationError(f"未知操作：{action}")
    if params is None:
        params = {}
    if not isinstance(params, dict):
        raise BackupValidationError("params 必须是对象")

    if action == "ack_alert":
        _as_str(_field(params, "alert_id", "alert_id"), "alert_id", max_len=200)
        _as_int(_field(params, "hours", "hours"), "hours", 1, 168)

    elif action == "pause":
        until = _field(params, "until", "until")
        if until is not None:
            if not isinstance(until, str) or parse_iso(until) is None:
                raise BackupValidationError("until 必须是 ISO 时间或 null")

    elif action == "run_upload_now":
        if "max_hours" in params:
            _as_number(params.get("max_hours"), "max_hours", 0.5, 12)
        if "bwlimit" in params:
            validate_bwlimit(params.get("bwlimit"))

    elif action == "run_pack_now":
        if params.get("package") is not None:
            validate_package_name(params.get("package"))

    elif action == "validate_batches":
        validate_batches(_field(params, "batches", "batches"))

    elif action == "apply_batches":
        validate_batches(_field(params, "batches", "batches"))
        base_version = _as_str(
            _field(params, "base_version", "base_version"),
            "base_version",
            max_len=64,
        )
        if not VERSION_RE.match(base_version):
            raise BackupValidationError(
                "base_version 格式应为 YYYYMMDD-HHMMSS（用当前版本号）"
            )

    elif action == "rollback_batches":
        version = _as_str(
            _field(params, "version", "version"), "version", max_len=64
        )
        if not VERSION_RE.match(version):
            raise BackupValidationError("version 格式应为 YYYYMMDD-HHMMSS")

    elif action == "set_share_mounted":
        validate_share_name(_field(params, "share", "share"), "share")
        _as_bool(_field(params, "mounted", "mounted"), "mounted")

    elif action == "set_excluded":
        validate_entry_path(_field(params, "path", "path"), "path")
        _as_bool(_field(params, "excluded", "excluded"), "excluded")

    elif action == "skip_package":
        validate_package_name(_field(params, "package", "package"), "package")
        _as_bool(_field(params, "skip", "skip"), "skip")

    elif action == "set_schedule":
        validate_schedule(_field(params, "schedule", "schedule"))

    else:
        # 其余动作（run_path_check / test_notify / run_cookie_check /
        # resume / stop_upload / run_remote_list / run_spotcheck）没有参数。
        # 多余键忽略，兼容前端多传字段。
        pass

    return action, dict(params)


# ---------------------------------------------------------------------------
# 限流
# ---------------------------------------------------------------------------


class RateLimiter:
    """按 key（IP）的滑动窗口限流：窗口内最多 limit 次。"""

    def __init__(
        self,
        limit: int = POST_RATE_LIMIT,
        window: float = POST_RATE_WINDOW,
        clock: Optional[Callable[[], float]] = None,
    ):
        self._limit = max(1, int(limit))
        self._window = float(window)
        self._clock = clock or time.monotonic
        self._hits: dict[str, collections.deque[float]] = {}
        self._lock = threading.Lock()

    def allow(self, key: str) -> bool:
        now = self._clock()
        with self._lock:
            queue = self._hits.get(key)
            if queue is None:
                queue = collections.deque()
                self._hits[key] = queue
            cutoff = now - self._window
            while queue and queue[0] <= cutoff:
                queue.popleft()
            if len(queue) >= self._limit:
                return False
            queue.append(now)
            if len(self._hits) > 512:
                self._prune_locked(now)
            return True

    def _prune_locked(self, now: float) -> None:
        cutoff = now - self._window
        for key in list(self._hits):
            queue = self._hits[key]
            while queue and queue[0] <= cutoff:
                queue.popleft()
            if not queue:
                del self._hits[key]

    def reset(self) -> None:
        with self._lock:
            self._hits.clear()


# ---------------------------------------------------------------------------
# 同源检查
# ---------------------------------------------------------------------------


def check_same_origin(headers: Mapping[str, str]) -> tuple[bool, str]:
    """校验 POST 的 Origin/Referer 与 Host 同源（约定 §4）。

    Basic 认证的凭据会被浏览器自动带上，跨站页面也能发起请求，所以必须
    防 CSRF：有 Origin 就用 Origin，没有才看 Referer，两者都没有直接拒绝。
    返回 (是否通过, 失败原因)。
    """
    host_header = (headers.get("Host") or "").strip()
    if not host_header:
        return False, "缺少 Host 头，拒绝请求"

    origin = headers.get("Origin")
    if origin is not None:
        source = origin.strip()
        source_name = "Origin"
        if not source or source.lower() == "null":
            return False, "来源无效（Origin: null），拒绝请求"
    else:
        referer = headers.get("Referer")
        if not referer or not referer.strip():
            return False, "缺少 Origin 或 Referer，拒绝跨站请求"
        source = referer.strip()
        source_name = "Referer"

    try:
        source_url = urllib.parse.urlsplit(source)
    except ValueError:
        return False, f"{source_name} 不合法"
    if source_url.scheme not in ("http", "https") or not source_url.hostname:
        return False, f"{source_name} 不合法"

    try:
        target = urllib.parse.urlsplit("//" + host_header)
        target_host = target.hostname
        target_port = target.port or 80
        source_port = source_url.port or (
            443 if source_url.scheme == "https" else 80
        )
    except ValueError:
        return False, f"{source_name} 或 Host 里的端口不合法"

    if not target_host:
        return False, "Host 头不合法"
    if (
        source_url.hostname.lower() != target_host.lower()
        or source_port != target_port
    ):
        return False, "跨站请求被拒绝"
    return True, ""


# ---------------------------------------------------------------------------
# 主服务
# ---------------------------------------------------------------------------


Overall = str


class BackupService:
    """网盘备份的只读状态文件 + 写请求文件服务。

    ``ratio_provider`` 由 traffic.py 注入，返回
    ``{"today": float|None, "month": float|None, "target": float}``；
    不注入时 overview 的 ratio 为 null。
    """

    def __init__(
        self,
        status_dir: Optional[str] = None,
        request_dir: Optional[str] = None,
        ratio_provider: Optional[Callable[[], Optional[dict[str, Any]]]] = None,
        *,
        now_provider: Optional[Callable[[], dt.datetime]] = None,
        monotonic: Optional[Callable[[], float]] = None,
        logger: Optional[logging.Logger] = None,
    ):
        self.status_dir = status_dir or os.environ.get(
            "BACKUP_STATUS_DIR"
        ) or DEFAULT_STATUS_DIR
        self.request_dir = request_dir or os.environ.get(
            "BACKUP_REQUEST_DIR"
        ) or DEFAULT_REQUEST_DIR
        self._ratio_provider = ratio_provider
        self._now_provider = now_provider or (lambda: dt.datetime.now(LOCAL_TZ))
        self._monotonic = monotonic or time.monotonic
        self._log = logger or log
        self._cache: dict[str, dict[str, Any]] = {}
        self._cache_lock = threading.Lock()
        self._rate = RateLimiter(clock=self._monotonic)

    # -- 时间 ---------------------------------------------------------------

    def _now(self) -> dt.datetime:
        """统一返回带时区的“现在”。"""
        current = self._now_provider()
        if current.tzinfo is None:
            current = current.replace(tzinfo=LOCAL_TZ)
        return current

    # -- 状态文件读取 -------------------------------------------------------

    def _read_cached(
        self, path: str, parse: Callable[[bytes], Any]
    ) -> tuple[str, Any]:
        """读取并缓存一个文件。

        返回 (kind, data)，kind 取值：
        ``ok`` / ``missing`` / ``corrupt`` / ``too_large`` / ``error``。
        缓存 5 秒；mtime 或大小变了立即重读（约定 §4）。
        """
        now = self._monotonic()
        try:
            st = os.stat(path)
        except FileNotFoundError:
            st = None
        except OSError as exc:
            self._log.warning("读取状态文件失败 %s：%s", path, error_text(exc))
            return "error", None

        if st is None or not stat.S_ISREG(st.st_mode):
            # 缺失结果也缓存 5 秒，避免每秒轮询都 stat 一遍；文件出现后
            # stat 成功就会重新读取。
            self._store_cache(path, None, None, now, ("missing", None))
            return "missing", None

        mtime_ns = st.st_mtime_ns
        size = st.st_size
        with self._cache_lock:
            entry = self._cache.get(path)
        if (
            entry is not None
            and now - entry["loaded_at"] < CACHE_TTL
            and entry["mtime_ns"] == mtime_ns
            and entry["size"] == size
        ):
            return entry["kind"], entry["data"]

        if size > MAX_STATE_BYTES:
            self._log.warning("状态文件超过 %s 字节，拒读：%s", MAX_STATE_BYTES, path)
            result: tuple[str, Any] = ("too_large", None)
            self._store_cache(path, mtime_ns, size, now, result)
            return result

        try:
            with open(path, "rb") as fh:
                raw = fh.read(MAX_STATE_BYTES + 1)
        except FileNotFoundError:
            return "missing", None
        except OSError as exc:
            self._log.warning("读取状态文件失败 %s：%s", path, error_text(exc))
            return "error", None
        if len(raw) > MAX_STATE_BYTES:
            result = ("too_large", None)
        else:
            try:
                result = ("ok", parse(raw))
            except (UnicodeDecodeError, ValueError) as exc:
                self._log.warning(
                    "状态文件损坏 %s：%s", path, error_text(exc)
                )
                result = ("corrupt", None)
        self._store_cache(path, mtime_ns, size, now, result)
        return result

    def _store_cache(
        self,
        path: str,
        mtime_ns: Optional[int],
        size: Optional[int],
        loaded_at: float,
        result: tuple[str, Any],
    ) -> None:
        with self._cache_lock:
            # 简单上限，避免速度日期之类的临时 key 无限增长。
            if len(self._cache) > 256:
                self._cache.clear()
            self._cache[path] = {
                "mtime_ns": mtime_ns,
                "size": size,
                "loaded_at": loaded_at,
                "kind": result[0],
                "data": result[1],
            }

    def _load_state(self, name: str) -> tuple[str, Any]:
        if not os.path.isdir(self.status_dir):
            return "missing_dir", None
        return self._read_cached(os.path.join(self.status_dir, name), _json_loads)

    def _load_runs(self) -> tuple[str, Any]:
        if not os.path.isdir(self.status_dir):
            return "missing_dir", None
        return self._read_cached(
            os.path.join(self.status_dir, "runs.jsonl"), _parse_runs
        )

    def status_dir_ready(self) -> bool:
        return os.path.isdir(self.status_dir)

    def request_dir_ready(self) -> bool:
        return os.path.isdir(self.request_dir)

    # -- 通用响应 -----------------------------------------------------------

    def _missing_dir(self, extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema": SCHEMA,
            "missing": True,
            "reason": "未连接调度器",
        }
        if extra:
            payload.update(extra)
        return payload

    @staticmethod
    def _missing_file(extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"schema": SCHEMA, "missing": True}
        if extra:
            payload.update(extra)
        return payload

    @staticmethod
    def _corrupt() -> dict[str, Any]:
        return {"schema": SCHEMA, "error": "状态文件损坏"}

    @staticmethod
    def _too_large() -> dict[str, Any]:
        return {"schema": SCHEMA, "error": "状态文件过大（超过 20 MB）"}

    def _state_response(
        self, kind: str, data: Any, extra: Optional[dict[str, Any]] = None
    ) -> tuple[int, Any]:
        """把状态文件读取结果转成 HTTP 响应。"""
        if kind == "missing_dir":
            return 200, self._missing_dir(extra)
        if kind == "missing":
            return 200, self._missing_file(extra)
        if kind == "corrupt":
            return 200, self._corrupt()
        if kind == "too_large":
            return 500, self._too_large()
        if kind != "ok":
            return 500, {"schema": SCHEMA, "error": "读取状态文件失败"}
        return 200, data

    # -- GET 路由 -----------------------------------------------------------

    def handle_get(
        self, path: str, query: Mapping[str, list[str]]
    ) -> tuple[int, Any]:
        """处理所有 /api/backup/* GET，返回 (HTTP 状态码, JSON 内容)。"""
        try:
            return self._route_get(path, query)
        except Exception as exc:  # 边界捕获：绝不让異常漏到 HTTP 处理链
            self._log.error("网盘备份 GET 异常（%s）：%s", path, error_text(exc))
            return 500, {"error": "服务器内部错误"}

    def _route_get(
        self, path: str, query: Mapping[str, list[str]]
    ) -> tuple[int, Any]:
        prefix = "/api/backup/"
        if not path.startswith(prefix):
            return 404, {"error": "接口不存在"}
        rest = path[len(prefix):]
        if rest == "overview":
            return self._get_overview()
        if rest == "uplink":
            return self._get_uplink()
        if rest == "runs":
            return self._get_runs(query)
        if rest == "speed":
            return self._get_speed(query)
        if rest == "speed/dates":
            return self._get_speed_dates()
        if rest == "batches":
            return self._get_batches()
        if rest.startswith("request/"):
            return self._get_request_status(rest[len("request/"):])
        name = STATE_FILES.get(rest)
        if name is not None:
            kind, data = self._load_state(name)
            return self._state_response(kind, data)
        return 404, {"error": "接口不存在"}

    def _ratio(self) -> Optional[dict[str, Any]]:
        if self._ratio_provider is None:
            return None
        try:
            value = self._ratio_provider()
        except Exception as exc:
            self._log.warning("读取刷下行比例失败：%s", error_text(exc))
            return None
        if not isinstance(value, dict):
            return None
        return {
            "today": value.get("today"),
            "month": value.get("month"),
            "target": value.get("target"),
        }

    def _get_overview(self) -> tuple[int, Any]:
        kind, data = self._load_state("overview.json")
        ratio = self._ratio()
        if kind != "ok":
            # 调度器没数据时也把刷下行比例带上，前端顶部还能显示。
            extra = {"ratio": ratio}
            return self._state_response(kind, data, extra)
        if not isinstance(data, dict):
            return 200, self._corrupt()
        payload = copy.deepcopy(data)
        payload["ratio"] = ratio
        self._apply_agent_health(payload)
        return 200, payload

    def _get_uplink(self) -> tuple[int, Any]:
        """预估上行联动数据（只读；traffic.py 也直接用同一个函数）。"""
        kind, data = self._load_state("overview.json")
        now = self._now()
        if kind == "missing_dir":
            payload = build_uplink_plan(None, now)
            payload.update(self._missing_dir())
            payload["available"] = False
            return 200, payload
        if kind != "ok" or not isinstance(data, dict):
            payload = build_uplink_plan(None, now)
            payload["available"] = False
            if kind == "too_large":
                payload["error"] = "状态文件过大（超过 20 MB）"
            elif kind == "corrupt":
                payload["error"] = "状态文件损坏"
            return 200, payload
        return 200, build_uplink_plan(data, now)

    def uplink_plan(self) -> dict[str, Any]:
        """给 traffic.py 的联动数据（不经过 HTTP，异常自己吞掉）。"""
        try:
            return self._get_uplink()[1]
        except Exception as exc:  # noqa: BLE001 - 联动失败不能影响下载
            self._log.warning("读取预估上行联动数据失败：%s", error_text(exc))
            return build_uplink_plan(None, self._now())

    def _apply_agent_health(self, payload: dict[str, Any]) -> None:
        """心跳超过 180 秒时把 agent 项置红，并重算 overall（约定 §4）。"""
        agent = payload.get("agent")
        generated = parse_iso(payload.get("generated_at"))
        heartbeat = None
        if isinstance(agent, dict):
            heartbeat = parse_iso(agent.get("heartbeat_at"))

        now = self._now()
        stamps = [stamp for stamp in (generated, heartbeat) if stamp is not None]
        offline = (not stamps) or any(
            (now - stamp).total_seconds() > OFFLINE_SECONDS for stamp in stamps
        )
        # 调度器时间比网页还晚很多（本机时钟被改动/时区错）时不主动判离线，
        # 只按“最后心跳”展示，避免误报。
        if not offline:
            return

        when = _format_when(heartbeat or generated)
        text = f"调度器离线（最后心跳 {when}）"
        health = payload.get("health")
        if not isinstance(health, dict):
            return
        items = health.get("items")
        if not isinstance(items, list):
            return
        replaced = False
        for item in items:
            if isinstance(item, dict) and item.get("key") == "agent":
                item["level"] = "red"
                item["text"] = text
                replaced = True
                break
        if not replaced:
            items.append(
                {
                    "key": "agent",
                    "label": "调度器",
                    "level": "red",
                    "text": text,
                }
            )
        health["overall"] = overall_level(items)

    def _get_runs(
        self, query: Mapping[str, list[str]]
    ) -> tuple[int, Any]:
        days = _parse_days(query)
        kind, runs = self._load_runs()
        if kind == "missing_dir":
            return 200, self._missing_dir({"runs": []})
        if kind == "missing":
            return 200, self._missing_file({"runs": []})
        if kind == "corrupt":
            return 200, self._corrupt()
        if kind == "too_large":
            return 500, self._too_large()
        if kind != "ok" or not isinstance(runs, list):
            return 500, {"schema": SCHEMA, "error": "读取状态文件失败"}

        cutoff = self._now() - dt.timedelta(days=days)
        epoch = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
        kept: list[dict[str, Any]] = []
        for run in runs:
            if not isinstance(run, dict):
                continue
            stamp = _run_time(run)
            # 没有时间戳的旧记录无法按天筛，保留（宁可多显示）。
            if stamp is None or stamp >= cutoff:
                kept.append(run)
        kept.sort(key=lambda item: _run_time(item) or epoch, reverse=True)
        return 200, {"runs": kept}

    def _get_speed(self, query: Mapping[str, list[str]]) -> tuple[int, Any]:
        raw = (query.get("date") or [""])[0]
        date_text = str(raw).strip()
        if not date_text:
            return 400, {"error": "缺少 date 参数（YYYY-MM-DD）"}
        if not _is_date(date_text):
            return 400, {"error": "date 格式应为 YYYY-MM-DD"}
        if not os.path.isdir(self.status_dir):
            return 200, self._missing_dir()
        kind, data = self._load_state("speed/%s.json" % date_text)
        if kind == "missing":
            return 404, {"error": "没有该日期的数据"}
        return self._state_response(kind, data)

    def _get_speed_dates(self) -> tuple[int, Any]:
        if not os.path.isdir(self.status_dir):
            return 200, self._missing_dir({"dates": []})
        speed_dir = os.path.join(self.status_dir, "speed")
        try:
            names = os.listdir(speed_dir)
        except FileNotFoundError:
            return 200, {"dates": []}
        except OSError as exc:
            self._log.warning("列出速度日期失败：%s", error_text(exc))
            return 500, {"error": "读取状态文件失败"}
        dates = sorted(
            name[:-5]
            for name in names
            if name.endswith(".json") and _is_date(name[:-5])
        )
        return 200, {"dates": dates}

    def _get_batches(self) -> tuple[int, Any]:
        kind, data = self._load_state("batches.json")
        if kind != "ok":
            return self._state_response(kind, data)
        versions: list[Any] = []
        version: Optional[str] = None
        vkind, vdata = self._load_state("batches_versions.json")
        if vkind == "ok" and isinstance(vdata, dict):
            raw_versions = vdata.get("versions")
            if isinstance(raw_versions, list):
                versions = raw_versions
                ids = [
                    item.get("id")
                    for item in versions
                    if isinstance(item, dict) and isinstance(item.get("id"), str)
                ]
                # 当前版本号取最大的 id（YYYYMMDD-HHMMSS 可按字符串排序），
                # 这样不依赖 A 把版本列表按新→旧还是旧→新排列。
                if ids:
                    version = max(ids)
        return 200, {"batches": data, "version": version, "versions": versions}

    def _get_request_status(self, request_id: str) -> tuple[int, Any]:
        request_id = request_id.strip()
        if not _is_request_id(request_id):
            return 400, {"error": "请求 id 不合法"}
        if not os.path.isdir(self.request_dir):
            return 404, {"status": "unknown", "error": "请求不存在"}

        done_dir = os.path.join(self.request_dir, "done")
        receipt_path = os.path.join(done_dir, request_id + ".result.json")
        kind, data = self._read_cached(receipt_path, _json_loads)
        if kind == "ok":
            return 200, data
        if kind == "too_large":
            return 500, {"error": "回执文件过大"}
        if kind in ("corrupt", "error"):
            return 200, {"status": "error", "error": "回执文件损坏"}

        # 还没写回执：请求文件还在排队，或已经被 A 挪进 done/ 但回执还没落盘，
        # 两种都让前端继续等。
        if os.path.isfile(
            os.path.join(self.request_dir, request_id + ".json")
        ) or os.path.isfile(os.path.join(done_dir, request_id + ".json")):
            return 200, {"status": "pending"}
        return 404, {"status": "unknown", "error": "请求不存在"}

    # -- POST ---------------------------------------------------------------

    def handle_post(self, handler: Any, path: str) -> tuple[int, Any]:
        """处理 POST /api/backup/request。

        ``handler`` 是 traffic.py 的 HTTP 处理对象，只用到 headers、
        client_address 和 rfile.read。
        """
        try:
            return self._handle_post(handler, path)
        except Exception as exc:  # 边界捕获
            self._log.error("网盘备份 POST 异常：%s", error_text(exc))
            return 500, {"error": "服务器内部错误"}

    def _handle_post(self, handler: Any, path: str) -> tuple[int, Any]:
        if path != "/api/backup/request":
            return 404, {"error": "接口不存在"}
        headers = handler.headers
        client_address = getattr(handler, "client_address", None) or ("", 0)
        client_ip = str(client_address[0] or "")
        user_agent = (headers.get("User-Agent") or "").strip()

        # 1. Content-Type 必须是 application/json。
        content_type = headers.get("Content-Type") or ""
        media_type = content_type.split(";", 1)[0].strip().lower()
        if media_type != "application/json":
            return 415, {"error": "Content-Type 必须是 application/json"}

        # 2. 同源检查（防 CSRF）。
        allowed, reason = check_same_origin(headers)
        if not allowed:
            self._log.warning("拒绝网盘备份写请求（%s）：%s", client_ip, reason)
            return 403, {"error": reason}

        # 3. 同一 IP 每分钟限流。
        if not self._rate.allow(client_ip):
            return 429, {"error": "请求太频繁，请稍后再试"}

        # 4. 请求目录必须存在。
        if not os.path.isdir(self.request_dir):
            return 503, {"error": "未连接调度器"}

        # 5. 调度器积压太多时不再接收。
        pending = self._pending_count()
        if pending > PENDING_LIMIT:
            return 503, {"error": "调度器还没处理完之前的请求，请稍后再试"}

        # 6. 读请求体。
        body, status, message = self._read_body(handler)
        if body is None:
            return status, {"error": message}
        try:
            payload = json.loads(
                body.decode("utf-8"), parse_constant=_reject_constant
            )
        except (UnicodeDecodeError, ValueError):
            return 400, {"error": "请求体不是合法 JSON"}
        if not isinstance(payload, dict):
            return 400, {"error": "请求体必须是对象"}

        # 7. 轻校验（与调度器同一套规则）。期号由调度器判断。
        try:
            action, params = validate_action(
                payload.get("action"), payload.get("params", {})
            )
        except BackupValidationError as exc:
            return 400, {"error": str(exc)}

        # 8. 原子写请求文件。
        try:
            request_id = self._write_request(
                action, params, client_ip, user_agent
            )
        except OSError as exc:
            self._log.error("写入请求文件失败：%s", error_text(exc))
            return 500, {"error": "写入请求文件失败"}
        return 202, {"id": request_id, "status": "pending"}

    def _read_body(
        self, handler: Any
    ) -> tuple[Optional[bytes], int, str]:
        raw_length = handler.headers.get("Content-Length")
        if raw_length is None:
            return None, 400, "请求体为空"
        try:
            length = int(raw_length)
        except ValueError:
            return None, 400, "Content-Length 不合法"
        if length <= 0:
            return None, 400, "请求体为空"
        if length > MAX_REQUEST_BYTES:
            return None, 413, "请求体过大（上限 256 KiB）"
        body = handler.rfile.read(length)
        if len(body) != length:
            return None, 400, "请求体不完整"
        return body, 0, ""

    def _pending_count(self) -> int:
        try:
            names = os.listdir(self.request_dir)
        except OSError:
            return 0
        count = 0
        for name in names:
            if _is_pending_request_file(name):
                count += 1
        return count

    def _write_request(
        self, action: str, params: dict[str, Any], client_ip: str, user_agent: str
    ) -> str:
        now = self._now()
        stamp = now.strftime("%Y%m%d-%H%M%S")
        request_id = ""
        final_path = ""
        for _ in range(8):
            request_id = f"{stamp}-{secrets.token_hex(4)}"
            final_path = os.path.join(self.request_dir, request_id + ".json")
            if not os.path.exists(final_path):
                break
        else:
            raise OSError("生成请求 id 失败（同名文件太多）")

        # UA 截到 120 个字符（约定 §3），避免请求文件里塞进超长头。
        ua = " ".join(user_agent.split())[:120]
        payload = {
            "schema": SCHEMA,
            "id": request_id,
            "action": action,
            "params": params,
            "at": now.isoformat(timespec="seconds"),
            "from_ip": client_ip,
            "ua": ua,
        }
        tmp_path = final_path + ".tmp"
        try:
            with open(tmp_path, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))
                fh.flush()
                os.fsync(fh.fileno())
            try:
                os.chmod(tmp_path, 0o644)
            except OSError:
                pass
            os.replace(tmp_path, final_path)
        except OSError:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
        self._log.info(
            "已写入网盘备份请求 %s（%s，来自 %s）", request_id, action, client_ip
        )
        return request_id


def _is_pending_request_file(name: str) -> bool:
    """requests/ 顶层里算“未处理请求”的文件：<id>.json（不含 .tmp）。"""
    return name.endswith(".json") and REQUEST_ID_RE.match(name[:-5]) is not None


# ---------------------------------------------------------------------------
# 解析工具
# ---------------------------------------------------------------------------


def _parse_runs(raw: bytes) -> list[dict[str, Any]]:
    """解析 runs.jsonl：逐行解析，坏行跳过（约定 §2.3）。"""
    text = raw.decode("utf-8")
    runs: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            item = json.loads(line, parse_constant=_reject_constant)
        except ValueError:
            continue
        if isinstance(item, dict):
            runs.append(item)
    return runs


def _run_time(run: dict[str, Any]) -> Optional[dt.datetime]:
    return parse_iso(run.get("ended_at")) or parse_iso(run.get("started_at"))


def _parse_days(query: Mapping[str, list[str]]) -> int:
    raw = (query.get("days") or [None])[0]
    if raw is None or raw == "":
        return 30
    try:
        days = int(str(raw).strip())
    except (TypeError, ValueError):
        return 30
    return max(1, min(400, days))


def _is_date(text: str) -> bool:
    if not DATE_RE.match(text):
        return False
    try:
        dt.date.fromisoformat(text)
    except ValueError:
        return False
    return True


def _is_request_id(text: str) -> bool:
    match = REQUEST_ID_RE.match(text)
    if not match:
        return False
    try:
        dt.datetime.strptime(match.group(1) + match.group(2), "%Y%m%d%H%M%S")
    except ValueError:
        return False
    return True


def overall_level(items: Any) -> Overall:
    """按 items 里最严重的等级算 overall；grey 不参与（约定 §2.1）。"""
    worst: Optional[str] = None
    if isinstance(items, list):
        for item in items:
            if not isinstance(item, dict):
                continue
            level = item.get("level")
            if level not in LEVELS:
                continue
            if worst is None or LEVELS[level] > LEVELS[worst]:
                worst = level
    return worst or LEVEL_UNKNOWN


# ---------------------------------------------------------------------------
# 工厂 & HTTP 适配
# ---------------------------------------------------------------------------


def create_service(
    ratio_provider: Optional[Callable[[], Optional[dict[str, Any]]]] = None,
    **kwargs: Any,
) -> BackupService:
    """traffic.py 启动时调用；目录从环境变量读（约定 §4）。"""
    return BackupService(ratio_provider=ratio_provider, **kwargs)
