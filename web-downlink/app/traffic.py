#!/usr/bin/env python3
"""下行流量生成器（单文件标准库实现）。

设计约束：
- 下载字节只在内存中流过，不落盘；
- 仅 config.json / stats.json 两个持久化文件；
- 所有连接共享一个应用层令牌桶；
- 只使用 Python 标准库。
"""

from __future__ import annotations

import base64
import copy
import datetime as dt
import hashlib
import hmac
import http.client
import http.server
import ipaddress
import json
import logging
import math
import os
import random
import re
import signal
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

try:
    # 网盘备份网页后端（同目录 app/backup.py）。缺失或损坏时只停用
    # /api/backup/*，刷下行的其他功能完全不受影响。
    import backup as backup_module
except Exception:  # pragma: no cover - 仅在本模块被单独部署时触发
    backup_module = None

# 网页登录（同目录 app/auth.py）。故意不 try：缺了它宁可启动失败，也不能变成不用登录。
import auth as auth_module

VERSION = "1.3.0"
MIB = 1024 * 1024
GIB = 1024 * 1024 * 1024
CHUNK_SIZE = 256 * 1024
TEST_BYTES = 10 * MIB
DEFAULT_PORT = 8686
DEFAULT_SOURCE = "https://speed.cloudflare.com/__down?bytes=104857600"
MAX_CONNECTIONS = 64
MAX_BODY = 128 * 1024
STATS_INTERVAL = 30 * 60
HISTORY_RETAIN_DAYS = 400
HISTORY_TZ = dt.timezone(dt.timedelta(hours=8), "Asia/Shanghai")
HISTORY_MONTH_RE = re.compile(r"^(\d{4})-(\d{2})$")
SOURCE_COOLDOWN = 10 * 60
READ_TIMEOUT = 10.0
USER_AGENT = f"TrafficGenerator/{VERSION} (Synology; stdlib)"
BILI_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
BILI_REFERER = "https://www.bilibili.com/"
BILI_API_MIN_INTERVAL = 10.0
BILI_WBI_TTL = 12 * 3600
BILI_PLAYURL_INTERVAL = 30 * 60
BILI_PLAYURL_RETRY_INTERVAL = 2 * 60
BILI_URL_REFRESH_MARGIN = 5 * 60
BILI_BACKOFF_BASE = 30 * 60
BILI_BACKOFF_MAX = 6 * 3600
BILI_READ_WINDOW = 64 * MIB
BILI_HEARTBEAT_INTERVAL = 60.0
BILI_VIDEO_LIMIT = 50
BILI_BVID_RE = re.compile(r"^BV[0-9A-Za-z]{10}$")

# --- v1.2 直播源常量 --------------------------------------------------------
LIVE_QN_VALUES = (80, 150, 250, 400, 10000, 15000, 20000, 30000)
LIVE_QN_LABELS = {
    30000: "杜比",
    20000: "4K",
    15000: "2K",
    10000: "原画",
    400: "蓝光",
    250: "超清",
    150: "高清",
    80: "流畅",
}
LIVE_CODECS = ("hevc", "avc")
BILI_ROTATE_SECONDS = 15 * 60          # 同一个视频源连续使用上限，到点换别的视频
LIVE_MAX_ROOMS = 20
LIVE_LOW_RATE_MBPS = 0.25               # 自动补位的直播间平均速率低于它就淘汰（MB/s）
LIVE_LOW_RATE_WARMUP = 120.0           # 挂满这么久后才评估
LIVE_LOW_RATE_BLOCK = 2 * 3600.0       # 被淘汰的房间 2 小时内不再选
LIVE_EVICT_PER_MINUTE = 2              # 每分钟最多淘汰几个，防止一口气全换
LIVE_ROOM_LIMIT = 50
LIVE_MAX_QN = 30000
LIVE_REFRESH_MARGIN = 3 * 60           # 到期前 3 分钟换流
LIVE_RECONNECT_DELAY = 10.0            # 连接结束后先等 10 秒再查
LIVE_OFFLINE_RECHECK = 10 * 60         # 手动房间“下播”后 10 分钟再查
LIVE_COOLDOWN = 15 * 60                # 连续失败 3 次冷却 15 分钟
LIVE_FAILURES = 3
LIVE_CANDIDATE_TTL = 10 * 60           # 候选列表缓存 10 分钟
LIVE_CANDIDATE_PAGES = 3               # 按父分区过滤时最多翻 3 页人气榜
LIVE_RATE_INTERVAL = 5.0               # 直播速率每 5 秒回灌一次令牌桶
LIVE_READ_SIZE = 64 * 1024
LIVE_READ_TIMEOUT = 20.0
LIVE_SWAP_RETRY = 5.0
LIVE_AREAS_TTL = 3600.0
LIVE_REFERER = "https://live.bilibili.com/"
LIVE_ROOM_RE = re.compile(r"(\d{1,12})")
RATIO_HYSTERESIS = 0.97                # 回落到目标 97% 以下才恢复运行

# 仅允许这些来源访问网页。要求中的网段 + IPv4 映射地址 + 本机 IPv6。
PRIVATE_NETWORKS = tuple(
    ipaddress.ip_network(x)
    for x in (
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "100.64.0.0/10",
        "127.0.0.0/8",
        "::1/128",
    )
)

DEFAULT_BILIBILI: dict[str, Any] = {
    "enabled": False,
    "heartbeat": False,
    "videos": [],
}

DEFAULT_LIVE: dict[str, Any] = {
    "enabled": False,
    "max_rooms": 6,
    "prefer_codec": "hevc",
    "min_qn": 10000,
    "ignore_ratio": True,
    "rooms": [],
    "autofill": {
        "enabled": True,
        "parent_area_ids": [],
        "exclude_room_ids": [],
    },
}

# 预估上行：比例模式按“计划内还没发生的上行”提前把下行摊出去。
# 默认关闭，旧 config.json 没有这个键时按关闭处理，行为与以前完全一致。
DEFAULT_PLANNED_UPLOAD: dict[str, Any] = {
    "enabled": False,
    # auto = 按备份调度器的上传计划与近 7 晚实测速度联动（默认）；
    # manual = 用下面手填的 start/end/mb_s。
    "source": "auto",
    "start": "01:00",
    "end": "08:00",
    "mb_s": 5.0,
    "lead_hours": 8,
    "days": [],
}

PLAN_MIN_MB_S = 0.1
PLAN_MAX_MB_S = 100.0
PLAN_MIN_LEAD_HOURS = 1
PLAN_MAX_LEAD_HOURS = 24
# 提前量最后一个窗口的最小摊平时间：越接近计划开始，允许的速率越高。
PLAN_MIN_WINDOW_SECONDS = 600.0
# 计划时段的开始时刻可能落在 now 前后两天内（跨午夜、星期过滤）。
PLAN_LOOKAROUND_DAYS = 2

DEFAULT_CONFIG: dict[str, Any] = {
    "running": True,
    "max_rate_mbps": 5,
    "connections": 4,
    "daily_cap_gb": 300,
    "reset_time": "00:00",
    "ratio_mode": {
        "enabled": True,
        "target_ratio": 3,
        "floor_rate_mbps": 0,
        "iface": "auto",
        "planned_upload": {
            "enabled": False,
            "start": "01:00",
            "end": "08:00",
            "mb_s": 5.0,
            "lead_hours": 8,
            "days": [],
        },
    },
    "windows": [{"start": "00:00", "end": "24:00"}],
    "cycle": {"enabled": False, "run_hours": 5.5, "pause_hours": 0.5},
    "sources": [
        {
            "url": DEFAULT_SOURCE,
            "enabled": True,
            "max_rate_mbps": 0,
        }
    ],
    "bilibili": {
        "enabled": False,
        "heartbeat": False,
        "videos": [],
    },
    "live": {
        "enabled": False,
        "max_rooms": 6,
        "prefer_codec": "hevc",
        "min_qn": 10000,
        "rooms": [],
        "autofill": {
            "enabled": True,
            "parent_area_ids": [],
            "exclude_room_ids": [],
        },
    },
}

# v1.0 在 NAS 上误选了 sit0（隧道网卡），v1.1 起一并排除。
IFACE_EXCLUDE_PREFIXES = (
    "docker",
    "veth",
    "tailscale",
    "br-",
    "ovs_",
    "sit",
    "ip6tnl",
    "tun",
    "gre",
    "ipip",
)
IFACE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,32}$")
HOUR_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")
CONTENT_RANGE_RE = re.compile(r"/\s*(\d+)\s*$")

log = logging.getLogger("traffic")


class ConfigError(ValueError):
    """配置校验失败。"""


class SourceError(RuntimeError):
    """下载源请求失败。"""


class HttpStatusError(SourceError):
    """HTTP 非 2xx（保留状态码，供 B 站 CDN 地址过期判断）。"""

    def __init__(self, status: int, reason: str):
        super().__init__(f"HTTP {status} {reason}")
        self.status = int(status)


def now_local() -> dt.datetime:
    return dt.datetime.now().astimezone()


def local_timezone() -> dt.tzinfo:
    return dt.datetime.now().astimezone().tzinfo or dt.timezone.utc


def parse_iso(value: Any) -> Optional[dt.datetime]:
    """ISO8601 → 带时区的 datetime（无时区按本机时区；解析不了返回 None）。

    四期：预估上行联动用的时间都来自调度器状态文件（+08:00），这里只做只读解析。
    """
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    if raw.endswith("Z") or raw.endswith("z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=local_timezone())
    return parsed


def parse_hhmm(value: str, *, allow_24: bool = False, field: str = "时间") -> int:
    if not isinstance(value, str):
        raise ConfigError(f"{field}必须是 HH:MM 格式的字符串")
    if allow_24 and value == "24:00":
        return 24 * 60
    match = HOUR_RE.match(value)
    if not match:
        raise ConfigError(f"{field}必须是 HH:MM（00:00-23:59）")
    return int(match.group(1)) * 60 + int(match.group(2))


def parse_reset_time(value: str) -> tuple[int, int]:
    minutes = parse_hhmm(value, field="每日重置时刻")
    return divmod(minutes, 60)


def daily_period_start(now: dt.datetime, reset_time: str) -> dt.datetime:
    hour, minute = parse_reset_time(reset_time)
    candidate = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if now < candidate:
        candidate -= dt.timedelta(days=1)
    return candidate


def history_day(now: dt.datetime) -> dt.date:
    """历史统计按 Asia/Shanghai 的自然日切分（0 点起算）。"""
    if now.tzinfo is None:
        return now.date()
    return now.astimezone(HISTORY_TZ).date()


def parse_history_month(value: Any) -> tuple[int, int]:
    if not isinstance(value, str):
        raise ValueError("month 必须是 YYYY-MM 格式")
    match = HISTORY_MONTH_RE.fullmatch(value)
    if not match:
        raise ValueError("month 必须是 YYYY-MM 格式")
    year, month = int(match.group(1)), int(match.group(2))
    try:
        dt.date(year, month, 1)
    except ValueError as exc:
        raise ValueError("month 必须是有效的年月，例如 2026-11") from exc
    return year, month


def is_history_day_key(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = dt.date.fromisoformat(value)
    except ValueError:
        return False
    return parsed.isoformat() == value


def is_private_ip(addr: str) -> bool:
    """只接受明确列出的私有/本机来源，绝不使用 is_private 的宽泛判断。"""
    try:
        ip = ipaddress.ip_address((addr or "").strip())
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return any(ip in network for network in PRIVATE_NETWORKS)


def parse_proc_net_dev(text: str) -> dict[str, tuple[int, int]]:
    """解析 /proc/net/dev，返回 {接口: (rx_bytes, tx_bytes)}。"""
    result: dict[str, tuple[int, int]] = {}
    for raw in text.splitlines():
        if ":" not in raw:
            continue
        name, rest = raw.split(":", 1)
        name = name.strip()
        fields = rest.split()
        if not name or len(fields) < 9:
            continue
        try:
            rx, tx = int(fields[0]), int(fields[8])
        except ValueError:
            continue
        if rx < 0 or tx < 0:
            continue
        result[name] = (rx, tx)
    return result


def is_excluded_iface(name: str) -> bool:
    return name == "lo" or name.startswith(IFACE_EXCLUDE_PREFIXES)


def select_ifaces(names: list[str], choice: str) -> list[str]:
    if choice == "auto":
        return sorted(n for n in names if not is_excluded_iface(n))
    return [choice] if choice in names else []


def read_proc_net_dev() -> Optional[dict[str, tuple[int, int]]]:
    try:
        with open("/proc/net/dev", "r", encoding="ascii", errors="replace") as fh:
            return parse_proc_net_dev(fh.read())
    except OSError:
        return None


def in_time_windows(now: dt.datetime, windows: list[dict[str, str]]) -> bool:
    if not windows:
        return True
    current = now.hour * 60 + now.minute + now.second / 60.0
    for window in windows:
        start = parse_hhmm(window["start"], field="时段开始")
        end = parse_hhmm(window["end"], allow_24=True, field="时段结束")
        if start <= current < end:
            return True
    return False


def cycle_is_paused(
    now: dt.datetime, period_since: dt.datetime, cycle: dict[str, Any]
) -> bool:
    if not cycle.get("enabled") or float(cycle.get("pause_hours", 0)) <= 0:
        return False
    run_hours = float(cycle["run_hours"])
    pause_hours = float(cycle["pause_hours"])
    elapsed = max(0.0, (now - period_since).total_seconds())
    cycle_seconds = (run_hours + pause_hours) * 3600.0
    if cycle_seconds <= 0:
        return False
    position = elapsed % cycle_seconds
    return position >= run_hours * 3600.0


def plan_window_minutes(plan: dict[str, Any]) -> tuple[int, int]:
    """返回（开始分钟, 时长分钟）。结束时刻不晚于开始时刻表示跨过午夜。"""
    start = parse_hhmm(
        plan.get("start", DEFAULT_PLANNED_UPLOAD["start"]), field="预估上行.开始时刻"
    )
    end = parse_hhmm(
        plan.get("end", DEFAULT_PLANNED_UPLOAD["end"]),
        allow_24=True,
        field="预估上行.结束时刻",
    )
    duration = end - start if end > start else (24 * 60 - start) + end
    if duration <= 0:
        raise ConfigError("预估上行的结束时刻不能与开始时刻相同")
    return start, duration


def plan_day_allowed(plan: dict[str, Any], day: dt.date) -> bool:
    """days 为空表示每天生效；否则按计划时段的开始日、ISO 星期（1=周一 … 7=周日）判断。"""
    days = plan.get("days") or []
    if not days:
        return True
    return day.isoweekday() in days


def _plan_datetime(day: dt.date, minutes: int, now: dt.datetime) -> dt.datetime:
    value = dt.datetime.combine(day, dt.time(0, 0)) + dt.timedelta(minutes=minutes)
    if now.tzinfo is not None:
        value = value.replace(tzinfo=now.tzinfo)
    return value


def plan_occurrences(
    plan: dict[str, Any],
    now: dt.datetime,
    days_back: int = PLAN_LOOKAROUND_DAYS,
    days_ahead: int = PLAN_LOOKAROUND_DAYS,
) -> list[tuple[dt.datetime, dt.datetime]]:
    """now 前后若干天里所有计划时段的 (开始, 结束) 绝对时刻。"""
    start_min, duration = plan_window_minutes(plan)
    result: list[tuple[dt.datetime, dt.datetime]] = []
    for offset in range(-days_back, days_ahead + 1):
        day = now.date() + dt.timedelta(days=offset)
        if not plan_day_allowed(plan, day):
            continue
        start = _plan_datetime(day, start_min, now)
        result.append((start, start + dt.timedelta(minutes=duration)))
    return result


@dataclass(frozen=True)
class PlannedStatus:
    """当前计划时段的位置与预估上行量（只在 [开始-提前量, 结束] 内激活）。"""

    active: bool = False
    start: Optional[dt.datetime] = None
    end: Optional[dt.datetime] = None
    remaining_bytes: int = 0
    forecast_bytes: int = 0
    seconds_to_start: float = 0.0
    rate_bytes_per_s: int = 0


def planned_upload_status(plan: Any, now: dt.datetime) -> PlannedStatus:
    """找出当前生效的计划时段，算出“从现在到结束”和“落在 now+提前量之内”的预估上行。

    forecast_bytes 只统计 now 之后、now+lead_hours 之前计划发生的上行：提前窗口刚开始时
    为 0，随着时间推进逐渐变大，正好把提前下载量摊平到整个提前窗口上。
    """
    if not isinstance(plan, dict) or not plan.get("enabled"):
        return PlannedStatus()
    lead = dt.timedelta(hours=float(plan.get("lead_hours", 8)))
    rate = float(plan.get("mb_s", 0.0)) * MIB
    best: Optional[tuple[dt.datetime, dt.datetime]] = None
    for start, end in plan_occurrences(plan, now):
        if now < start - lead or now >= end:
            continue
        if best is None or start < best[0]:
            best = (start, end)
    if best is None:
        return PlannedStatus()
    start, end = best
    begin = max(now, start)
    forecast_seconds = max(0.0, (min(end, now + lead) - begin).total_seconds())
    remaining_seconds = max(0.0, (end - begin).total_seconds())
    return PlannedStatus(
        active=True,
        start=start,
        end=end,
        remaining_bytes=int(round(rate * remaining_seconds)),
        forecast_bytes=int(round(rate * forecast_seconds)),
        seconds_to_start=max(0.0, (start - now).total_seconds()),
    )


def link_window(link: Any) -> Optional[tuple[dt.datetime, dt.datetime, int]]:
    """调度器联动给的 (开始, 结束, 字节/秒)；不可用/窗口不完整返回 None。"""
    if not isinstance(link, dict) or not link.get("available"):
        return None
    window = link.get("window")
    if not isinstance(window, dict):
        return None
    start = parse_iso(window.get("start"))
    end = parse_iso(window.get("end"))
    rate = link.get("rate_bytes_per_s")
    if isinstance(rate, bool) or not isinstance(rate, int) or rate <= 0:
        return None
    if start is None or end is None or end <= start:
        return None
    return start, end, rate


def link_plan_status(link: Any, now: dt.datetime, lead_hours: float = 8.0) -> Optional[PlannedStatus]:
    """用调度器给的绝对窗口算 PlannedStatus。

    - 联动不可用（调度器离线/数据过期/格式不对）→ None，调用方退回手动值；
    - 联动可用、但确认今晚不传（暂停/没包）→ 未激活的 PlannedStatus（计划上行为 0）。
    """
    if not isinstance(link, dict) or not link.get("available"):
        return None
    if not link.get("active"):
        return PlannedStatus(active=False)
    window = link_window(link)
    if window is None:
        return None
    start, end, rate = window
    if end <= now:
        return PlannedStatus(active=False)
    lead = dt.timedelta(hours=max(0.0, float(lead_hours)))
    begin = max(now, start)
    forecast_seconds = max(0.0, (min(end, now + lead) - begin).total_seconds())
    remaining_seconds = max(0.0, (end - begin).total_seconds())
    return PlannedStatus(
        active=True,
        start=start,
        end=end,
        remaining_bytes=int(round(rate * remaining_seconds)),
        forecast_bytes=int(round(rate * forecast_seconds)),
        seconds_to_start=max(0.0, (start - now).total_seconds()),
        rate_bytes_per_s=int(rate),
    )


def resolve_plan_status(plan: Any, now: dt.datetime, link: Any = None):
    """生效的预估上行 + 来源：("auto" | "manual" | "manual_fallback")。"""
    plan = plan if isinstance(plan, dict) else {}
    source = str(plan.get("source") or "auto")
    if source != "manual":
        if plan.get("enabled") is not True:
            return PlannedStatus(active=False), "auto"
        linked = link_plan_status(link, now, plan.get("lead_hours", 8))
        if linked is not None:
            return linked, "auto"
        # 调度器离线/数据过期：退回手填的预估上行值，状态里说明原因
        return planned_upload_status(plan, now), "manual_fallback"
    return planned_upload_status(plan, now), "manual"


def resolve_planned_tx_bytes(plan: Any, link: Any, start: dt.datetime,
                             end: dt.datetime) -> int:
    """统计日 [start, end) 内的预估上行总字节（联动时可用的窗口为准）。"""
    plan = plan if isinstance(plan, dict) else {}
    source = str(plan.get("source") or "auto")
    if source == "manual":
        return planned_tx_bytes(plan, start, end)
    if plan.get("enabled") is not True:
        return 0
    if not isinstance(link, dict) or not link.get("available"):
        # 联动不可用：退回手动值（和 resolve_plan_status 保持一致）
        return planned_tx_bytes(plan, start, end)
    if not link.get("active"):
        return 0
    window = link_window(link)
    if window is None:
        return planned_tx_bytes(plan, start, end)
    win_start, win_end, rate = window
    low = max(win_start, start)
    high = min(win_end, end)
    if high <= low:
        return 0
    return int(round(rate * (high - low).total_seconds()))


def link_summary(link: Any) -> Optional[dict[str, Any]]:
    """给 /api/status 的联动来源摘要（不含凭据，只有时间/速度/状态）。"""
    if not isinstance(link, dict):
        return None
    window = link.get("window")
    return {
        "available": bool(link.get("available")),
        "reason": link.get("reason"),
        "active": bool(link.get("active")),
        "window": window if isinstance(window, dict) else None,
        "rate_bytes_per_s": link.get("rate_bytes_per_s"),
        "planned_bytes": link.get("planned_bytes"),
        "packages": link.get("packages") or [],
        "origin": "backup-agent",
    }


def planned_tx_bytes(plan: Any, start: dt.datetime, end: dt.datetime) -> int:
    """计划时段落在 [start, end) 内的预估上行总字节数。

    按 24 小时统计日使用：时段跨过重置时刻时，只累加落在本统计日内的部分。
    """
    if not isinstance(plan, dict) or not plan.get("enabled") or end <= start:
        return 0
    rate = float(plan.get("mb_s", 0.0)) * MIB
    middle = start + (end - start) / 2
    seconds = 0.0
    for win_start, win_end in plan_occurrences(plan, middle):
        low = max(win_start, start)
        high = min(win_end, end)
        if high > low:
            seconds += (high - low).total_seconds()
    return int(round(rate * seconds))


def ratio_target_rx(tx_bytes: int, target_ratio: float) -> int:
    return max(0, int(float(target_ratio) * max(0, int(tx_bytes))))


def ratio_value(rx_bytes: Optional[int], tx_bytes: Optional[int]) -> Optional[float]:
    if rx_bytes is None or tx_bytes is None or tx_bytes <= 0:
        return None
    return round(float(rx_bytes) / float(tx_bytes), 3)


def _nonneg_int(value: Any) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError, OverflowError):
        return 0
    return number if number >= 0 else 0


def _number(
    value: Any,
    field: str,
    minimum: float,
    maximum: float,
    *,
    integer: bool = False,
) -> float | int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{field}必须是数字")
    number = float(value)
    if not math.isfinite(number):
        raise ConfigError(f"{field}必须是有限数字")
    if number < minimum or number > maximum:
        raise ConfigError(f"{field}必须在 {minimum} 到 {maximum} 之间")
    if integer:
        if number != int(number):
            raise ConfigError(f"{field}必须是整数")
        return int(number)
    return number


def _boolean(value: Any, field: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{field}必须是 true 或 false")
    return value


def _required(obj: dict[str, Any], key: str, where: str = "配置") -> Any:
    if key not in obj:
        raise ConfigError(f"{where}缺少字段 {key}")
    return obj[key]


def validate_url(url: Any) -> str:
    if not isinstance(url, str) or not url.strip():
        raise ConfigError("下载源 URL 不能为空")
    url = url.strip()
    if len(url) > 2048 or any(ch in url for ch in "\r\n\t"):
        raise ConfigError("下载源 URL 过长或包含非法字符")
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:
        raise ConfigError("下载源 URL 端口不合法") from None
    if parsed.scheme.lower() not in ("http", "https"):
        raise ConfigError("下载源 URL 只支持 http:// 或 https://")
    if not parsed.hostname:
        raise ConfigError("下载源 URL 缺少主机名")
    if parsed.username or parsed.password:
        raise ConfigError("下载源 URL 不允许包含用户名或密码")
    if port is not None and not (1 <= port <= 65535):
        raise ConfigError("下载源 URL 端口不合法")
    return url


def validate_bvid(value: Any) -> str:
    if not isinstance(value, str) or not BILI_BVID_RE.match(value):
        raise ConfigError("bvid 必须形如 BV1xx411x7xx（BV + 10 位字母数字）")
    return value


def validate_bilibili(obj: Any) -> dict[str, Any]:
    """校验 bilibili 配置；旧 config.json 没有这个键时补默认值。"""
    if obj is None:
        return copy.deepcopy(DEFAULT_BILIBILI)
    if not isinstance(obj, dict):
        raise ConfigError("bilibili 必须是对象")
    enabled = _boolean(obj.get("enabled", False), "bilibili.enabled")
    heartbeat = _boolean(obj.get("heartbeat", False), "bilibili.heartbeat")
    videos_obj = obj.get("videos", [])
    if not isinstance(videos_obj, list) or len(videos_obj) > BILI_VIDEO_LIMIT:
        raise ConfigError(f"bilibili.videos 必须是数组（最多 {BILI_VIDEO_LIMIT} 个视频）")
    videos: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, video in enumerate(videos_obj, 1):
        if not isinstance(video, dict):
            raise ConfigError(f"第 {index} 个 B 站视频必须是对象")
        bvid = validate_bvid(video.get("bvid"))
        if bvid in seen:
            raise ConfigError(f"bvid 不能重复：{bvid}")
        seen.add(bvid)
        video_enabled = _boolean(
            video.get("enabled", True), f"第 {index} 个 B 站视频.enabled"
        )
        note = video.get("note", "")
        if not isinstance(note, str) or len(note) > 200:
            raise ConfigError(f"第 {index} 个 B 站视频.note 必须是不超过 200 字的字符串")
        videos.append({"bvid": bvid, "enabled": video_enabled, "note": note})
    return {"enabled": enabled, "heartbeat": heartbeat, "videos": videos}


def validate_live_room_id(value: Any, field: str) -> int:
    """房号：正整数；也接受纯数字字符串（前端输入框常见）。"""
    if isinstance(value, bool):
        raise ConfigError(f"{field}必须是正整数房号")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str) and value.strip().isdigit():
        number = int(value.strip())
    else:
        raise ConfigError(f"{field}必须是正整数房号")
    if number <= 0 or number > 9_999_999_999:
        raise ConfigError(f"{field}必须是正整数房号")
    return number


def validate_live(obj: Any) -> dict[str, Any]:
    """校验 live 配置；旧 config.json 没有这个键时补默认值。"""
    if obj is None:
        return copy.deepcopy(DEFAULT_LIVE)
    if not isinstance(obj, dict):
        raise ConfigError("live 必须是对象")
    enabled = _boolean(obj.get("enabled", False), "live.enabled")
    max_rooms = int(
        _number(
            obj.get("max_rooms", 6), "live.max_rooms", 1, LIVE_MAX_ROOMS, integer=True
        )
    )
    prefer = obj.get("prefer_codec", "hevc")
    if not isinstance(prefer, str) or prefer.strip().lower() not in LIVE_CODECS:
        raise ConfigError("live.prefer_codec 只能是 hevc 或 avc")
    prefer = prefer.strip().lower()
    min_qn = int(
        _number(obj.get("min_qn", 10000), "live.min_qn", 1, LIVE_MAX_QN, integer=True)
    )
    if min_qn not in LIVE_QN_VALUES:
        raise ConfigError(
            "live.min_qn 必须是 " + "、".join(str(v) for v in LIVE_QN_VALUES) + " 之一"
        )

    ignore_ratio = _boolean(obj.get("ignore_ratio", True), "live.ignore_ratio")

    rooms_obj = obj.get("rooms", [])
    if not isinstance(rooms_obj, list) or len(rooms_obj) > LIVE_ROOM_LIMIT:
        raise ConfigError(f"live.rooms 必须是数组（最多 {LIVE_ROOM_LIMIT} 个直播间）")
    rooms: list[dict[str, Any]] = []
    seen: set[int] = set()
    for index, room in enumerate(rooms_obj, 1):
        if not isinstance(room, dict):
            raise ConfigError(f"第 {index} 个直播间必须是对象")
        room_id = validate_live_room_id(
            room.get("room_id"), f"第 {index} 个直播间.room_id"
        )
        if room_id in seen:
            raise ConfigError(f"直播房号不能重复：{room_id}")
        seen.add(room_id)
        room_enabled = _boolean(
            room.get("enabled", True), f"第 {index} 个直播间.enabled"
        )
        note = room.get("note", "")
        if not isinstance(note, str) or len(note) > 200:
            raise ConfigError(f"第 {index} 个直播间.note 必须是不超过 200 字的字符串")
        rooms.append({"room_id": room_id, "enabled": room_enabled, "note": note})

    auto_obj = obj.get("autofill", {})
    if auto_obj is None:
        auto_obj = {}
    if not isinstance(auto_obj, dict):
        raise ConfigError("live.autofill 必须是对象")
    auto_enabled = _boolean(auto_obj.get("enabled", True), "live.autofill.enabled")
    parents_obj = auto_obj.get("parent_area_ids", [])
    if not isinstance(parents_obj, list) or len(parents_obj) > 16:
        raise ConfigError("live.autofill.parent_area_ids 必须是数组（最多 16 个父分区）")
    parent_ids: list[int] = []
    for index, value in enumerate(parents_obj, 1):
        parent = int(
            _number(
                value,
                f"第 {index} 个父分区 id",
                0,
                10_000,
                integer=True,
            )
        )
        if parent not in parent_ids:
            parent_ids.append(parent)
    exclude_obj = auto_obj.get("exclude_room_ids", [])
    if not isinstance(exclude_obj, list) or len(exclude_obj) > 200:
        raise ConfigError("live.autofill.exclude_room_ids 必须是数组（最多 200 个房号）")
    exclude_ids: list[int] = []
    for index, value in enumerate(exclude_obj, 1):
        room_id = validate_live_room_id(value, f"第 {index} 个排除房号")
        if room_id not in exclude_ids:
            exclude_ids.append(room_id)

    return {
        "enabled": enabled,
        "max_rooms": max_rooms,
        "prefer_codec": prefer,
        "min_qn": min_qn,
        "ignore_ratio": ignore_ratio,
        "rooms": rooms,
        "autofill": {
            "enabled": auto_enabled,
            "parent_area_ids": parent_ids,
            "exclude_room_ids": exclude_ids,
        },
    }


def validate_planned_upload(obj: Any) -> dict[str, Any]:
    """校验 ratio_mode.planned_upload；旧 config.json 没有这个键时补默认值（关闭）。"""
    if obj is None:
        return copy.deepcopy(DEFAULT_PLANNED_UPLOAD)
    if not isinstance(obj, dict):
        raise ConfigError("ratio_mode.planned_upload 必须是对象")
    enabled = _boolean(
        obj.get("enabled", False), "ratio_mode.planned_upload.enabled"
    )
    source = obj.get("source", DEFAULT_PLANNED_UPLOAD["source"])
    if source not in ("auto", "manual"):
        raise ConfigError("预估上行.source 必须是 auto（跟着备份计划）或 manual（手填）")
    start = obj.get("start", DEFAULT_PLANNED_UPLOAD["start"])
    end = obj.get("end", DEFAULT_PLANNED_UPLOAD["end"])
    start_min = parse_hhmm(start, field="预估上行.开始时刻")
    end_min = parse_hhmm(end, allow_24=True, field="预估上行.结束时刻")
    if start_min == end_min:
        raise ConfigError("预估上行的结束时刻不能与开始时刻相同")
    mb_s = float(
        _number(obj.get("mb_s", 5.0), "预估上行.mb_s", PLAN_MIN_MB_S, PLAN_MAX_MB_S)
    )
    lead_hours = int(
        _number(
            obj.get("lead_hours", 8),
            "预估上行.lead_hours",
            PLAN_MIN_LEAD_HOURS,
            PLAN_MAX_LEAD_HOURS,
            integer=True,
        )
    )
    days_obj = obj.get("days", [])
    if days_obj is None:
        days_obj = []
    if not isinstance(days_obj, list) or len(days_obj) > 7:
        raise ConfigError(
            "预估上行.days 必须是数组（最多 7 个星期几，1=周一 … 7=周日）"
        )
    days: list[int] = []
    for index, value in enumerate(days_obj, 1):
        day = int(
            _number(value, f"预估上行第 {index} 个星期", 1, 7, integer=True)
        )
        if day not in days:
            days.append(day)
    return {
        "enabled": enabled,
        "source": source,
        "start": "%02d:%02d" % divmod(start_min, 60),
        "end": "24:00" if end_min == 24 * 60 else "%02d:%02d" % divmod(end_min, 60),
        "mb_s": mb_s,
        "lead_hours": lead_hours,
        "days": sorted(days),
    }


def validate_config(obj: Any) -> dict[str, Any]:
    if not isinstance(obj, dict):
        raise ConfigError("配置必须是一个 JSON 对象")

    running = _boolean(_required(obj, "running"), "running")
    max_rate = float(_number(_required(obj, "max_rate_mbps"), "max_rate_mbps", 0, 10000))
    connections = int(_number(_required(obj, "connections"), "connections", 1, MAX_CONNECTIONS, integer=True))
    daily_cap = float(_number(_required(obj, "daily_cap_gb"), "daily_cap_gb", 0, 1_000_000))
    reset_time = _required(obj, "reset_time")
    parse_reset_time(reset_time)

    ratio_obj = _required(obj, "ratio_mode")
    if not isinstance(ratio_obj, dict):
        raise ConfigError("ratio_mode 必须是对象")
    ratio_enabled = _boolean(_required(ratio_obj, "enabled", "ratio_mode"), "ratio_mode.enabled")
    monthly_enabled = _boolean(ratio_obj.get("monthly_enabled", True), "ratio_mode.monthly_enabled")
    target_ratio = float(_number(_required(ratio_obj, "target_ratio", "ratio_mode"), "ratio_mode.target_ratio", 0.01, 10000))
    floor_rate = float(_number(_required(ratio_obj, "floor_rate_mbps", "ratio_mode"), "ratio_mode.floor_rate_mbps", 0, 10000))
    iface = _required(ratio_obj, "iface", "ratio_mode")
    if not isinstance(iface, str) or (iface != "auto" and not IFACE_RE.match(iface)):
        raise ConfigError("ratio_mode.iface 必须是 auto 或合法网卡名")
    planned_upload = validate_planned_upload(ratio_obj.get("planned_upload"))

    windows_obj = _required(obj, "windows")
    if not isinstance(windows_obj, list) or len(windows_obj) > 32:
        raise ConfigError("windows 必须是数组（最多 32 个时段）")
    windows: list[dict[str, str]] = []
    for index, window in enumerate(windows_obj, 1):
        if not isinstance(window, dict):
            raise ConfigError(f"第 {index} 个时段必须是对象")
        start = _required(window, "start", f"第 {index} 个时段")
        end = _required(window, "end", f"第 {index} 个时段")
        start_min = parse_hhmm(start, field=f"第 {index} 个时段开始")
        end_min = parse_hhmm(end, allow_24=True, field=f"第 {index} 个时段结束")
        if end_min <= start_min:
            raise ConfigError(f"第 {index} 个时段的结束时间必须晚于开始时间")
        windows.append({"start": start, "end": end})

    cycle_obj = _required(obj, "cycle")
    if not isinstance(cycle_obj, dict):
        raise ConfigError("cycle 必须是对象")
    cycle_enabled = _boolean(_required(cycle_obj, "enabled", "cycle"), "cycle.enabled")
    run_hours = float(_number(_required(cycle_obj, "run_hours", "cycle"), "cycle.run_hours", 0.01, 1000))
    pause_hours = float(_number(_required(cycle_obj, "pause_hours", "cycle"), "cycle.pause_hours", 0, 1000))

    sources_obj = _required(obj, "sources")
    if not isinstance(sources_obj, list) or len(sources_obj) > 50:
        raise ConfigError("sources 必须是数组（最多 50 个源）")
    sources: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, source in enumerate(sources_obj, 1):
        if not isinstance(source, dict):
            raise ConfigError(f"第 {index} 个下载源必须是对象")
        url = validate_url(_required(source, "url", f"第 {index} 个下载源"))
        if url in seen:
            raise ConfigError("下载源 URL 不能重复")
        seen.add(url)
        enabled = _boolean(_required(source, "enabled", f"第 {index} 个下载源"), f"第 {index} 个下载源.enabled")
        source_rate = float(_number(_required(source, "max_rate_mbps", f"第 {index} 个下载源"), f"第 {index} 个下载源.max_rate_mbps", 0, 10000))
        sources.append({"url": url, "enabled": enabled, "max_rate_mbps": source_rate})

    bilibili = validate_bilibili(obj.get("bilibili"))
    live = validate_live(obj.get("live"))

    return {
        "running": running,
        "max_rate_mbps": max_rate,
        "connections": connections,
        "daily_cap_gb": daily_cap,
        "reset_time": reset_time,
        "ratio_mode": {
            "enabled": ratio_enabled,
            "target_ratio": target_ratio,
            "floor_rate_mbps": floor_rate,
            "iface": iface,
            "planned_upload": planned_upload,
            "monthly_enabled": monthly_enabled,
        },
        "windows": windows,
        "cycle": {
            "enabled": cycle_enabled,
            "run_hours": run_hours,
            "pause_hours": pause_hours,
        },
        "sources": sources,
        "bilibili": bilibili,
        "live": live,
    }


class TokenBucket:
    """线程安全的共享令牌桶；容量至少一个读块，低速率仍可逐块下载。"""

    def __init__(self, rate_bps: float = 0.0, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._condition = threading.Condition()
        self._rate = max(0.0, float(rate_bps))
        self._capacity = max(float(CHUNK_SIZE), self._rate)
        self._tokens = self._capacity if self._rate > 0 else 0.0
        self._last = clock()

    @property
    def rate(self) -> float:
        with self._condition:
            return self._rate

    def set_rate(self, rate_bps: float) -> None:
        now = self._clock()
        with self._condition:
            self._refill(now)
            self._rate = max(0.0, float(rate_bps))
            self._capacity = max(float(CHUNK_SIZE), self._rate)
            if self._rate <= 0:
                self._tokens = 0.0
            else:
                self._tokens = min(self._tokens, self._capacity)
            self._condition.notify_all()

    def _refill(self, now: float) -> None:
        if self._rate > 0:
            self._tokens = min(
                self._capacity, self._tokens + max(0.0, now - self._last) * self._rate
            )
        self._last = now

    def try_acquire(self, amount: int, now: Optional[float] = None) -> bool:
        """非阻塞取令牌，供测试和轻量判断使用。"""
        if amount <= 0:
            return True
        with self._condition:
            self._refill(self._clock() if now is None else now)
            if self._tokens + 1e-9 >= amount:
                self._tokens -= amount
                return True
            return False

    def tokens(self, now: Optional[float] = None) -> float:
        with self._condition:
            self._refill(self._clock() if now is None else now)
            return self._tokens

    def acquire(
        self, amount: int, should_continue: Optional[Callable[[], bool]] = None
    ) -> bool:
        """阻塞直到取得 amount 个令牌；配置变化/停止时由调用方唤醒并返回 False。"""
        if amount <= 0:
            return True
        check = should_continue or (lambda: True)
        while True:
            with self._condition:
                if not check():
                    return False
                if self._rate <= 0:
                    self._condition.wait(0.25)
                    continue
                now = self._clock()
                self._refill(now)
                if self._tokens + 1e-9 >= amount:
                    self._tokens -= amount
                    return True
                missing = amount - self._tokens
                wait = min(0.25, max(0.01, missing / self._rate))
                self._condition.wait(wait)

    def wake(self) -> None:
        with self._condition:
            self._condition.notify_all()


class RateMeter:
    """最近约 3 秒的滑动窗口速率，只用于展示，不参与限速。"""

    def __init__(self, window: float = 3.0):
        self.window = window
        self._lock = threading.Lock()
        self._records: list[tuple[float, int]] = []

    def add(self, amount: int, at: Optional[float] = None) -> None:
        if amount <= 0:
            return
        stamp = time.monotonic() if at is None else at
        with self._lock:
            self._records.append((stamp, int(amount)))
            cutoff = stamp - self.window - 1.0
            while self._records and self._records[0][0] < cutoff:
                self._records.pop(0)

    def bytes_per_second(self) -> float:
        now = time.monotonic()
        with self._lock:
            cutoff = now - self.window
            total = sum(n for stamp, n in self._records if stamp >= cutoff)
        return total / self.window if total else 0.0

    def mbps(self) -> float:
        return round(self.bytes_per_second() / MIB, 3)


class ConfigStore:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.path = os.path.join(data_dir, "config.json")
        self.config = self._load()

    def _load(self) -> dict[str, Any]:
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                raw = json.load(
                    fh,
                    parse_constant=lambda value: (_ for _ in ()).throw(
                        ValueError(f"非法数字 {value}")
                    ),
                )
            return validate_config(raw)
        except FileNotFoundError:
            return copy.deepcopy(DEFAULT_CONFIG)
        except (OSError, ValueError, json.JSONDecodeError, ConfigError) as exc:
            log.error("读取配置失败，暂用默认配置：%s", exc)
            return copy.deepcopy(DEFAULT_CONFIG)

    def save(self, config: dict[str, Any]) -> None:
        text = json.dumps(config, ensure_ascii=False, indent=2) + "\n"
        with open(self.path, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        self.config = copy.deepcopy(config)


class StatsTracker:
    """当日累计、最近小时数据与按天历史；stats.json 由调用方限制写入频率。"""

    def __init__(self, data_dir: str, reset_time: str, now: dt.datetime):
        self.path = os.path.join(data_dir, "stats.json")
        self._lock = threading.Lock()
        self._reset_time = reset_time
        self._since = daily_period_start(now, reset_time)
        self._prog_bytes = 0
        self._rx_bytes = 0
        self._tx_bytes = 0
        self._last_counters: dict[str, tuple[int, int]] = {}
        self._line_rx_bps = 0.0
        self._line_tx_bps = 0.0
        self._last_obs_at: Optional[dt.datetime] = None
        self._hourly: dict[str, dict[str, int]] = {}
        self._daily: dict[str, dict[str, int]] = {}
        self._source_totals: dict[str, int] = {}
        self.exists = os.path.exists(self.path)
        self._load(now)

    def _load(self, now: dt.datetime) -> None:
        if not self.exists:
            return
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            log.error("读取 stats.json 失败，从零开始：%s", exc)
            return
        if not isinstance(raw, dict):
            log.error("stats.json 不是 JSON 对象，从零开始")
            return

        hourly = raw.get("hourly")
        if isinstance(hourly, dict):
            for key, item in hourly.items():
                if (
                    isinstance(key, str)
                    and isinstance(item, dict)
                    and all(
                        isinstance(item.get(k, 0), int) and item.get(k, 0) >= 0
                        for k in ("rx_bytes", "tx_bytes", "prog_bytes")
                    )
                ):
                    self._hourly[key] = {
                        "rx_bytes": int(item.get("rx_bytes", 0)),
                        "tx_bytes": int(item.get("tx_bytes", 0)),
                        "prog_bytes": int(item.get("prog_bytes", 0)),
                    }
        totals = raw.get("source_totals")
        if isinstance(totals, dict):
            self._source_totals = {
                str(url): int(value)
                for url, value in totals.items()
                if isinstance(value, int) and not isinstance(value, bool) and value >= 0
            }

        daily = raw.get("daily")
        if isinstance(daily, dict):
            for key, item in daily.items():
                if (
                    is_history_day_key(key)
                    and isinstance(item, dict)
                    and all(
                        isinstance(item.get(k, 0), int)
                        and not isinstance(item.get(k, 0), bool)
                        and item.get(k, 0) >= 0
                        for k in ("rx_bytes", "tx_bytes", "prog_bytes")
                    )
                ):
                    self._daily[key] = {
                        "rx_bytes": int(item.get("rx_bytes", 0)),
                        "tx_bytes": int(item.get("tx_bytes", 0)),
                        "prog_bytes": int(item.get("prog_bytes", 0)),
                    }

        stored_since: Optional[dt.datetime] = None
        try:
            stored_since = dt.datetime.fromisoformat(str(raw.get("since")))
        except (TypeError, ValueError):
            stored_since = None
        if stored_since is not None and stored_since.tzinfo is None:
            stored_since = stored_since.astimezone()

        expected = daily_period_start(now, self._reset_time)
        same_period = stored_since is not None and stored_since == expected
        if same_period:
            self._prog_bytes = _nonneg_int(raw.get("prog_bytes", 0))
            self._rx_bytes = _nonneg_int(raw.get("rx_bytes", 0))
            self._tx_bytes = _nonneg_int(raw.get("tx_bytes", 0))
            counters = raw.get("last_counters")
            if isinstance(counters, dict):
                for name, pair in counters.items():
                    if (
                        isinstance(name, str)
                        and isinstance(pair, list)
                        and len(pair) == 2
                        and all(isinstance(v, int) and v >= 0 for v in pair)
                    ):
                        self._last_counters[name] = (int(pair[0]), int(pair[1]))

        # 兼容 v1.2 及更早的 stats.json：没有 daily 时，用保留的小时数据
        # 回填已有日期；只补缺失日期，避免和已保存的日累计重复。
        backfill: dict[str, dict[str, int]] = {}
        for key, item in self._hourly.items():
            day = key[:10]
            if not is_history_day_key(day):
                continue
            entry = backfill.setdefault(
                day, {"rx_bytes": 0, "tx_bytes": 0, "prog_bytes": 0}
            )
            for field in ("rx_bytes", "tx_bytes", "prog_bytes"):
                entry[field] += int(item.get(field, 0))
        for day, item in backfill.items():
            self._daily.setdefault(day, item)

        # 同一计费周期重启时，以当日累计为准，保证 status.today 与历史当天一致。
        if same_period:
            # 历史按自然日、计费周期按 reset_time 起算，两者不同步；重启时不能用
            # 周期累计覆盖当天（会丢掉 0 点到 reset_time 的部分），改用小时数据重算。
            day_key = history_day(now).isoformat()
            day_sum = {"rx_bytes": 0, "tx_bytes": 0, "prog_bytes": 0}
            found = False
            for key, item in self._hourly.items():
                if key[:10] == day_key:
                    found = True
                    for field in day_sum:
                        day_sum[field] += int(item.get(field, 0))
            if found:
                self._daily[day_key] = day_sum
            else:
                self._daily[day_key] = {
                    "rx_bytes": self._rx_bytes,
                    "tx_bytes": self._tx_bytes,
                    "prog_bytes": self._prog_bytes,
                }
        self._prune_daily_locked(now)

    def ensure_period(self, now: dt.datetime, reset_time: str) -> bool:
        expected = daily_period_start(now, reset_time)
        with self._lock:
            self._reset_time = reset_time
            if expected != self._since:
                self._since = expected
                self._prog_bytes = 0
                self._rx_bytes = 0
                self._tx_bytes = 0
                self._last_counters.clear()
                return True
        return False

    def prime(self, counters: dict[str, tuple[int, int]], ifaces: list[str]) -> None:
        with self._lock:
            self._last_counters = {
                name: counters[name] for name in ifaces if name in counters
            }

    def has_last_counters(self) -> bool:
        with self._lock:
            return bool(self._last_counters)

    def _prune_hourly_locked(self, now: dt.datetime) -> None:
        cutoff = (now - dt.timedelta(hours=48)).strftime("%Y-%m-%d %H")
        for key in list(self._hourly):
            if key < cutoff:
                del self._hourly[key]

    def _prune_daily_locked(self, now: dt.datetime) -> None:
        # 保留当天 + 之前 400 天，满足“至少 400 天”，又不会无限增长。
        cutoff = (history_day(now) - dt.timedelta(days=HISTORY_RETAIN_DAYS)).isoformat()
        for key in list(self._daily):
            if key < cutoff:
                del self._daily[key]

    def _daily_entry_locked(self, now: dt.datetime) -> dict[str, int]:
        day = history_day(now).isoformat()
        return self._daily.setdefault(
            day, {"rx_bytes": 0, "tx_bytes": 0, "prog_bytes": 0}
        )

    def observe(
        self, counters: dict[str, tuple[int, int]], ifaces: list[str], now: dt.datetime
    ) -> None:
        hour = now.strftime("%Y-%m-%d %H")
        with self._lock:
            self._prune_hourly_locked(now)
            self._prune_daily_locked(now)
            selected = {name: counters[name] for name in ifaces if name in counters}
            delta_rx = delta_tx = 0
            for name, current in selected.items():
                previous = self._last_counters.get(name)
                if previous is not None:
                    if current[0] >= previous[0]:
                        delta_rx += current[0] - previous[0]
                    else:
                        delta_rx += current[0]
                    if current[1] >= previous[1]:
                        delta_tx += current[1] - previous[1]
                    else:
                        delta_tx += current[1]
            self._last_counters = selected
            last_at = self._last_obs_at
            self._last_obs_at = now
            if last_at is not None:
                span = (now - last_at).total_seconds()
                if 0 < span <= 30:
                    self._line_rx_bps += 0.3 * (delta_rx / span - self._line_rx_bps)
                    self._line_tx_bps += 0.3 * (delta_tx / span - self._line_tx_bps)
                else:
                    self._line_rx_bps = self._line_tx_bps = 0.0
            if delta_rx or delta_tx:
                self._rx_bytes += delta_rx
                self._tx_bytes += delta_tx
                entry = self._hourly.setdefault(
                    hour, {"rx_bytes": 0, "tx_bytes": 0, "prog_bytes": 0}
                )
                entry["rx_bytes"] += delta_rx
                entry["tx_bytes"] += delta_tx
                daily = self._daily_entry_locked(now)
                daily["rx_bytes"] += delta_rx
                daily["tx_bytes"] += delta_tx

    def line_rates(self) -> dict[str, float]:
        """整条线路当前的下行/上行速率（MB/s，约 10 秒平滑）。"""
        with self._lock:
            return {
                "rx_mbps": round(self._line_rx_bps / 1e6, 3),
                "tx_mbps": round(self._line_tx_bps / 1e6, 3),
            }

    def record_prog(self, amount: int, now: dt.datetime) -> None:
        if amount <= 0:
            return
        hour = now.strftime("%Y-%m-%d %H")
        with self._lock:
            self._prune_hourly_locked(now)
            self._prune_daily_locked(now)
            self._prog_bytes += amount
            entry = self._hourly.setdefault(
                hour, {"rx_bytes": 0, "tx_bytes": 0, "prog_bytes": 0}
            )
            entry["prog_bytes"] += amount
            daily = self._daily_entry_locked(now)
            daily["prog_bytes"] += amount

    def record_source(self, url: str, amount: int) -> None:
        if amount <= 0:
            return
        with self._lock:
            self._source_totals[url] = self._source_totals.get(url, 0) + amount

    def source_totals(self) -> dict[str, int]:
        with self._lock:
            return dict(self._source_totals)

    def status_values(self) -> tuple[dt.datetime, int, int, int]:
        with self._lock:
            return self._since, self._prog_bytes, self._rx_bytes, self._tx_bytes

    def month_base(self, now: dt.datetime) -> tuple[int, int]:
        """本月、今天之前的累计 (rx, tx)，用于按月比例的差额计算。"""
        today = history_day(now)
        prefix = today.isoformat()[:7]
        today_key = today.isoformat()
        rx = tx = 0
        with self._lock:
            for key, item in self._daily.items():
                if key[:7] == prefix and key != today_key:
                    rx += int(item.get("rx_bytes", 0))
                    tx += int(item.get("tx_bytes", 0))
        return rx, tx

    def hourly(self, now: dt.datetime) -> list[dict[str, Any]]:
        with self._lock:
            snapshot = copy.deepcopy(self._hourly)
        current = now.replace(minute=0, second=0, microsecond=0)
        result: list[dict[str, Any]] = []
        for offset in range(23, -1, -1):
            hour_dt = current - dt.timedelta(hours=offset)
            key = hour_dt.strftime("%Y-%m-%d %H")
            item = snapshot.get(key, {})
            result.append(
                {
                    "hour": key,
                    "rx_bytes": int(item.get("rx_bytes", 0)),
                    "tx_bytes": int(item.get("tx_bytes", 0)),
                    "prog_bytes": int(item.get("prog_bytes", 0)),
                }
            )
        return result

    def history(
        self,
        now: dt.datetime,
        range_name: str = "month",
        month: Optional[str] = None,
    ) -> dict[str, Any]:
        if range_name not in ("month", "year", "all"):
            raise ValueError("range 必须是 month、year 或 all")

        today = history_day(now)
        selected_month: Optional[str] = None
        selected_year: Optional[int] = None
        items: list[dict[str, Any]] = []

        with self._lock:
            snapshot = {key: dict(value) for key, value in self._daily.items()}

        def append_day(day: dt.date) -> None:
            key = day.isoformat()
            item = snapshot.get(key, {})
            items.append(
                {
                    "date": key,
                    "rx_bytes": int(item.get("rx_bytes", 0)),
                    "tx_bytes": int(item.get("tx_bytes", 0)),
                    "prog_bytes": int(item.get("prog_bytes", 0)),
                }
            )

        if range_name == "month":
            if month is None:
                year, month_number = today.year, today.month
            else:
                year, month_number = parse_history_month(month)
            selected_month = f"{year:04d}-{month_number:02d}"
            start = dt.date(year, month_number, 1)
            if month_number == 12:
                end = dt.date(year, 12, 31)
            else:
                end = dt.date(year, month_number + 1, 1) - dt.timedelta(days=1)
            if start <= today:
                end = min(end, today)
                day = start
                while day <= end:
                    append_day(day)
                    day += dt.timedelta(days=1)
        elif range_name == "year":
            if month is None:
                selected_year = today.year
            else:
                selected_year = parse_history_month(month)[0]
            start = dt.date(selected_year, 1, 1)
            end = dt.date(selected_year, 12, 31)
            if start <= today:
                end = min(end, today)
                day = start
                while day <= end:
                    append_day(day)
                    day += dt.timedelta(days=1)
        else:
            days = sorted(
                key
                for key in snapshot
                if is_history_day_key(key) and key <= today.isoformat()
            )
            if days:
                day = dt.date.fromisoformat(days[0])
                while day <= today:
                    append_day(day)
                    day += dt.timedelta(days=1)

        total_rx = sum(item["rx_bytes"] for item in items)
        total_tx = sum(item["tx_bytes"] for item in items)
        total_prog = sum(item["prog_bytes"] for item in items)
        return {
            "range": range_name,
            "month": selected_month,
            "year": selected_year,
            "start": items[0]["date"] if items else None,
            "end": items[-1]["date"] if items else None,
            "days": items,
            "dates": [item["date"] for item in items],
            "rx": [item["rx_bytes"] for item in items],
            "tx": [item["tx_bytes"] for item in items],
            "prog": [item["prog_bytes"] for item in items],
            "totals": {
                "rx_bytes": total_rx,
                "tx_bytes": total_tx,
                "prog_bytes": total_prog,
                "ratio": ratio_value(total_rx, total_tx),
            },
            "retention_days": HISTORY_RETAIN_DAYS,
        }

    def save(self, now: dt.datetime) -> None:
        with self._lock:
            self._prune_daily_locked(now)
            payload = {
                "version": 2,
                "since": self._since.isoformat(timespec="seconds"),
                "prog_bytes": self._prog_bytes,
                "rx_bytes": self._rx_bytes,
                "tx_bytes": self._tx_bytes,
                "last_counters": {
                    name: [pair[0], pair[1]]
                    for name, pair in self._last_counters.items()
                },
                "hourly": {
                    key: dict(value) for key, value in self._hourly.items()
                },
                "daily": {
                    key: dict(value) for key, value in sorted(self._daily.items())
                },
                "source_totals": dict(self._source_totals),
                "saved_at": now.isoformat(timespec="seconds"),
            }
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
        with open(self.path, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()


class SourceRuntime:
    def __init__(
        self,
        url: str,
        enabled: bool,
        max_rate_mbps: float,
        kind: str = "http",
        label: Optional[str] = None,
        ready: bool = True,
    ):
        self.url = url
        self.kind = kind
        self.label = label or url
        self.ready = ready
        self.enabled = enabled
        self.max_rate_mbps = max(0.0, float(max_rate_mbps))
        self.limiter = TokenBucket(self.max_rate_mbps * MIB)
        self.total_bytes = 0
        self.failures = 0
        self.last_error: Optional[str] = None
        self.cooldown_until: Optional[dt.datetime] = None
        self.known_size: Optional[int] = None
        self.meter = RateMeter()
        self.active = 0  # 正在用这个源的下载线程数


class SourceRegistry:
    def __init__(self, cooldown_seconds: int = SOURCE_COOLDOWN):
        self._lock = threading.RLock()
        self._sources: dict[str, SourceRuntime] = {}
        self._order: list[str] = []
        self._rr = 0
        self._kind_gates: dict[str, Callable[[], bool]] = {}
        self.cooldown_seconds = cooldown_seconds
        self._last_cooldown_log = 0.0

    def set_kind_gate(self, kind: str, gate: Callable[[], bool]) -> None:
        """按源类型加总开关（如 B 站：未登录/退避时整体暂停）。"""
        with self._lock:
            self._kind_gates[kind] = gate

    def _kind_ok_locked(self, source: SourceRuntime) -> bool:
        if not source.ready:
            return False
        gate = self._kind_gates.get(source.kind)
        return bool(gate()) if gate is not None else True

    def update(self, configs: list[dict[str, Any]], totals: dict[str, int]) -> None:
        with self._lock:
            new_sources: dict[str, SourceRuntime] = {}
            for item in configs:
                url = item["url"]
                runtime = self._sources.get(url)
                if runtime is None:
                    runtime = SourceRuntime(
                        url,
                        bool(item["enabled"]),
                        float(item["max_rate_mbps"]),
                        str(item.get("type") or "http"),
                        item.get("label"),
                        bool(item.get("ready", True)),
                    )
                    runtime.total_bytes = int(totals.get(url, 0))
                runtime.kind = str(item.get("type") or "http")
                runtime.label = item.get("label") or url
                runtime.ready = bool(item.get("ready", True))
                runtime.enabled = bool(item["enabled"])
                new_rate = float(item["max_rate_mbps"])
                if new_rate != runtime.max_rate_mbps:
                    runtime.max_rate_mbps = new_rate
                    runtime.limiter.set_rate(new_rate * MIB)
                new_sources[url] = runtime
            self._sources = new_sources
            self._order = [item["url"] for item in configs]
            if self._rr >= max(1, len(self._order)):
                self._rr = 0

    def _expire_locked(self, now: dt.datetime) -> None:
        for source in self._sources.values():
            if source.cooldown_until is not None and now >= source.cooldown_until:
                source.cooldown_until = None
                source.failures = 0
                source.last_error = None

    @staticmethod
    def _group_key(source: SourceRuntime) -> str:
        """B 站分P 归到同一个视频（bili://BV…/cid → bili://BV…）；其他源各自一组。"""
        if source.kind == "bilibili" and "/" in source.url[7:]:
            return source.url.rsplit("/", 1)[0]
        return source.url

    def choose(self, now: dt.datetime) -> Optional[SourceRuntime]:
        """优先选「同一视频正在被用得最少」的源，把并发分散到不同视频上；
        同等条件下按轮转顺序。选中后 active+1，用完要调 release()。"""
        with self._lock:
            self._expire_locked(now)
            if not self._order:
                return None
            count = len(self._order)
            group_active: dict[str, int] = {}
            for source in self._sources.values():
                if source.active > 0:
                    key = self._group_key(source)
                    group_active[key] = group_active.get(key, 0) + source.active
            best: Optional[tuple[tuple[int, int, int], int, SourceRuntime]] = None
            for step in range(count):
                index = (self._rr + step) % count
                source = self._sources[self._order[index]]
                if not (
                    source.enabled
                    and source.cooldown_until is None
                    and self._kind_ok_locked(source)
                ):
                    continue
                rank = (group_active.get(self._group_key(source), 0), source.active, step)
                if best is None or rank < best[0]:
                    best = (rank, index, source)
            if best is None:
                return None
            self._rr = (best[1] + 1) % count
            best[2].active += 1
            return best[2]

    def release(self, source: SourceRuntime) -> None:
        with self._lock:
            if source.active > 0:
                source.active -= 1

    def has_available(self, now: dt.datetime) -> bool:
        with self._lock:
            self._expire_locked(now)
            return any(
                source.enabled
                and source.cooldown_until is None
                and self._kind_ok_locked(source)
                for source in self._sources.values()
            )

    def is_usable(self, url: str, now: dt.datetime) -> bool:
        with self._lock:
            self._expire_locked(now)
            source = self._sources.get(url)
            return bool(
                source
                and source.enabled
                and source.cooldown_until is None
                and self._kind_ok_locked(source)
            )

    def mark_success(self, url: str) -> None:
        with self._lock:
            source = self._sources.get(url)
            # 同一源的其他连接可能刚触发冷却；成功流不能把刚设的冷却撤销。
            if source and source.cooldown_until is None:
                source.failures = 0
                source.last_error = None

    def mark_failure(self, url: str, message: str, now: dt.datetime) -> bool:
        """记录失败；返回是否刚刚进入冷却。"""
        with self._lock:
            source = self._sources.get(url)
            if source is None:
                return False
            source.failures += 1
            source.last_error = message[:300]
            if source.failures >= 3 and source.cooldown_until is None:
                source.cooldown_until = now + dt.timedelta(
                    seconds=self.cooldown_seconds
                )
                stamp = time.monotonic()
                if stamp - self._last_cooldown_log >= 300.0:
                    log.warning(
                        "下载源连续失败 %s 次，冷却 %s 分钟：%s",
                        source.failures,
                        self.cooldown_seconds // 60,
                        source.url,
                    )
                    self._last_cooldown_log = stamp
                return True
            return False

    def record_bytes(self, url: str, amount: int) -> None:
        if amount <= 0:
            return
        with self._lock:
            source = self._sources.get(url)
            if source:
                source.total_bytes += amount
                source.meter.add(amount)

    def note_size(self, url: str, size: Optional[int]) -> None:
        if size is None or size <= 0:
            return
        with self._lock:
            source = self._sources.get(url)
            if source:
                source.known_size = size

    def snapshot(self, now: dt.datetime) -> list[dict[str, Any]]:
        with self._lock:
            self._expire_locked(now)
            result = []
            for url in self._order:
                source = self._sources[url]
                cooldown = (
                    source.cooldown_until.astimezone(dt.timezone.utc).isoformat(
                        timespec="seconds"
                    )
                    if source.cooldown_until
                    else None
                )
                result.append(
                    {
                        "url": source.url,
                        "type": source.kind,
                        "label": source.label,
                        "enabled": source.enabled,
                        "rate_mbps": source.meter.mbps() if source.enabled else 0.0,
                        "total_bytes": source.total_bytes,
                        "last_error": source.last_error,
                        "cooldown_until": cooldown,
                    }
                )
            return result


@dataclass(frozen=True)
class Decision:
    state: str
    reason: str
    target_bps: float
    ratio_available: bool
    target_rx_bytes: Optional[int]
    ratio_latched: bool = False


def _fmt_num(value: float) -> str:
    return f"{value:g}"


def compute_decision(
    config: dict[str, Any],
    now: dt.datetime,
    since: dt.datetime,
    prog_bytes: int,
    rx_bytes: Optional[int],
    tx_bytes: Optional[int],
    ratio_available: bool,
    source_available: bool,
    ratio_latched: bool = False,
    month_base: Optional[tuple[int, int]] = None,
    link: Optional[dict[str, Any]] = None,
) -> Decision:
    """按固定优先级计算状态和目标总速率（字节/秒）。

    比例模式带滞回：达到目标后，只有 RX 回落到目标的 97% 以下才恢复运行，
    避免在阈值附近反复开关直播间和下载连接。
    """
    max_bps = float(config["max_rate_mbps"]) * MIB
    if not config["running"]:
        return Decision(
            "stopped", "总开关已停止", 0.0, ratio_available, None, ratio_latched
        )

    cap_gb = float(config["daily_cap_gb"])
    if cap_gb > 0 and prog_bytes >= int(cap_gb * GIB):
        return Decision(
            "daily_cap",
            f"已达到每日刷取上限 {_fmt_num(cap_gb)} GB",
            0.0,
            ratio_available,
            None,
            ratio_latched,
        )

    if not in_time_windows(now, config["windows"]):
        return Decision(
            "outside_window",
            "当前不在允许运行的时段",
            0.0,
            ratio_available,
            None,
            ratio_latched,
        )
    if cycle_is_paused(now, since, config["cycle"]):
        cycle = config["cycle"]
        return Decision(
            "cycle_pause",
            f"循环暂停中（运行 {_fmt_num(float(cycle['run_hours']))} 小时 / "
            f"暂停 {_fmt_num(float(cycle['pause_hours']))} 小时）",
            0.0,
            ratio_available,
            None,
            ratio_latched,
        )
    if not source_available:
        return Decision(
            "no_source",
            "没有可用下载源（未启用或全部在冷却）",
            0.0,
            ratio_available,
            None,
            ratio_latched,
        )

    ratio_cfg = config["ratio_mode"]
    plan = ratio_cfg.get("planned_upload") or {}
    # 四期：source=auto 时按备份调度器给的上传窗口与实测速度联动；
    # 调度器离线/数据过期退回手动值（plan_source=manual_fallback）。
    plan_status, plan_source = resolve_plan_status(plan, now, link)
    passive_target: Optional[int] = (
        ratio_target_rx(tx_bytes, float(ratio_cfg["target_ratio"]))
        if ratio_available and tx_bytes is not None
        else None
    )
    # 当月比例：优先保证每日目标，其次保证当月累计比例也达标。
    # 当月需要的今日下行 = 目标比例 × 本月总上行 − 本月今天之前的下行；
    # 只有当月落后时才会比每日目标更大，此时取较大值追赶。
    if (
        passive_target is not None
        and month_base is not None
        and tx_bytes is not None
        and ratio_cfg.get("monthly_enabled", True)
    ):
        month_need = ratio_target_rx(
            month_base[1] + int(tx_bytes), float(ratio_cfg["target_ratio"])
        ) - month_base[0]
        passive_target = max(passive_target, month_need)
    # 预估目标 = 目标比例 × (今日实际上行 + 提前量窗口内计划发生的上行)。
    # 实际上行超过预估时被动目标自然接管，最终目标取两者较大值。
    planned_target: Optional[int] = None
    if (
        plan_status.active
        and ratio_cfg["enabled"]
        and passive_target is not None
        and tx_bytes is not None
    ):
        planned_target = ratio_target_rx(
            int(tx_bytes) + plan_status.forecast_bytes,
            float(ratio_cfg["target_ratio"]),
        )
    target_rx = passive_target
    if planned_target is not None:
        target_rx = max(passive_target or 0, planned_target)
    plan_note = "（含预估上行）" if planned_target is not None else ""
    if plan_note and plan_source == "manual_fallback":
        plan_note = "（含预估上行；调度器联动不可用，按手动值）"

    reached = False
    latched = bool(ratio_latched)
    if ratio_cfg["enabled"] and ratio_available and rx_bytes is not None:
        # 零对零时尚未开始，先跑起来；否则严格按“已达到”处理。
        if not (rx_bytes == 0 and tx_bytes == 0):
            target_value = target_rx or 0
            if rx_bytes >= target_value:
                latched = True
            elif rx_bytes < target_value * RATIO_HYSTERESIS:
                latched = False
            reached = latched

    if reached:
        floor_bps = min(
            float(ratio_cfg["floor_rate_mbps"]) * MIB,
            max_bps,
        )
        actual_ratio = ratio_value(rx_bytes, tx_bytes)
        ratio_text = f"{actual_ratio:g}:1" if actual_ratio is not None else "—"
        if floor_bps > 0:
            reason = (
                f"已达到目标比例 {_fmt_num(float(ratio_cfg['target_ratio']))}:1"
                f"{plan_note}（当前 {ratio_text}），按保底速率 "
                f"{_fmt_num(floor_bps / MIB)} MB/s 运行"
            )
        else:
            reason = (
                f"已达到目标比例 {_fmt_num(float(ratio_cfg['target_ratio']))}:1"
                f"{plan_note}（当前 {ratio_text}），保底速率为 0，暂停下载"
            )
        return Decision(
            "ratio_reached", reason, floor_bps, ratio_available, target_rx, latched
        )

    # 预估提前下载：把“预估引起的差额”在剩余的提前窗口里平均摊开；
    # 实际上行带来的差额（被动目标没满足）不受这个上限，仍全速追。
    planned_bps: Optional[float] = None
    passive_deficit = 0
    if (
        plan_status.active
        and ratio_cfg["enabled"]
        and passive_target is not None
        and rx_bytes is not None
        and tx_bytes is not None
    ):
        planned_gap = max(
            0, (planned_target or 0) - passive_target - max(0, int(rx_bytes))
        )
        window = max(plan_status.seconds_to_start, PLAN_MIN_WINDOW_SECONDS)
        planned_bps = planned_gap / window
        passive_deficit = max(0, passive_target - max(0, int(rx_bytes)))

    if plan_status.active and ratio_cfg["enabled"] and planned_bps is not None:
        plan_text = (
            f"{plan_status.start:%H:%M}–{plan_status.end:%H:%M}"
            f" 计划上行约 {_fmt_num(float(plan.get('mb_s', 0)))} MB/s"
            f"，提前 {_fmt_num(float(plan.get('lead_hours', 8)))} 小时"
        )
        if max_bps <= 0:
            return Decision(
                "running",
                "运行中（总限速为 0，不产生下载）",
                0.0,
                ratio_available,
                target_rx,
                latched,
            )
        if planned_bps <= 0 and passive_deficit <= 0:
            # 预估额度已经摊完、被动目标也满足：按达标处理，避免出现 0 速率的“运行中”。
            floor_bps = min(float(ratio_cfg["floor_rate_mbps"]) * MIB, max_bps)
            if plan_status.forecast_bytes <= 0:
                head = "预估提前窗口刚开始，暂时没有可提前下载的额度"
            else:
                head = "预估上行已提前下载到位"
            reason = f"{head}（{plan_text}），" + (
                f"按保底速率 {_fmt_num(floor_bps / MIB)} MB/s 运行"
                if floor_bps > 0
                else "暂停下载"
            )
            return Decision(
                "ratio_reached", reason, floor_bps, ratio_available, target_rx, True
            )
        if passive_deficit > 0:
            reason = f"运行中（实际上行带动，全速追比例，{plan_text}）"
            return Decision(
                "running", reason, max_bps, ratio_available, target_rx, latched
            )
        if plan_status.seconds_to_start >= 1:
            window_text = (
                f"距计划开始还有 {_fmt_num(plan_status.seconds_to_start / 3600.0)} 小时"
            )
        else:
            window_text = "计划时段进行中"
        rate_bps = min(max_bps, planned_bps)
        reason = (
            f"预估提前下载中：{plan_text}，{window_text}，"
            f"当前限速 {_fmt_num(rate_bps / MIB)} MB/s"
        )
        return Decision(
            "running",
            reason,
            rate_bps,
            ratio_available,
            target_rx,
            latched,
        )

    if max_bps <= 0:
        reason = "运行中（总限速为 0，不产生下载）"
    elif ratio_cfg["enabled"] and not ratio_available:
        reason = "运行中（网卡统计不可用，比例模式已降级为普通限速）"
    else:
        reason = "运行中"
    return Decision("running", reason, max_bps, ratio_available, target_rx, latched)


def _error_text(exc: BaseException) -> str:
    if isinstance(exc, SourceError):
        return str(exc)[:300]
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return "请求超时"
    text = str(exc).strip() or exc.__class__.__name__
    return f"{exc.__class__.__name__}: {text}"[:300]


def open_http_stream(
    url: str,
    offset: int = 0,
    extra_headers: Optional[dict[str, str]] = None,
    end: Optional[int] = None,
) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse, str, Optional[int]]:
    """打开一个流式 GET，支持重定向和 Range；响应体不写盘。

    `end` 为闭区间右端（含），用于 B 站 CDN 的“大段 Range”读取。
    """
    current = url
    for _redirect in range(6):
        parsed = urllib.parse.urlsplit(current)
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
            raise SourceError("URL 不是合法的 HTTP/HTTPS 地址")
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
        target = urllib.parse.urlunsplit(
            ("", "", parsed.path or "/", parsed.query, "")
        )
        connection_cls = (
            http.client.HTTPSConnection
            if parsed.scheme.lower() == "https"
            else http.client.HTTPConnection
        )
        conn = connection_cls(parsed.hostname, port, timeout=READ_TIMEOUT)
        range_text = f"bytes={max(0, int(offset))}-"
        if end is not None:
            range_text += str(max(0, int(end)))
        headers = {
            "User-Agent": USER_AGENT,
            "Accept": "*/*",
            "Accept-Encoding": "identity",
            "Range": range_text,
            "Connection": "close",
        }
        if extra_headers:
            headers.update(extra_headers)
        try:
            conn.request("GET", target, headers=headers)
            response = conn.getresponse()
        except (OSError, http.client.HTTPException) as exc:
            conn.close()
            raise SourceError(_error_text(exc)) from exc

        status = response.status
        if status in (301, 302, 303, 307, 308):
            location = response.getheader("Location")
            response.read(1024)
            conn.close()
            if not location:
                raise SourceError(f"HTTP {status} 重定向缺少 Location")
            current = urllib.parse.urljoin(current, location)
            continue
        if status not in (200, 206):
            response.read(1024)
            conn.close()
            raise HttpStatusError(status, response.reason)

        total: Optional[int] = None
        content_range = response.getheader("Content-Range")
        if content_range:
            match = CONTENT_RANGE_RE.search(content_range)
            if match:
                total = int(match.group(1))
        if total is None:
            length = (response.getheader("Content-Length") or "").strip()
            if length.isdigit():
                total = int(length)
        return conn, response, current, total

    raise SourceError("重定向次数过多")


def test_source_download(url: str, max_bytes: int = TEST_BYTES) -> dict[str, Any]:
    started = time.monotonic()
    total = 0
    conn: Optional[http.client.HTTPConnection] = None
    try:
        conn, response, _final, _size = open_http_stream(url, 0)
        buffer = bytearray(min(CHUNK_SIZE, max_bytes))
        view = memoryview(buffer)
        deadline = started + 25.0
        timed_out = False
        while total < max_bytes:
            if time.monotonic() >= deadline:
                timed_out = True
                break
            wanted = min(len(view), max_bytes - total)
            amount = (
                response.readinto(view[:wanted])
                if wanted < len(view)
                else response.readinto(view)
            )
            if not amount:
                break
            total += amount
        elapsed = max(0.001, time.monotonic() - started)
        if total <= 0:
            return {"ok": False, "mbps": None, "error": "未收到任何数据"}
        if timed_out:
            return {
                "ok": False,
                "mbps": None,
                "error": "测速超时（25 秒内未下载完 10 MiB）",
            }
        return {
            "ok": True,
            "mbps": round(total / MIB / elapsed, 3),
            "error": None,
        }
    except (OSError, http.client.HTTPException, SourceError, ValueError) as exc:
        return {"ok": False, "mbps": None, "error": _error_text(exc)}
    finally:
        if conn is not None:
            conn.close()


def random_offset(source: SourceRuntime) -> int:
    size = source.known_size
    if size and size > CHUNK_SIZE * 2:
        return random.randrange(0, max(1, size - CHUNK_SIZE))
    return 0


# ---------------------------------------------------------------------------
# B 站（v1.1）：接口地址、凭据、WBI 签名
# ---------------------------------------------------------------------------

API_TIMEOUT = 20.0
AUTH_FILE = "bili_auth.json"
SECURE_FILE_MODE = 0o600
BILI_COOKIE_NAMES = (
    "SESSDATA",
    "bili_jct",
    "DedeUserID",
    "DedeUserID__ckMd5",
    "sid",
)
BILI_RISK_CODES = (-352, -412, -799)
BILI_AUTH_CODES = (-101,)


def _env_base(name: str, default: str) -> str:
    """B 站基础地址允许用环境变量覆盖，只供本地测试使用。"""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    if not raw.lower().startswith(("http://", "https://")):
        log.warning("环境变量 %s 不是 http(s) 地址，按默认值处理", name)
        return default
    return raw.rstrip("/")


@dataclass(frozen=True)
class BiliEndpoints:
    api: str = "https://api.bilibili.com"
    passport: str = "https://passport.bilibili.com"
    web: str = "https://www.bilibili.com"
    live: str = "https://api.live.bilibili.com"
    live_web: str = "https://live.bilibili.com"

    @classmethod
    def from_env(cls) -> "BiliEndpoints":
        return cls(
            api=_env_base("BILI_API_BASE", cls.api),
            passport=_env_base("BILI_PASSPORT_BASE", cls.passport),
            web=_env_base("BILI_WEB_BASE", cls.web),
            live=_env_base("BILI_LIVE_BASE", cls.live),
            live_web=_env_base("BILI_LIVE_WEB_BASE", cls.live_web),
        )

    def hosts(self) -> set[str]:
        result = set()
        for url in (self.api, self.passport, self.web, self.live, self.live_web):
            host = urllib.parse.urlsplit(url).hostname
            if host:
                result.add(host.lower())
        return result


def write_private_text(path: str, text: str) -> None:
    """以 0600 权限创建/覆盖文件（仅 data/ 目录下使用）。"""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, SECURE_FILE_MODE)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())
    try:
        os.chmod(path, SECURE_FILE_MODE)
    except OSError:
        pass


class BiliAuthStore:
    """data/bili_auth.json：只放 cookie 和 refresh_token，绝不外泄。"""

    def __init__(self, data_dir: str):
        self.path = os.path.join(data_dir, AUTH_FILE)
        self.cookies: dict[str, str] = {}
        self.refresh_token = ""
        self.uname = ""
        self.saved_at: Optional[dt.datetime] = None
        self.load()

    def exists(self) -> bool:
        return os.path.exists(self.path)

    def load(self) -> bool:
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except FileNotFoundError:
            return False
        except (OSError, ValueError) as exc:
            # 只记异常类型：内容里可能有凭据。
            log.error("读取 %s 失败（内容不记录）：%s", AUTH_FILE, exc.__class__.__name__)
            return False
        if not isinstance(raw, dict):
            log.error("%s 不是 JSON 对象，忽略", AUTH_FILE)
            return False
        cookies = raw.get("cookies")
        if isinstance(cookies, dict):
            for name, value in cookies.items():
                if isinstance(name, str) and isinstance(value, str) and value:
                    self.cookies[name] = value
        token = raw.get("refresh_token")
        if isinstance(token, str):
            self.refresh_token = token
        uname = raw.get("uname")
        if isinstance(uname, str):
            self.uname = uname
        try:
            self.saved_at = dt.datetime.fromisoformat(str(raw.get("saved_at")))
        except (TypeError, ValueError):
            self.saved_at = None
        return True

    def save(
        self,
        cookies: dict[str, str],
        refresh_token: str = "",
        uname: str = "",
    ) -> None:
        kept = {
            name: cookies[name] for name in BILI_COOKIE_NAMES if cookies.get(name)
        }
        payload = {
            "version": 1,
            "cookies": kept,
            "refresh_token": refresh_token,
            "uname": uname,
            "saved_at": now_local().isoformat(timespec="seconds"),
        }
        write_private_text(
            self.path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
        )
        self.cookies = kept
        self.refresh_token = refresh_token
        self.uname = uname
        self.saved_at = now_local()

    def clear(self) -> None:
        self.cookies = {}
        self.refresh_token = ""
        self.uname = ""
        self.saved_at = None
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            log.error("删除 %s 失败：%s", AUTH_FILE, _error_text(exc))


MIXIN_KEY_ENC_TAB = (
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35,
    27, 43, 5, 49, 33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13,
    37, 48, 7, 16, 24, 55, 40, 61, 26, 17, 0, 1, 60, 51, 30, 4,
    22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11, 36, 20, 34, 44, 52,
)
WBI_STRIP_RE = re.compile(r"[!'()*]")


def wbi_key_from_url(url: Any) -> str:
    """从 wbi_img 的 URL 取文件名（去扩展名）。"""
    if not isinstance(url, str) or not url:
        return ""
    name = urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1]
    return name.split(".", 1)[0]


def mixin_key(img_key: str, sub_key: str) -> str:
    """按固定表重排 img_key+sub_key，取前 32 位。"""
    orig = f"{img_key}{sub_key}"
    mixed = "".join(orig[index] for index in MIXIN_KEY_ENC_TAB if index < len(orig))
    return mixed[:32]


def wbi_sign(
    params: dict[str, Any],
    img_key: str,
    sub_key: str,
    wts: Optional[int] = None,
) -> dict[str, str]:
    """返回带 wts、w_rid 的参数字典。"""
    if wts is None:
        wts = int(time.time())
    signed: dict[str, str] = {}
    for key, value in params.items():
        if value is None:
            continue
        signed[key] = WBI_STRIP_RE.sub("", str(value))
    signed["wts"] = str(int(wts))
    query = urllib.parse.urlencode(sorted(signed.items()))
    signed["w_rid"] = hashlib.md5(
        (query + mixin_key(img_key, sub_key)).encode("utf-8")
    ).hexdigest()
    return signed


class BiliError(RuntimeError):
    """B 站接口调用失败。"""

    def __init__(self, message: str, code: Optional[int] = None):
        super().__init__(message[:300])
        self.code = code


class BiliUnavailable(BiliError):
    """当前不能调用 API（退避中、需要重新登录、地址间隔未到）。"""


class BiliClient:
    """B 站 API 客户端：全局 ≥10 秒限流、WBI 签名、风控退避、cookie 管理。

    凭据只经 `BiliAuthStore` 落盘；本类的任何异常文本和日志都不含 cookie 值。
    """

    def __init__(
        self,
        auth: BiliAuthStore,
        endpoints: Optional[BiliEndpoints] = None,
        *,
        api_min_interval: Optional[float] = None,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
        now: Callable[[], dt.datetime] = now_local,
        stop_event: Optional[threading.Event] = None,
    ):
        self.auth = auth
        self.endpoints = endpoints or BiliEndpoints.from_env()
        if api_min_interval is None:
            raw = os.environ.get("BILI_API_MIN_INTERVAL", "").strip()
            try:
                api_min_interval = float(raw) if raw else BILI_API_MIN_INTERVAL
            except ValueError:
                api_min_interval = BILI_API_MIN_INTERVAL
        self.api_min_interval = max(0.0, float(api_min_interval))
        self._clock = clock
        self._sleeper = sleeper
        self._now = now
        self._stop_event = stop_event
        self._slot_lock = threading.Lock()
        self._next_slot = 0.0
        self._state_lock = threading.RLock()
        self._cookie_hosts = self.endpoints.hosts()
        self.cookies: dict[str, str] = dict(auth.cookies)
        self.refresh_token = auth.refresh_token
        self.logged_in = False
        self.uname: Optional[str] = auth.uname or None
        self.vip: Optional[str] = None
        self.need_relogin = False
        self.last_error: Optional[str] = None
        self.backoff_until: Optional[dt.datetime] = None
        self.backoff_streak = 0
        self.img_key = ""
        self.sub_key = ""
        self.wbi_at = 0.0
        self._prepared = False

    # -- 限流与退避 --------------------------------------------------------
    def _sleep(self, delay: float) -> None:
        remaining = delay
        while remaining > 0:
            if self._stop_event is not None and self._stop_event.is_set():
                return
            step = min(remaining, 0.5)
            self._sleeper(step)
            remaining -= step

    def _wait_slot(self) -> None:
        """所有 B 站 API 请求共用一个 ≥ api_min_interval 的间隔。"""
        with self._slot_lock:
            now = self._clock()
            start = max(now, self._next_slot)
            self._next_slot = start + self.api_min_interval
            delay = start - now
        if delay > 0:
            self._sleep(delay)

    def backoff_remaining(self) -> float:
        if self.backoff_until is None:
            return 0.0
        return max(0.0, (self.backoff_until - self._now()).total_seconds())

    def in_backoff(self) -> bool:
        return self.backoff_remaining() > 0

    def _enter_backoff(self, reason: str) -> None:
        with self._state_lock:
            self.backoff_streak = min(self.backoff_streak + 1, 20)
            delay = min(
                BILI_BACKOFF_BASE * (2 ** (self.backoff_streak - 1)), BILI_BACKOFF_MAX
            )
            self.backoff_until = self._now() + dt.timedelta(seconds=delay)
            self.last_error = reason[:200]
        log.warning("B 站退避 %s 分钟：%s", int(delay // 60), reason[:120])

    def _note_success(self) -> None:
        with self._state_lock:
            if self.backoff_until is not None and not self.in_backoff():
                self.backoff_until = None
                self.backoff_streak = 0
            if not self.in_backoff():
                self.last_error = None

    def _ensure_ready(self, allow_relogin: bool = False) -> None:
        if self.in_backoff():
            minutes = int(self.backoff_remaining() // 60) + 1
            raise BiliUnavailable(f"B 站风控退避中，约 {minutes} 分钟后重试")
        if self.need_relogin and not allow_relogin:
            raise BiliUnavailable("需要重新扫码登录")

    # -- cookie ------------------------------------------------------------
    def _cookie_header(self, url: str) -> str:
        host = (urllib.parse.urlsplit(url).hostname or "").lower()
        if host not in self._cookie_hosts:
            return ""
        with self._state_lock:
            if not self.cookies:
                return ""
            return "; ".join(f"{name}={value}" for name, value in self.cookies.items())

    def _absorb_cookies(self, headers: Any) -> None:
        if headers is None:
            return
        for raw in headers.get_all("Set-Cookie") or []:
            pair = raw.split(";", 1)[0].strip()
            name, sep, value = pair.partition("=")
            if not sep or not name.strip():
                continue
            name = name.strip()
            value = value.strip()
            if not value:
                continue
            with self._state_lock:
                self.cookies[name] = value

    def has_cookie(self, name: str) -> bool:
        with self._state_lock:
            return bool(self.cookies.get(name))

    # -- 底层请求 ----------------------------------------------------------
    def _raw(
        self,
        method: str,
        url: str,
        params: Optional[dict[str, Any]] = None,
        data: Optional[dict[str, Any]] = None,
        *,
        use_cookies: bool = True,
    ) -> tuple[int, Any, bytes]:
        if params:
            url = f"{url}?{urllib.parse.urlencode(params)}"
        headers = {
            "User-Agent": BILI_USER_AGENT,
            "Referer": BILI_REFERER,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "identity",
            "Connection": "close",
        }
        if use_cookies:
            cookie = self._cookie_header(url)
            if cookie:
                headers["Cookie"] = cookie
        body: Optional[bytes] = None
        if data is not None:
            body = urllib.parse.urlencode(data).encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        request = urllib.request.Request(url, data=body, headers=headers, method=method)
        self._wait_slot()
        try:
            with urllib.request.urlopen(request, timeout=API_TIMEOUT) as response:
                self._absorb_cookies(response.headers)
                return response.status, response.headers, response.read(MAX_BODY * 16)
        except urllib.error.HTTPError as exc:
            self._absorb_cookies(exc.headers)
            try:
                payload = exc.read(MAX_BODY * 16)
            except OSError:
                payload = b""
            return exc.code, exc.headers, payload
        except (OSError, http.client.HTTPException) as exc:
            raise BiliError(f"B 站请求失败：{_error_text(exc)}") from exc

    def _api(
        self,
        path: str,
        params: Optional[dict[str, Any]] = None,
        *,
        base: str = "api",
        sign: bool = False,
        method: str = "GET",
        data: Optional[dict[str, Any]] = None,
        allow_auth_code: bool = False,
        allow_relogin: bool = False,
    ) -> dict[str, Any]:
        self._ensure_ready(allow_relogin)
        if not self.cookies:
            # 未登录时先访问一次主页，拿 buvid3 等基础 cookie，降低被风控的概率。
            self.prepare()
        if sign:
            self.ensure_wbi()
            if params is not None:
                params = wbi_sign(params, self.img_key, self.sub_key)
        root = getattr(self.endpoints, base)
        status, _headers, payload = self._raw(
            method, root + path, params=params, data=data
        )
        if status in (412, 429):
            self._enter_backoff(f"风控命中（HTTP {status}）")
            raise BiliUnavailable(f"B 站风控（HTTP {status}），已进入退避")
        parsed: Any = None
        try:
            parsed = json.loads(payload.decode("utf-8", "replace"))
        except (ValueError, UnicodeDecodeError):
            parsed = None
        if not isinstance(parsed, dict):
            raise BiliError(f"B 站返回的不是 JSON（HTTP {status}）")
        code = parsed.get("code")
        message = str(parsed.get("message") or parsed.get("msg") or "")[:200]
        if isinstance(code, int) and code in BILI_RISK_CODES:
            self._enter_backoff(f"风控命中（code {code}）{message}".strip())
            raise BiliUnavailable(f"B 站风控（code {code}），已进入退避")
        if status != 200:
            raise BiliError(f"B 站 HTTP {status}", code if isinstance(code, int) else None)
        if isinstance(code, int) and code in BILI_AUTH_CODES:
            if allow_auth_code:
                # nav 用：未登录时 B 站就返回 -101，但 data 里仍有 isLogin/wbi_img。
                return parsed
            with self._state_lock:
                self.logged_in = False
                if self.has_cookie("SESSDATA") or code == -101:
                    self.need_relogin = True
            raise BiliUnavailable(f"需要重新扫码登录（code {code}）")
        if isinstance(code, int) and code != 0:
            self.last_error = f"code {code} {message}".strip()[:200]
            raise BiliError(f"B 站接口错误 {code}：{message}".strip(), code)
        self._note_success()
        return parsed

    # -- 基础 cookie / WBI / 登录态 ---------------------------------------
    def prepare(self) -> None:
        """未登录时先访问一次主页拿 buvid3 等基础 cookie（失败不致命）。"""
        if self._prepared:
            return
        self._prepared = True
        try:
            self._raw("GET", self.endpoints.web + "/", use_cookies=False)
        except BiliError:
            pass

    def ensure_wbi(self) -> None:
        if self.img_key and self.sub_key and (self._clock() - self.wbi_at) < BILI_WBI_TTL:
            return
        self.refresh_nav()

    def refresh_nav(self) -> dict[str, Any]:
        # 未登录时 B 站可能返回 code -101（"账号未登录"），但 data 里仍有
        # isLogin 和 wbi_img；这里不能当成错误，否则拿不到签名密钥。
        payload = self._api(
            "/x/web-interface/nav", allow_auth_code=True, allow_relogin=True
        )
        data = payload.get("data")
        if not isinstance(data, dict):
            data = {}
        wbi = data.get("wbi_img") if isinstance(data.get("wbi_img"), dict) else {}
        self.img_key = wbi_key_from_url(wbi.get("img_url")) or self.img_key
        self.sub_key = wbi_key_from_url(wbi.get("sub_url")) or self.sub_key
        if self.img_key and self.sub_key:
            self.wbi_at = self._clock()
        logged_in = bool(data.get("isLogin"))
        vip_label = data.get("vip_label")
        with self._state_lock:
            self.logged_in = logged_in
            self.uname = (data.get("uname") or None) if logged_in else None
            self.vip = (
                (vip_label.get("text") or None) if isinstance(vip_label, dict) else None
            )
            if logged_in:
                self.need_relogin = False
            elif self.cookies.get("SESSDATA"):
                self.need_relogin = True
        return data

    # -- 扫码登录 ----------------------------------------------------------
    def qrcode_generate(self) -> dict[str, str]:
        self._ensure_ready(allow_relogin=True)
        self.prepare()
        payload = self._api(
            "/x/passport-login/web/qrcode/generate",
            base="passport",
            allow_relogin=True,
        )
        data = payload.get("data")
        if not isinstance(data, dict) or not data.get("url") or not data.get("qrcode_key"):
            raise BiliError("B 站没有返回二维码内容")
        return {"qr_url": str(data["url"]), "key": str(data["qrcode_key"])}

    def qrcode_poll(self, key: str) -> dict[str, str]:
        """返回 {"state": waiting|scanned|expired|success|error, "message": 中文}。"""
        try:
            payload = self._api(
                "/x/passport-login/web/qrcode/poll",
                {"qrcode_key": key},
                base="passport",
                allow_relogin=True,
            )
        except BiliUnavailable as exc:
            return {"state": "error", "message": str(exc)}
        except BiliError as exc:
            return {"state": "error", "message": str(exc)}
        data = payload.get("data")
        if not isinstance(data, dict):
            return {"state": "error", "message": "B 站返回内容异常"}
        code = data.get("code")
        message = str(data.get("message") or "")[:120]
        if code == 0:
            refresh_token = data.get("refresh_token")
            with self._state_lock:
                self.logged_in = True
                self.need_relogin = False
            try:
                self.refresh_nav()
            except BiliError:
                pass
            # 扫码刚刚确认成功：即使 nav 有短暂延迟也不要立刻翻回“需要重新扫码”。
            with self._state_lock:
                self.logged_in = True
                self.need_relogin = False
            self.auth.save(
                self.cookies,
                refresh_token if isinstance(refresh_token, str) else "",
                self.uname or "",
            )
            self.refresh_token = self.auth.refresh_token
            return {"state": "success", "message": "登录成功，凭据已保存"}
        if code == 86101:
            return {"state": "waiting", "message": "等待扫码"}
        if code == 86090:
            return {"state": "scanned", "message": "已扫码，等待手机确认"}
        if code == 86038:
            return {"state": "expired", "message": "二维码已过期，请重新获取"}
        return {"state": "error", "message": message or f"未知状态 {code}"}

    def logout(self) -> None:
        with self._state_lock:
            self.cookies = {}
            self.refresh_token = ""
        self.auth.clear()
        self.logged_in = False
        self.uname = None
        self.vip = None
        self.need_relogin = False
        self.img_key = ""
        self.sub_key = ""
        self.wbi_at = 0.0
        self._prepared = False

    # -- 业务接口 ----------------------------------------------------------
    def view(self, bvid: str) -> dict[str, Any]:
        payload = self._api("/x/web-interface/view", {"bvid": bvid})
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BiliError("视频信息为空")
        return data

    def playurl(self, bvid: str, cid: int) -> dict[str, Any]:
        payload = self._api(
            "/x/player/wbi/playurl",
            {
                "bvid": bvid,
                "cid": int(cid),
                "qn": 127,
                "fnval": 4048,
                "fnver": 0,
                "fourk": 1,
            },
            sign=True,
        )
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BiliError("播放地址为空")
        return data

    def search(self, keyword: str, page: int = 1) -> list[dict[str, Any]]:
        payload = self._api(
            "/x/web-interface/wbi/search/type",
            {"search_type": "video", "keyword": keyword, "page": max(1, int(page))},
            sign=True,
        )
        data = payload.get("data")
        if not isinstance(data, dict):
            return []
        result = data.get("result")
        if not isinstance(result, list):
            return []
        items: list[dict[str, Any]] = []
        for item in result[:50]:
            if not isinstance(item, dict):
                continue
            bvid = item.get("bvid")
            if not isinstance(bvid, str) or not BILI_BVID_RE.match(bvid):
                continue
            items.append(
                {
                    "bvid": bvid,
                    "title": strip_em(item.get("title")),
                    "duration_s": parse_duration_s(item.get("duration")),
                    "author": str(item.get("author") or "")[:80],
                    "play": _nonneg_int(item.get("play")),
                }
            )
        return items

    def heartbeat(self, bvid: str, cid: int, played_time: int, aid: int = 0) -> None:
        data = {
            "bvid": bvid,
            "cid": int(cid),
            "played_time": max(0, int(played_time)),
            "real_time": max(0, int(played_time)),
            "type": 3,
            "dt": 2,
            "play_type": 0,
        }
        if aid > 0:
            data["aid"] = int(aid)
        csrf = self.cookies.get("bili_jct")
        if csrf:
            data["csrf"] = csrf
        self._api(
            "/x/click-interface/web/heartbeat", method="POST", data=data, sign=False
        )

    def status(self) -> dict[str, Any]:
        until = (
            self.backoff_until.astimezone(dt.timezone.utc).isoformat(timespec="seconds")
            if self.backoff_until and self.in_backoff()
            else None
        )
        return {
            "logged_in": bool(self.logged_in),
            "uname": self.uname,
            "vip": self.vip,
            "need_relogin": bool(self.need_relogin),
            "backoff_until": until,
            "last_error": self.last_error,
        }

    # -- 直播接口（v1.2） --------------------------------------------------
    def live_playinfo(self, room_id: int, qn: int) -> dict[str, Any]:
        """getRoomPlayInfo；qn 由调用方决定（两次请求取最高清晰度）。"""
        payload = self._api(
            "/xlive/web-room/v2/index/getRoomPlayInfo",
            {
                "room_id": int(room_id),
                "protocol": "0,1",
                "format": "0,1,2",
                "codec": "0,1",
                "qn": int(qn),
                "platform": "web",
                "ptype": 8,
            },
            base="live",
        )
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BiliError("直播播放信息为空")
        return data

    def live_areas(self) -> list[dict[str, Any]]:
        """父分区列表（getList 的顶层 data[]，带 id/name）。"""
        payload = self._api("/room/v1/Area/getList", base="live")
        data = payload.get("data")
        if not isinstance(data, list):
            return []
        areas: list[dict[str, Any]] = []
        for item in data:
            if not isinstance(item, dict):
                continue
            try:
                area_id = int(item.get("id"))
            except (TypeError, ValueError):
                continue
            name = str(item.get("name") or "")[:40]
            if area_id < 0 or not name:
                continue
            areas.append({"id": area_id, "name": name})
        return areas

    def live_room_list(
        self, area_id: int = 0, page: int = 1, page_size: int = 30
    ) -> list[dict[str, Any]]:
        """人气榜。实测 areaId 是「旧版子分区 id」（= 房间的 area 字段），
        areaId=0 表示全站人气榜；父分区过滤由调用方按 area_v2_parent_id 做。"""
        payload = self._api(
            "/room/v1/Area/getListByAreaID",
            {
                "areaId": max(0, int(area_id)),
                "sort": "online",
                "pageSize": max(1, min(50, int(page_size))),
                "page": max(1, int(page)),
            },
            base="live",
        )
        data = payload.get("data")
        if not isinstance(data, list):
            return []
        rooms: list[dict[str, Any]] = []
        for item in data:
            if not isinstance(item, dict):
                continue
            try:
                room_id = int(item.get("roomid"))
            except (TypeError, ValueError):
                continue
            if room_id <= 0:
                continue
            rooms.append(
                {
                    "room_id": room_id,
                    "title": strip_em(item.get("title"))[:80],
                    "uname": str(item.get("uname") or "")[:40],
                    "area": str(item.get("area_v2_name") or "")[:40],
                    "online": _nonneg_int(item.get("online")),
                    "parent_area_id": _nonneg_int(item.get("area_v2_parent_id")),
                }
            )
        return rooms

    def live_room_info(self, room_id: int) -> dict[str, Any]:
        """房间基本信息：标题、分区、直播状态（这个接口没有 uname）。"""
        payload = self._api(
            "/room/v1/Room/get_info", {"room_id": int(room_id)}, base="live"
        )
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BiliError("直播间信息为空")
        return {
            "room_id": _nonneg_int(data.get("room_id")) or int(room_id),
            "title": strip_em(data.get("title"))[:80],
            "area": str(data.get("area_name") or "")[:40],
            "parent_area_id": _nonneg_int(data.get("parent_area_id")),
            "live_status": _nonneg_int(data.get("live_status")),
            "online": _nonneg_int(data.get("online")),
        }

    def live_anchor(self, room_id: int) -> str:
        """主播昵称（get_info 不给 uname，单独查；未登录也能用）。"""
        payload = self._api(
            "/live_user/v1/UserInfo/get_anchor_in_room",
            {"roomid": int(room_id)},
            base="live",
        )
        data = payload.get("data")
        info = data.get("info") if isinstance(data, dict) else None
        if not isinstance(info, dict):
            return ""
        return str(info.get("uname") or "")[:40]


def strip_em(text: Any) -> str:
    if not isinstance(text, str):
        return ""
    return re.sub(r"<[^>]*>", "", text).replace("&quot;", '"').strip()[:200]


def parse_duration_s(value: Any) -> int:
    """搜索结果是 "mm:ss" 或 "h:mm:ss"。"""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return max(0, int(value))
    if not isinstance(value, str):
        return 0
    total = 0
    for part in value.strip().split(":"):
        if not part.isdigit():
            return 0
        total = total * 60 + int(part)
    return total


BILI_QN_LABELS = {
    127: "8K",
    126: "杜比视界",
    125: "HDR",
    120: "4K",
    116: "1080P60",
    112: "1080P+",
    80: "1080P",
    74: "720P60",
    64: "720P",
    32: "480P",
    16: "360P",
    6: "240P",
}


def qn_label(qn: Any) -> str:
    try:
        return BILI_QN_LABELS.get(int(qn), f"qn{int(qn)}")
    except (TypeError, ValueError):
        return "未知"


def bili_key(bvid: str, cid: int) -> str:
    return f"bili://{bvid}/{int(cid)}"


@dataclass
class BiliSourceMeta:
    key: str
    bvid: str
    cid: int
    title: str = ""
    page: int = 1
    part: str = ""
    aid: int = 0
    duration: int = 0
    qn: int = 0
    codecs: str = ""
    bandwidth: int = 0
    width: int = 0
    height: int = 0
    url: str = ""
    backup_urls: Optional[list[str]] = None
    deadline: Optional[dt.datetime] = None
    last_playurl_at: Optional[dt.datetime] = None
    expired: bool = False
    pos: int = 0
    size: Optional[int] = None
    last_heartbeat: float = 0.0
    heartbeat_inflight: bool = False


class BiliSourceManager:
    """把 B 站视频（每个 cid 一个源）接到 v1.0 的下载池上。"""

    def __init__(
        self,
        data_dir: str,
        bilibili: Optional[dict[str, Any]] = None,
        *,
        endpoints: Optional[BiliEndpoints] = None,
        client: Optional[BiliClient] = None,
        stop_event: Optional[threading.Event] = None,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], dt.datetime] = now_local,
    ):
        self.auth = BiliAuthStore(data_dir)
        self.stop_event = stop_event or threading.Event()
        self.client = client or BiliClient(
            self.auth, endpoints, stop_event=self.stop_event
        )
        self._lock = threading.RLock()
        self._clock = clock
        self._now = now
        self.config: dict[str, Any] = copy.deepcopy(DEFAULT_BILIBILI)
        self._videos: dict[str, dict[str, Any]] = {}
        self._sources: dict[str, BiliSourceMeta] = {}
        self._thread: Optional[threading.Thread] = None
        self._last_login_check: Optional[dt.datetime] = None
        self._last_error: Optional[str] = None
        self._last_error_log = 0.0
        if bilibili:
            self.apply_config(bilibili)

    # -- 配置 --------------------------------------------------------------
    def apply_config(self, bilibili: dict[str, Any]) -> None:
        with self._lock:
            self.config = copy.deepcopy(bilibili)
            wanted = {item["bvid"]: item for item in bilibili.get("videos", [])}
            for bvid in list(self._videos):
                if bvid not in wanted:
                    del self._videos[bvid]
                    for key in [
                        key for key, meta in self._sources.items() if meta.bvid == bvid
                    ]:
                        del self._sources[key]
            for bvid, item in wanted.items():
                entry = self._videos.get(bvid)
                if entry is None:
                    entry = {
                        "bvid": bvid,
                        "title": "",
                        "aid": 0,
                        "pages": [],
                        "resolved": False,
                        "error": None,
                    }
                    self._videos[bvid] = entry
                entry["enabled"] = bool(item["enabled"])
                entry["note"] = item["note"]
            if not bilibili.get("heartbeat"):
                for meta in self._sources.values():
                    meta.last_heartbeat = 0.0

    @property
    def enabled(self) -> bool:
        with self._lock:
            return bool(self.config.get("enabled"))

    def available(self) -> bool:
        """B 站源是否可下载：启用 + 已登录 + 不在退避。"""
        with self._lock:
            if not self.config.get("enabled"):
                return False
        client = self.client
        return bool(client.logged_in and not client.need_relogin and not client.in_backoff())

    # -- 维护线程 ----------------------------------------------------------
    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._maintain_loop, name="bili-maintain", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=2.0)
            self._thread = None

    def _maintain_loop(self) -> None:
        while not self.stop_event.wait(1.0):
            try:
                self._maintain_once()
            except Exception as exc:  # 维护线程必须活着
                self._note_error(f"B 站维护线程异常：{_error_text(exc)}")
                self.stop_event.wait(3.0)

    def _note_error(self, text: str) -> None:
        self._last_error = text[:300]
        stamp = self._clock()
        if stamp - self._last_error_log >= 120.0:
            self._last_error_log = stamp
            log.warning("%s", text[:200])

    def _maintain_once(self) -> None:
        if not self.enabled or self.stop_event.is_set():
            return
        client = self.client
        if client.in_backoff():
            return
        now = self._now()
        if (
            self._last_login_check is None
            or (now - self._last_login_check).total_seconds() >= 600
        ):
            try:
                client.refresh_nav()
                self._last_login_check = now
            except BiliUnavailable:
                return
            except BiliError as exc:
                self._note_error(str(exc))
                self._last_login_check = now
                return
        with self._lock:
            pending = [
                entry["bvid"]
                for entry in self._videos.values()
                if not entry["resolved"]
                and (
                    entry.get("retry_at") is None
                    or now >= entry["retry_at"]
                )
            ]
        if not pending:
            return
        try:
            self.resolve_video(pending[0])
        except BiliUnavailable:
            return
        except BiliError as exc:
            with self._lock:
                entry = self._videos.get(pending[0])
                if entry is not None:
                    entry["error"] = str(exc)[:120]
                    entry["attempts"] = int(entry.get("attempts", 0)) + 1
                    if entry["attempts"] >= 3:
                        entry["resolved"] = True  # 放弃，等用户改动配置再试
                    else:
                        entry["retry_at"] = self._now() + dt.timedelta(seconds=60)
            self._note_error(f"解析视频 {pending[0]} 失败：{exc}")

    def resolve_video(self, bvid: str) -> None:
        data = self.client.view(bvid)
        title = strip_em(data.get("title")) or bvid
        pages = data.get("pages")
        if not isinstance(pages, list) or not pages:
            pages = [{"cid": data.get("cid"), "page": 1, "part": title}]
        aid = _nonneg_int(data.get("aid"))
        duration = _nonneg_int(data.get("duration"))
        with self._lock:
            entry = self._videos.get(bvid)
            if entry is None:
                return
            entry["title"] = title
            entry["aid"] = aid
            entry["resolved"] = True
            entry["error"] = None
            entry["pages"] = pages
            for index, page in enumerate(pages, 1):
                cid = _nonneg_int(page.get("cid"))
                if cid <= 0:
                    continue
                key = bili_key(bvid, cid)
                meta = self._sources.get(key)
                if meta is None:
                    meta = BiliSourceMeta(key=key, bvid=bvid, cid=cid)
                    self._sources[key] = meta
                meta.title = title
                meta.aid = aid
                meta.page = _nonneg_int(page.get("page")) or index
                meta.part = strip_em(page.get("part"))
                meta.duration = _nonneg_int(page.get("duration")) or duration

    def _label(self, meta: BiliSourceMeta) -> str:
        base = f"{meta.title or meta.bvid} P{meta.page}"
        return base[:120]

    def registry_items(self) -> list[dict[str, Any]]:
        """给 SourceRegistry 用的源条目（HTTP 源由调用方另外拼接）。"""
        items: list[dict[str, Any]] = []
        with self._lock:
            for bvid, entry in self._videos.items():
                if not entry["resolved"]:
                    error = entry.get("error")
                    label = bvid if not error else f"{bvid}（{str(error)[:32]}）"
                    items.append(
                        {
                            "url": f"bili://{bvid}/pending",
                            "enabled": False,
                            "max_rate_mbps": 0.0,
                            "type": "bilibili",
                            "label": label,
                            "ready": False,
                        }
                    )
                    continue
                metas = sorted(
                    (m for m in self._sources.values() if m.bvid == bvid),
                    key=lambda m: m.page,
                )
                for meta in metas:
                    items.append(
                        {
                            "url": meta.key,
                            "enabled": bool(entry["enabled"]),
                            "max_rate_mbps": 0.0,
                            "type": "bilibili",
                            "label": self._label(meta),
                            "ready": True,
                        }
                    )
        return items

    def details(self, key: str) -> dict[str, Any]:
        with self._lock:
            meta = self._sources.get(key)
            if meta is None:
                return {
                    "bvid": None,
                    "cid": None,
                    "qn_label": None,
                    "bitrate_mbps": None,
                    "url_expires": None,
                }
            expires = (
                meta.deadline.isoformat(timespec="seconds") if meta.deadline else None
            )
            return {
                "bvid": meta.bvid,
                "cid": meta.cid,
                "qn_label": qn_label(meta.qn) if meta.qn else None,
                "bitrate_mbps": (
                    round(meta.bandwidth / 1_000_000, 2) if meta.bandwidth else None
                ),
                "url_expires": expires,
            }

    # -- 播放地址 ----------------------------------------------------------
    def _needs_refresh(self, meta: BiliSourceMeta, now: dt.datetime) -> bool:
        if meta.expired or not meta.url:
            return True
        if meta.deadline is None:
            if meta.last_playurl_at is None:
                return True
            return (now - meta.last_playurl_at).total_seconds() >= BILI_PLAYURL_INTERVAL
        margin = dt.timedelta(seconds=BILI_URL_REFRESH_MARGIN)
        return now >= meta.deadline - margin

    def invalidate(self, key: str, reason: str = "") -> None:
        with self._lock:
            meta = self._sources.get(key)
            if meta is None:
                return
            meta.expired = True
            meta.url = ""
            if reason:
                self._last_error = reason[:200]

    def ensure_stream(self, key: str) -> BiliSourceMeta:
        """返回可直接下载的地址；必要时按 30 分钟/2 分钟规则重新取。"""
        now = self._now()
        with self._lock:
            meta = self._sources.get(key)
            if meta is None:
                raise BiliUnavailable("视频尚未解析完成")
            needs = self._needs_refresh(meta, now)
            if not needs:
                return meta
            last = meta.last_playurl_at
            expired = meta.expired or not meta.url
            gap_limit = (
                BILI_PLAYURL_RETRY_INTERVAL if expired else BILI_PLAYURL_INTERVAL
            )
            if last is not None and (now - last).total_seconds() < gap_limit:
                remaining = gap_limit - (now - last).total_seconds()
                raise BiliUnavailable(f"播放地址刷新间隔未到（还需 {int(remaining)} 秒）")
        data = self.client.playurl(meta.bvid, meta.cid)
        self._apply_playurl(meta, data)
        return meta

    def _apply_playurl(self, meta: BiliSourceMeta, data: dict[str, Any]) -> None:
        dash = data.get("dash") if isinstance(data.get("dash"), dict) else {}
        videos = dash.get("video") if isinstance(dash.get("video"), list) else []
        best = None
        for item in videos:
            if not isinstance(item, dict):
                continue
            if best is None or _nonneg_int(item.get("bandwidth")) > _nonneg_int(
                best.get("bandwidth")
            ):
                best = item
        if best is None:
            raise BiliError("播放地址里没有可用的视频流")
        url = best.get("baseUrl") or best.get("base_url")
        if not isinstance(url, str) or not url.startswith(("http://", "https://")):
            raise BiliError("播放地址不合法")
        backups = best.get("backupUrl") or best.get("backup_url") or []
        backup_urls = [
            item
            for item in backups
            if isinstance(item, str) and item.startswith(("http://", "https://"))
        ]
        deadline = None
        raw_deadline = urllib.parse.parse_qs(
            urllib.parse.urlsplit(url).query
        ).get("deadline")
        if raw_deadline:
            try:
                deadline = dt.datetime.fromtimestamp(int(raw_deadline[0])).astimezone()
            except (TypeError, ValueError, OverflowError, OSError):
                deadline = None
        new_qn = _nonneg_int(best.get("id"))
        with self._lock:
            if new_qn and meta.qn and new_qn != meta.qn:
                meta.pos = 0
                meta.size = None
            meta.qn = new_qn
            meta.codecs = str(best.get("codecs") or "")[:40]
            meta.bandwidth = _nonneg_int(best.get("bandwidth"))
            meta.width = _nonneg_int(best.get("width"))
            meta.height = _nonneg_int(best.get("height"))
            meta.url = url
            meta.backup_urls = backup_urls
            meta.deadline = deadline
            meta.expired = False
            meta.last_playurl_at = self._now()

    def reserve(self, key: str, window: int) -> tuple[int, int]:
        """为一个连接预留一段 Range（多连接互不重叠），返回 (start, end)。

        预留即推进 pos：即使某个连接中途停手，其他连接也不会重复读同一段。
        """
        with self._lock:
            meta = self._sources.get(key)
            if meta is None:
                return 0, max(0, int(window) - 1)
            start = max(0, int(meta.pos))
            size = meta.size
            if size is not None and start >= size:
                start = 0
            end = start + max(1, int(window)) - 1
            if size is not None and end >= size:
                end = size - 1
            meta.pos = end + 1
            return start, end

    def position(self, key: str) -> int:
        with self._lock:
            meta = self._sources.get(key)
            return meta.pos if meta is not None else 0

    def note_size(self, key: str, size: Optional[int]) -> None:
        if size is None or size <= 0:
            return
        with self._lock:
            meta = self._sources.get(key)
            if meta is not None:
                meta.size = int(size)

    def rewind(self, key: str) -> None:
        with self._lock:
            meta = self._sources.get(key)
            if meta is not None:
                meta.pos = 0

    def size_of(self, key: str) -> Optional[int]:
        with self._lock:
            meta = self._sources.get(key)
            return meta.size if meta is not None else None

    def played_seconds(self, key: str) -> int:
        """按下载进度折算成“已播放秒数”（码率 bit/s）。"""
        with self._lock:
            meta = self._sources.get(key)
            if meta is None or meta.bandwidth <= 0:
                return 0
            return int(meta.pos / max(1.0, meta.bandwidth / 8.0))

    def maybe_heartbeat(self, key: str, played_time: int) -> None:
        """模拟播放上报：放后台线程做，绝不阻塞下载连接（API 限流可能等 10 秒）。"""
        with self._lock:
            if not self.config.get("heartbeat"):
                return
            meta = self._sources.get(key)
            if meta is None or meta.heartbeat_inflight:
                return
            stamp = self._clock()
            if stamp - meta.last_heartbeat < BILI_HEARTBEAT_INTERVAL:
                return
            meta.last_heartbeat = stamp
            meta.heartbeat_inflight = True
            bvid, cid, aid = meta.bvid, meta.cid, meta.aid
        threading.Thread(
            target=self._heartbeat_worker,
            args=(key, bvid, cid, aid, played_time),
            name="bili-heartbeat",
            daemon=True,
        ).start()

    def _heartbeat_worker(
        self, key: str, bvid: str, cid: int, aid: int, played_time: int
    ) -> None:
        try:
            self.client.heartbeat(bvid, cid, played_time, aid)
        except BiliError:
            pass
        finally:
            with self._lock:
                meta = self._sources.get(key)
                if meta is not None:
                    meta.heartbeat_inflight = False

    # -- 前端接口 ----------------------------------------------------------
    def login_start(self) -> dict[str, str]:
        return self.client.qrcode_generate()

    def login_poll(self, key: str) -> dict[str, str]:
        if not key or len(key) > 128:
            return {"state": "error", "message": "缺少二维码 key"}
        return self.client.qrcode_poll(key)

    def logout(self) -> None:
        self.client.logout()
        with self._lock:
            for meta in self._sources.values():
                meta.url = ""
                meta.expired = True
                meta.last_playurl_at = None
                meta.deadline = None
            self._last_login_check = None
        log.info("B 站账号已退出，凭据文件已删除")

    def search(self, keyword: str, page: int = 1) -> dict[str, Any]:
        keyword = (keyword or "").strip()
        if not keyword:
            return {"results": [], "error": "缺少搜索关键词"}
        if len(keyword) > 60:
            return {"results": [], "error": "关键词太长"}
        if not self.client.logged_in:
            return {"results": [], "error": "需要先在网页上扫码登录"}
        if self.client.in_backoff():
            minutes = int(self.client.backoff_remaining() // 60) + 1
            return {"results": [], "error": f"B 站风控退避中，约 {minutes} 分钟后重试"}
        try:
            return {"results": self.client.search(keyword, page), "error": None}
        except BiliError as exc:
            return {"results": [], "error": str(exc)}

    def probe(self, bvid: str) -> dict[str, Any]:
        result: dict[str, Any] = {
            "bvid": bvid,
            "title": None,
            "duration_s": None,
            "pages": 0,
            "best": None,
            "error": None,
        }
        try:
            validate_bvid(bvid)
        except ConfigError as exc:
            result["error"] = str(exc)
            return result
        if self.client.in_backoff():
            minutes = int(self.client.backoff_remaining() // 60) + 1
            result["error"] = f"B 站风控退避中，约 {minutes} 分钟后重试"
            return result
        try:
            data = self.client.view(bvid)
        except BiliError as exc:
            result["error"] = str(exc)
            return result
        result["title"] = strip_em(data.get("title"))
        result["duration_s"] = _nonneg_int(data.get("duration"))
        pages = data.get("pages") if isinstance(data.get("pages"), list) else []
        result["pages"] = len(pages) or 1
        first_cid = _nonneg_int((pages[0] if pages else {}).get("cid")) or _nonneg_int(
            data.get("cid")
        )
        if first_cid <= 0:
            result["error"] = "视频没有可用的 cid"
            return result
        try:
            play = self.client.playurl(bvid, first_cid)
        except BiliError as exc:
            result["error"] = str(exc)
            return result
        dash = play.get("dash") if isinstance(play.get("dash"), dict) else {}
        videos = dash.get("video") if isinstance(dash.get("video"), list) else []
        best = None
        for item in videos:
            if not isinstance(item, dict):
                continue
            if best is None or _nonneg_int(item.get("bandwidth")) > _nonneg_int(
                best.get("bandwidth")
            ):
                best = item
        if best is not None:
            qn = _nonneg_int(best.get("id"))
            result["best"] = {
                "qn": qn,
                "qn_label": qn_label(qn),
                "codecs": str(best.get("codecs") or "")[:40],
                "bandwidth_bps": _nonneg_int(best.get("bandwidth")),
                "width": _nonneg_int(best.get("width")),
                "height": _nonneg_int(best.get("height")),
            }
        return result

    def status(self) -> dict[str, Any]:
        payload = self.client.status()
        if payload["last_error"] is None:
            payload["last_error"] = self._last_error
        elif self._last_error:
            payload["last_error"] = payload["last_error"] or self._last_error
        return payload


def open_bili_stream(
    urls: list[str], start: int, end: int
) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse, str, Optional[int]]:
    """B 站 CDN：带浏览器 UA + Referer，按大段 Range 打开；失败时试备用地址。"""
    headers = {"User-Agent": BILI_USER_AGENT, "Referer": BILI_REFERER}
    last: Optional[BaseException] = None
    for url in urls:
        if not url:
            continue
        try:
            return open_http_stream(url, start, headers, end)
        except HttpStatusError as exc:
            last = exc
            if exc.status in (403, 404, 410):
                continue
            raise
        except SourceError as exc:
            last = exc
            continue
    if last is not None:
        raise last
    raise SourceError("没有可用的播放地址")


# ---------------------------------------------------------------------------
# B 站直播源（v1.2）：接口返回解析、选流、拉流线程与房间管理
# ---------------------------------------------------------------------------


@dataclass
class LiveStream:
    """一条可直接拉取的 FLV 地址。"""

    url: str
    qn: int = 0
    codec: str = ""
    expires: Optional[dt.datetime] = None


@dataclass
class LiveRoom:
    """一个直播间的运行时状态。手动列表和自动补位共用这个结构。"""

    room_id: int
    origin: str = "manual"
    note: str = ""
    enabled: bool = True
    state: str = "waiting"
    title: str = ""
    uname: str = ""
    area: str = ""
    qn: int = 0
    codec: str = ""
    max_qn: int = 0
    online: int = 0
    stream: Optional[LiveStream] = None
    since: Optional[dt.datetime] = None
    last_error: Optional[str] = None
    failures: int = 0
    cooldown_until: Optional[dt.datetime] = None
    offline_until: Optional[dt.datetime] = None
    recheck_at: float = 0.0
    meta_fetched: bool = False
    rx_conn: int = 0
    total_bytes: int = 0
    meter: RateMeter = field(default_factory=RateMeter)
    worker: Optional["LiveStreamWorker"] = None


def live_qn_desc(qn: Any) -> str:
    try:
        return LIVE_QN_LABELS.get(int(qn), f"qn{int(qn)}")
    except (TypeError, ValueError):
        return "未知"


def parse_live_room(value: Any) -> int:
    """接受房号、`live.bilibili.com/123` 链接（可带 https://）。"""
    if isinstance(value, bool) or value is None:
        raise ConfigError("直播间必须是房号或直播间链接")
    if isinstance(value, int):
        text = str(value)
    elif isinstance(value, str):
        text = value.strip()
    else:
        raise ConfigError("直播间必须是房号或直播间链接")
    if not text:
        raise ConfigError("直播间不能为空")
    if len(text) > 2048 or any(ch in text for ch in "\r\n\t"):
        raise ConfigError("直播间内容过长或包含非法字符")
    if text.isdigit():
        number = int(text)
    else:
        candidate = text if "//" in text else f"https://{text}"
        try:
            parsed = urllib.parse.urlsplit(candidate)
        except ValueError:
            raise ConfigError("直播间链接不合法") from None
        host = (parsed.hostname or "").lower()
        if host and not (host == "bilibili.com" or host.endswith(".bilibili.com")):
            raise ConfigError("只支持 B 站直播间链接")
        match = LIVE_ROOM_RE.search(parsed.path or "") or LIVE_ROOM_RE.search(text)
        if not match:
            raise ConfigError("直播间链接里找不到房号")
        number = int(match.group(1))
    if number <= 0 or number > 9_999_999_999:
        raise ConfigError("房号必须是正整数")
    return number


def live_url_from_codec(codec: dict[str, Any]) -> str:
    """完整地址 = host + base_url + extra（实测 extra 已含 expires=）。"""
    base = codec.get("base_url")
    if not isinstance(base, str) or not base:
        return ""
    infos = codec.get("url_info")
    if not isinstance(infos, list):
        return ""
    for info in infos:
        if not isinstance(info, dict):
            continue
        host = info.get("host")
        if not isinstance(host, str) or not host.startswith(("http://", "https://")):
            continue
        url = host.rstrip("/") + (base if base.startswith("/") else "/" + base)
        extra = info.get("extra")
        if isinstance(extra, str) and extra:
            url = url.rstrip("?&")
            url += ("&" if "?" in url else "?") + extra.lstrip("?&")
        return url
    return ""


def live_url_expires(url: str) -> Optional[dt.datetime]:
    """从地址里取 expires（秒级时间戳）；取不到返回 None。"""
    try:
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
    except ValueError:
        return None
    for key in ("expires", "expire"):
        raw = query.get(key)
        if not raw:
            continue
        try:
            return dt.datetime.fromtimestamp(int(raw[0])).astimezone()
        except (TypeError, ValueError, OverflowError, OSError):
            continue
    return None


def live_needs_refresh(
    expires: Optional[dt.datetime],
    now: dt.datetime,
    margin: int = LIVE_REFRESH_MARGIN,
) -> bool:
    """地址是否已进入“到期前 3 分钟”窗口；没有 expires 就等连接自然结束。"""
    if expires is None:
        return False
    return now >= expires - dt.timedelta(seconds=int(margin))


def parse_live_playinfo(data: Any) -> dict[str, Any]:
    """拆 getRoomPlayInfo 的 data：直播状态、清晰度表、各编码/协议条目。"""
    result: dict[str, Any] = {
        "room_id": 0,
        "live_status": 0,
        "title": "",
        "entries": [],
        "qn_desc": {},
        "max_qn": 0,
        "current_qn": 0,
        "codecs": [],
        "accept_qn": [],
    }
    if not isinstance(data, dict):
        return result
    result["room_id"] = _nonneg_int(data.get("room_id"))
    result["live_status"] = _nonneg_int(data.get("live_status"))
    room_info = data.get("room_info")
    if isinstance(room_info, dict):
        result["title"] = strip_em(room_info.get("title"))
    playurl_info = data.get("playurl_info")
    play = (
        playurl_info.get("playurl")
        if isinstance(playurl_info, dict) and isinstance(playurl_info.get("playurl"), dict)
        else {}
    )
    for item in play.get("g_qn_desc") or []:
        if not isinstance(item, dict):
            continue
        qn = _nonneg_int(item.get("qn"))
        if qn:
            result["qn_desc"][qn] = str(item.get("desc") or "")[:20]
    entries: list[dict[str, Any]] = []
    for stream in play.get("stream") or []:
        if not isinstance(stream, dict):
            continue
        protocol = str(stream.get("protocol_name") or "")
        for fmt in stream.get("format") or []:
            if not isinstance(fmt, dict):
                continue
            format_name = str(fmt.get("format_name") or "")
            for codec in fmt.get("codec") or []:
                if not isinstance(codec, dict):
                    continue
                url = live_url_from_codec(codec)
                if not url:
                    continue
                accept = [
                    _nonneg_int(item) for item in (codec.get("accept_qn") or []) if _nonneg_int(item)
                ]
                entries.append(
                    {
                        "protocol": protocol,
                        "format": format_name,
                        "codec": str(codec.get("codec_name") or ""),
                        "current_qn": _nonneg_int(codec.get("current_qn")),
                        "accept_qn": accept,
                        "url": url,
                    }
                )
    result["entries"] = entries
    accepts: list[int] = []
    for entry in entries:
        for qn in entry["accept_qn"]:
            if qn not in accepts:
                accepts.append(qn)
    result["accept_qn"] = accepts
    result["max_qn"] = max(accepts) if accepts else 0
    currents = [entry["current_qn"] for entry in entries if entry["current_qn"]]
    result["current_qn"] = max(currents) if currents else 0
    codecs: list[str] = []
    for entry in entries:
        name = entry["codec"].lower()
        if name and name not in codecs:
            codecs.append(name)
    result["codecs"] = codecs
    return result


def pick_live_stream(
    parsed: dict[str, Any], prefer_codec: str = "hevc"
) -> Optional[LiveStream]:
    """只用 http_stream + flv；编码按偏好（默认 hevc，没有就 avc）。"""
    entries = [
        entry
        for entry in parsed.get("entries") or []
        if entry.get("protocol") == "http_stream" and entry.get("format") == "flv"
    ]
    if not entries:
        return None
    prefer = (prefer_codec or "hevc").lower()
    order = ["avc", "hevc"] if prefer == "avc" else ["hevc", "avc"]

    def rank(entry: dict[str, Any]) -> tuple[int, int]:
        name = str(entry.get("codec") or "").lower()
        try:
            pref_rank = order.index(name)
        except ValueError:
            pref_rank = len(order)
        return (pref_rank, -_nonneg_int(entry.get("current_qn")))

    best = sorted(entries, key=rank)[0]
    return LiveStream(
        url=str(best["url"]),
        qn=_nonneg_int(best.get("current_qn")),
        codec=str(best.get("codec") or ""),
        expires=live_url_expires(str(best["url"])),
    )


def open_live_stream(
    url: str,
) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse, str]:
    """直播 FLV：普通 GET（不带 Range），带浏览器 UA + Referer，**绝不带 cookie**。"""
    current = url
    for _redirect in range(6):
        parsed = urllib.parse.urlsplit(current)
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
            raise SourceError("直播地址不是合法的 HTTP/HTTPS 地址")
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
        target = urllib.parse.urlunsplit(
            ("", "", parsed.path or "/", parsed.query, "")
        )
        connection_cls = (
            http.client.HTTPSConnection
            if parsed.scheme.lower() == "https"
            else http.client.HTTPConnection
        )
        conn = connection_cls(parsed.hostname, port, timeout=LIVE_READ_TIMEOUT)
        headers = {
            "User-Agent": BILI_USER_AGENT,
            "Referer": LIVE_REFERER,
            "Accept": "*/*",
            "Accept-Encoding": "identity",
            "Connection": "close",
        }
        try:
            conn.request("GET", target, headers=headers)
            response = conn.getresponse()
        except (OSError, http.client.HTTPException) as exc:
            conn.close()
            raise SourceError(_error_text(exc)) from exc
        status = response.status
        if status in (301, 302, 303, 307, 308):
            location = response.getheader("Location")
            response.read(1024)
            conn.close()
            if not location:
                raise SourceError(f"HTTP {status} 重定向缺少 Location")
            current = urllib.parse.urljoin(current, location)
            continue
        if status not in (200, 206):
            response.read(1024)
            conn.close()
            raise HttpStatusError(status, response.reason)
        return conn, response, current
    raise SourceError("直播地址重定向次数过多")


class LiveStreamWorker(threading.Thread):
    """一个直播间一个线程：连上 FLV 长连接，持续 readinto 后丢弃。

    直播流**不经过令牌桶**（读慢了会被服务端断开），但字节会计入本程序统计。
    换流时“先连新的再断旧的”，到期前 3 分钟由 LiveManager 提前准备好新地址。
    """

    def __init__(self, manager: "LiveManager", room: LiveRoom):
        super().__init__(name=f"live-{room.room_id}", daemon=True)
        self.manager = manager
        self.room = room
        self._stop = threading.Event()
        self._conn_lock = threading.Lock()
        self._conn: Optional[http.client.HTTPConnection] = None
        self._buffer = bytearray(LIVE_READ_SIZE)
        self._next_swap_try = 0.0

    # -- 停止 --------------------------------------------------------------
    def halt(self) -> None:
        self._stop.set()
        self._close_conn()

    def _close_conn(self) -> None:
        with self._conn_lock:
            conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except OSError:
                pass

    # -- 主循环 ------------------------------------------------------------
    def run(self) -> None:
        try:
            while not self._stop.is_set() and self.manager.worker_allowed(self.room):
                stream = self.room.stream
                if stream is None or self.room.state != "playing":
                    if self._stop.wait(0.2):
                        break
                    continue
                try:
                    conn, response, _final = open_live_stream(stream.url)
                except (OSError, http.client.HTTPException, SourceError, ValueError) as exc:
                    self.manager.on_connect_error(self.room, _error_text(exc), self)
                    if self._stop.wait(1.0):
                        break
                    continue
                with self._conn_lock:
                    if self._stop.is_set():
                        conn.close()
                        break
                    self._conn = conn
                self.manager.on_connect(self.room, stream, self)
                message = "连接结束"
                try:
                    message = self._pump(response, stream)
                except (OSError, http.client.HTTPException, ValueError) as exc:
                    message = _error_text(exc)
                finally:
                    self._close_conn()
                if self._stop.is_set():
                    break
                self.manager.on_stream_end(self.room, message, self)
                if self._stop.wait(0.2):
                    break
        finally:
            self._close_conn()

    def _pump(self, response: http.client.HTTPResponse, current: LiveStream) -> str:
        view = memoryview(self._buffer)
        while not self._stop.is_set():
            if not self.manager.worker_allowed(self.room):
                return "已暂停"
            newest = self.room.stream
            if newest is not None and newest.url != current.url:
                swapped = self._try_swap(newest)
                if swapped is not None:
                    response, current = swapped
            amount = response.readinto(view)
            if not amount:
                return "连接结束（EOF）"
            self.manager.on_bytes(self.room, amount)
        return "已停止"

    def _try_swap(
        self, newest: LiveStream
    ) -> Optional[tuple[http.client.HTTPResponse, LiveStream]]:
        """先连新的，成功后再断旧的。失败时保留旧连接，过几秒再试。"""
        now = time.monotonic()
        if now < self._next_swap_try:
            return None
        try:
            new_conn, new_response, _final = open_live_stream(newest.url)
        except (OSError, http.client.HTTPException, SourceError, ValueError) as exc:
            self._next_swap_try = now + LIVE_SWAP_RETRY
            self.manager.note_swap_error(self.room, _error_text(exc))
            return None
        with self._conn_lock:
            old = self._conn
            self._conn = new_conn
        if old is not None:
            try:
                old.close()
            except OSError:
                pass
        self._next_swap_try = 0.0
        self.manager.on_connect(self.room, newest, self, swapped=True)
        return new_response, newest


def _dedupe_live_rooms(rooms: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """翻页拿到的候选去重（同名房间可能跨页重复），按人气降序。"""
    seen: set[int] = set()
    result: list[dict[str, Any]] = []
    for room in rooms:
        room_id = _nonneg_int(room.get("room_id"))
        if room_id <= 0 or room_id in seen:
            continue
        seen.add(room_id)
        result.append(room)
    result.sort(key=lambda item: -_nonneg_int(item.get("online")))
    return result


class LiveManager:
    """直播源的房间管理：选房、取流、换流、补位、冷却、速率与状态。

    所有 B 站 API 调用都走 v1.1 的同一个 `BiliClient`，因此与录播共用
    ≥10 秒的全局限流和风控退避；退避期间已建立的直播连接继续拉。
    """

    def __init__(
        self,
        live_cfg: Optional[dict[str, Any]] = None,
        *,
        client: BiliClient,
        stop_event: Optional[threading.Event] = None,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], dt.datetime] = now_local,
        on_bytes: Optional[Callable[[int], None]] = None,
    ):
        self.client = client
        self.stop_event = stop_event or threading.Event()
        self._clock = clock
        self._now = now
        self._sink = on_bytes
        self._lock = threading.RLock()
        self.config: dict[str, Any] = copy.deepcopy(DEFAULT_LIVE)
        self._rooms: dict[int, LiveRoom] = {}
        self._gate: Callable[[], bool] = lambda: True
        self._thread: Optional[threading.Thread] = None
        self._meter = RateMeter()
        self._areas: list[dict[str, Any]] = []
        self._areas_at = 0.0
        self._candidates: list[dict[str, Any]] = []
        self._candidates_at = 0.0
        self._auto_blocked: dict[int, float] = {}
        self._taken_auto: set[int] = set()
        self._uname_cache: dict[int, str] = {}
        self._next_auto_at = 0.0
        self._tick_seq = 0
        self.last_error: Optional[str] = None
        self._last_error_log = 0.0
        if live_cfg:
            self.apply_config(live_cfg)

    # -- 配置 --------------------------------------------------------------
    def apply_config(self, live_cfg: dict[str, Any]) -> None:
        with self._lock:
            self.config = copy.deepcopy(live_cfg)
            wanted = {item["room_id"]: item for item in live_cfg.get("rooms", [])}
            for room_id in list(self._rooms):
                room = self._rooms[room_id]
                if room.origin == "manual" and room_id not in wanted:
                    self._halt_locked(room)
                    del self._rooms[room_id]
            for room_id, item in wanted.items():
                room = self._rooms.get(room_id)
                if room is not None and room.origin != "manual":
                    self._halt_locked(room)
                    room = None
                if room is None:
                    room = LiveRoom(room_id=room_id, origin="manual")
                    self._rooms[room_id] = room
                room.note = item.get("note", "")
                room.enabled = bool(item.get("enabled", True))
                if not room.enabled:
                    self._halt_locked(room)
                    room.state = "disabled"
            if not live_cfg.get("enabled") or not live_cfg.get("autofill", {}).get(
                "enabled"
            ):
                for room_id, room in list(self._rooms.items()):
                    if room.origin == "auto":
                        self._halt_locked(room)
                        del self._rooms[room_id]

    # -- 闸门 --------------------------------------------------------------
    def set_gate(self, gate: Callable[[], bool]) -> None:
        """程序层开关：停止/时段外/循环暂停/日上限/已达目标（保底 0）时关。"""
        self._gate = gate

    def gate_open(self) -> bool:
        try:
            return bool(self._gate())
        except Exception:  # 闸门异常时按关闭处理，绝不让直播失控
            return False

    def worker_allowed(self, room: LiveRoom) -> bool:
        with self._lock:
            return (
                bool(self.config.get("enabled"))
                and not self.stop_event.is_set()
                and self._rooms.get(room.room_id) is room
                and room.state in ("playing", "waiting")
                and self.gate_open()
            )

    def _halt_locked(self, room: LiveRoom) -> None:
        worker, room.worker = room.worker, None
        # 地址还有效就留着，恢复运行时直接重挂，不用再打一次接口。
        if room.stream is not None and live_needs_refresh(room.stream.expires, self._now()):
            room.stream = None
        room.state = "disabled" if not room.enabled else "waiting"
        room.since = None
        room.recheck_at = 0.0
        if worker is not None:
            worker.halt()

    def _stop_all_locked(self) -> None:
        for room in self._rooms.values():
            self._halt_locked(room)

    def _ensure_worker_locked(self, room: LiveRoom) -> None:
        worker = room.worker
        if worker is not None and worker.is_alive():
            return
        worker = LiveStreamWorker(self, room)
        room.worker = worker
        worker.start()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._maintain_loop, name="live-manager", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        with self._lock:
            self._stop_all_locked()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=2.0)

    def _maintain_loop(self) -> None:
        while not self.stop_event.wait(1.0):
            try:
                self.tick()
            except Exception as exc:  # 维护线程必须活着
                self._note_error(f"直播维护线程异常：{_error_text(exc)}")
                self.stop_event.wait(2.0)

    def _note_error(self, text: str) -> None:
        self.last_error = text[:300]
        stamp = self._clock()
        if stamp - self._last_error_log >= 120.0:
            self._last_error_log = stamp
            log.warning("%s", text[:200])

    # -- 每轮调度 ----------------------------------------------------------
    def tick(self, now: Optional[dt.datetime] = None) -> None:
        now = now or self._now()
        cfg = self.config
        if not cfg.get("enabled") or self.stop_event.is_set():
            with self._lock:
                self._stop_all_locked()
            return
        if not self.gate_open():
            with self._lock:
                self._stop_all_locked()
            return
        if self._needs_candidates():
            try:
                self.refresh_candidates()
            except BiliUnavailable as exc:
                self._note_error(f"取直播候选失败：{exc}")
            except BiliError as exc:
                self._note_error(f"取直播候选失败：{exc}")
        for action, room in self._plan(now):
            if action in ("fetch", "refresh"):
                try:
                    self._fetch_stream(room, now)
                except BiliUnavailable:
                    break
                except BiliError as exc:
                    with self._lock:
                        self._bump_failure_locked(room, str(exc), now)
                    self._note_error(f"取直播地址失败：{exc}")
            elif action == "meta":
                self._fetch_meta(room)

    def _active_manual_locked(self) -> list[LiveRoom]:
        """还占着名额的手动房间：停用/下播/冷却中的不算，名额让给自动补位。"""
        return [
            room
            for room in self._rooms.values()
            if room.origin == "manual"
            and room.enabled
            and room.state not in ("offline", "cooldown", "disabled")
        ]

    def _needs_candidates(self) -> bool:
        with self._lock:
            cfg = self.config
            if not cfg.get("autofill", {}).get("enabled"):
                return False
            manual = self._active_manual_locked()
            auto = [r for r in self._rooms.values() if r.origin == "auto"]
            if len(manual) + len(auto) >= int(cfg.get("max_rooms", 6)):
                return False
            return self._clock() - self._candidates_at >= LIVE_CANDIDATE_TTL

    def refresh_candidates(self) -> None:
        """人气榜候选：父分区过滤 + 排除列表；全局限流下最多 3 页。"""
        cfg = self.config
        parents = [
            int(p) for p in cfg.get("autofill", {}).get("parent_area_ids", []) if int(p) > 0
        ]
        collected: list[dict[str, Any]] = []
        for page in range(1, LIVE_CANDIDATE_PAGES + 1):
            batch = self.client.live_room_list(0, page, 30)
            if not batch:
                break
            collected.extend(batch)
            if parents:
                matched = [r for r in collected if r["parent_area_id"] in parents]
                if len(matched) >= 12:
                    break
        if parents:
            collected = [r for r in collected if r["parent_area_id"] in parents]
        collected = _dedupe_live_rooms(collected)
        exclude = {int(x) for x in cfg.get("autofill", {}).get("exclude_room_ids", [])}
        with self._lock:
            exclude |= {r.room_id for r in self._rooms.values() if r.origin == "manual"}
        rooms = [r for r in collected if r["room_id"] not in exclude]
        rooms.sort(key=lambda r: -r["online"])
        with self._lock:
            self._candidates = rooms
            self._candidates_at = self._clock()
            self._taken_auto = {r.room_id for r in self._rooms.values() if r.origin == "auto"}

    def _next_candidate_locked(self, now: dt.datetime) -> Optional[dict[str, Any]]:
        blocked = {
            room_id
            for room_id, until in self._auto_blocked.items()
            if until > self._clock()
        }
        for candidate in self._candidates:
            room_id = candidate["room_id"]
            if room_id in self._taken_auto or room_id in blocked:
                continue
            if room_id in self._rooms:
                continue
            return candidate
        return None

    def _plan(self, now: dt.datetime) -> list[tuple[str, LiveRoom]]:
        plan: list[tuple[str, LiveRoom]] = []
        with self._lock:
            cfg = self.config
            for room in list(self._rooms.values()):
                if room.origin != "manual":
                    continue
                if not room.enabled:
                    self._halt_locked(room)
                    room.state = "disabled"
                    continue
                if room.state == "disabled":
                    # 重新启用的房间：从 disabled 复活，等下一轮取流
                    room.state = "waiting"
                if room.cooldown_until is not None:
                    if now >= room.cooldown_until:
                        room.cooldown_until = None
                        room.failures = 0
                        room.last_error = None
                        room.state = "waiting"
                    else:
                        self._halt_locked(room)
                        room.state = "cooldown"
                        continue
                if room.offline_until is not None:
                    if now >= room.offline_until:
                        room.offline_until = None
                        room.state = "waiting"
                    else:
                        self._halt_locked(room)
                        room.state = "offline"
                        continue
            manual_active = self._active_manual_locked()
            auto_rooms = [r for r in self._rooms.values() if r.origin == "auto"]
            if not cfg.get("autofill", {}).get("enabled"):
                for room in auto_rooms:
                    self._halt_locked(room)
                    self._rooms.pop(room.room_id, None)
                auto_rooms = []
            else:
                # 低码率淘汰：自动补位房间挂满 warmup 后平均速率太低就换掉
                evict_now = self._clock()
                self._evict_times = [t for t in getattr(self, "_evict_times", []) if evict_now - t < 60.0]
                for room in list(auto_rooms):
                    if len(self._evict_times) >= LIVE_EVICT_PER_MINUTE:
                        break
                    if room.state != "playing" or room.since is None:
                        continue
                    age = (now - room.since).total_seconds()
                    if age < LIVE_LOW_RATE_WARMUP:
                        continue
                    if room.total_bytes / age / MIB < LIVE_LOW_RATE_MBPS:
                        self._halt_locked(room)
                        self._rooms.pop(room.room_id, None)
                        self._taken_auto.discard(room.room_id)
                        self._auto_blocked[room.room_id] = evict_now + LIVE_LOW_RATE_BLOCK
                        self._evict_times.append(evict_now)
                        self._evicted_total = getattr(self, "_evicted_total", 0) + 1
                        auto_rooms.remove(room)
                        self._next_auto_at = 0.0
                capacity = max(0, int(cfg.get("max_rooms", 6)) - len(manual_active))
                while len(auto_rooms) > capacity:
                    room = auto_rooms.pop()
                    self._halt_locked(room)
                    self._rooms.pop(room.room_id, None)
                if len(auto_rooms) < capacity and self._clock() >= self._next_auto_at:
                    candidate = self._next_candidate_locked(now)
                    if candidate is None:
                        self._next_auto_at = self._clock() + 5.0
                    else:
                        room = LiveRoom(
                            room_id=candidate["room_id"],
                            origin="auto",
                            title=candidate.get("title", ""),
                            uname=candidate.get("uname", ""),
                            area=candidate.get("area", ""),
                            online=_nonneg_int(candidate.get("online")),
                        )
                        room.meta_fetched = bool(room.uname)
                        if room.uname:
                            self._uname_cache[room.room_id] = room.uname
                        self._rooms[room.room_id] = room
                        self._taken_auto.add(room.room_id)
                        auto_rooms.append(room)
            now_mono = self._clock()
            for room in list(self._rooms.values()):
                if room.state in ("disabled", "offline", "cooldown"):
                    continue
                if room.state == "playing" and room.stream is not None:
                    if live_needs_refresh(room.stream.expires, now):
                        plan.append(("refresh", room))
                    elif not room.meta_fetched:
                        plan.append(("meta", room))
                    continue
                if room.stream is not None and not live_needs_refresh(
                    room.stream.expires, now
                ):
                    # 暂停前拿到的地址还有效：恢复后直接重挂，不再打接口。
                    room.state = "playing"
                    self._ensure_worker_locked(room)
                    continue
                if room.recheck_at and now_mono < room.recheck_at:
                    continue
                plan.append(("fetch", room))
        fetches = [item for item in plan if item[0] == "fetch"]
        refreshes = [item for item in plan if item[0] == "refresh"]
        metas = [item for item in plan if item[0] == "meta"]
        # 取流：手动房间优先，同类里轮转（避免某个房间每次排在后面饿死）；
        # 换流：不分来源一律轮转，换流有 3 分钟余量，晚一轮没有影响。
        with self._lock:
            self._tick_seq += 1
            seq = self._tick_seq

        def rotate(items: list[tuple[str, LiveRoom]]) -> list[tuple[str, LiveRoom]]:
            if not items:
                return items
            shift = seq % len(items)
            return items[shift:] + items[:shift]

        manual = [item for item in fetches if item[1].origin == "manual"]
        auto = [item for item in fetches if item[1].origin != "manual"]
        fetches = rotate(manual) + rotate(auto)
        refreshes = rotate(refreshes)
        chosen = fetches[:2]
        if len(chosen) < 2:
            chosen += refreshes[: 2 - len(chosen)]
        return chosen + metas[:1]

    # -- 取流 --------------------------------------------------------------
    def _fetch_stream(self, room: LiveRoom, now: dt.datetime) -> None:
        cfg = self.config
        parsed = parse_live_playinfo(self.client.live_playinfo(room.room_id, LIVE_MAX_QN))
        if parsed["live_status"] != 1:
            self._mark_offline(room, "主播未开播", now)
            return
        if parsed["current_qn"] < parsed["max_qn"]:
            second = parse_live_playinfo(
                self.client.live_playinfo(room.room_id, parsed["max_qn"])
            )
            if second["live_status"] != 1:
                self._mark_offline(room, "主播未开播", now)
                return
            if second["entries"]:
                parsed = second
        stream = pick_live_stream(parsed, cfg.get("prefer_codec", "hevc"))
        if stream is None:
            self._mark_offline(room, "没有可用的 FLV 直播流", now)
            return
        if room.origin == "auto" and parsed["max_qn"] < int(cfg.get("min_qn", 10000)):
            self._drop_auto(
                room,
                f"最高清晰度 {live_qn_desc(parsed['max_qn'])} 低于下限"
                f" {live_qn_desc(cfg.get('min_qn'))}",
            )
            return
        with self._lock:
            if self._rooms.get(room.room_id) is not room:
                return
            room.stream = stream
            room.qn = stream.qn
            room.codec = stream.codec
            room.max_qn = parsed["max_qn"] or stream.qn
            room.state = "playing"
            room.recheck_at = 0.0
            room.failures = 0
            room.last_error = None
            if parsed["title"]:
                room.title = parsed["title"]
            self._ensure_worker_locked(room)
        # 标题/主播名放到下一轮单独取（每轮最多 1 个房间），免得一次 tick
        # 连续打 4 个接口、把其他房间的取流都拖住。

    def _fetch_meta(self, room: LiveRoom) -> None:
        """标题/分区/主播名：每个房间只取一次，失败不影响拉流。"""
        with self._lock:
            if room.meta_fetched or self._rooms.get(room.room_id) is not room:
                return
            uname = room.uname or self._uname_cache.get(room.room_id, "")
        try:
            info = self.client.live_room_info(room.room_id)
        except BiliError as exc:
            self._note_error(f"取直播间信息失败：{exc}")
            return
        if not uname:
            try:
                uname = self.client.live_anchor(room.room_id)
            except BiliError:
                uname = ""
        with self._lock:
            if self._rooms.get(room.room_id) is not room:
                return
            room.title = info["title"] or room.title
            room.area = info["area"] or room.area
            room.online = info["online"] or room.online
            if uname:
                room.uname = uname
                self._uname_cache[room.room_id] = uname
            room.meta_fetched = True

    def _mark_offline(self, room: LiveRoom, message: str, now: dt.datetime) -> None:
        with self._lock:
            if self._rooms.get(room.room_id) is not room:
                return
            self._halt_locked(room)
            room.state = "offline"
            room.last_error = message[:200]
            if room.origin == "manual":
                room.offline_until = now + dt.timedelta(seconds=LIVE_OFFLINE_RECHECK)
            else:
                self._auto_blocked[room.room_id] = self._clock() + LIVE_OFFLINE_RECHECK
                self._rooms.pop(room.room_id, None)
                self._taken_auto.discard(room.room_id)
                self._next_auto_at = 0.0

    def _drop_auto(self, room: LiveRoom, message: str) -> None:
        with self._lock:
            self._halt_locked(room)
            room.last_error = message[:200]
            self._auto_blocked[room.room_id] = self._clock() + LIVE_CANDIDATE_TTL
            self._rooms.pop(room.room_id, None)
            self._taken_auto.discard(room.room_id)
            self._next_auto_at = 0.0

    def _bump_failure_locked(
        self, room: LiveRoom, message: str, now: dt.datetime
    ) -> None:
        if self._rooms.get(room.room_id) is not room:
            return
        room.failures += 1
        room.last_error = message[:200]
        room.stream = None
        room.recheck_at = self._clock() + LIVE_RECONNECT_DELAY
        room.state = "waiting"
        if room.failures >= LIVE_FAILURES:
            room.cooldown_until = now + dt.timedelta(seconds=LIVE_COOLDOWN)
            room.state = "cooldown"
            self._halt_locked(room)
            room.state = "cooldown"
            log.info(
                "直播间 %s 连续失败 %s 次，冷却 %s 分钟",
                room.room_id,
                room.failures,
                LIVE_COOLDOWN // 60,
            )

    # -- 拉流线程回调 ------------------------------------------------------
    def on_connect(
        self,
        room: LiveRoom,
        stream: LiveStream,
        worker: Optional[LiveStreamWorker] = None,
        swapped: bool = False,
    ) -> None:
        with self._lock:
            if self._rooms.get(room.room_id) is not room:
                return
            if worker is not None and room.worker is not worker:
                return
            room.state = "playing"
            room.qn = stream.qn or room.qn
            room.codec = stream.codec or room.codec
            if room.since is None:
                room.since = self._now()
            if not swapped:
                room.rx_conn = 0
            room.last_error = None

    def on_bytes(self, room: LiveRoom, amount: int) -> None:
        if amount <= 0:
            return
        with self._lock:
            if self._rooms.get(room.room_id) is not room:
                return
            room.total_bytes += int(amount)
            room.rx_conn = getattr(room, "rx_conn", 0) + int(amount)
            room.failures = 0
            room.meter.add(amount)
            self._meter.add(amount)
        if self._sink is not None:
            self._sink(int(amount))

    def on_connect_error(
        self, room: LiveRoom, message: str, worker: Optional[LiveStreamWorker] = None
    ) -> None:
        with self._lock:
            if worker is not None and room.worker is not worker:
                return
            self._bump_failure_locked(room, message, self._now())

    def on_stream_end(
        self, room: LiveRoom, message: str, worker: Optional[LiveStreamWorker] = None
    ) -> None:
        with self._lock:
            if worker is not None and room.worker is not worker:
                return
            if self._rooms.get(room.room_id) is not room:
                return
            room.stream = None
            room.state = "waiting"
            room.recheck_at = self._clock() + LIVE_RECONNECT_DELAY
            if getattr(room, "rx_conn", 0) <= 0:
                self._bump_failure_locked(room, message, self._now())
            elif message and "EOF" not in message:
                room.last_error = message[:200]

    def note_swap_error(self, room: LiveRoom, message: str) -> None:
        with self._lock:
            room.last_error = f"换流失败：{message}"[:200]

    # -- 速率与状态 --------------------------------------------------------
    def rate_bps(self) -> float:
        return self._meter.bytes_per_second()

    def rate_mbps(self) -> float:
        return round(self.rate_bps() / MIB, 3)

    def has_active(self) -> bool:
        with self._lock:
            return any(
                room.state == "playing" and room.stream is not None
                for room in self._rooms.values()
            )

    def has_rooms(self) -> bool:
        """是否还有可能产出直播流量的房间（供状态机的“有源”判断）。

        自动补位开着时也算“有源”：即使手动房间全部下播，仍能补上新房间，
        否则状态机会先判成 no_source、把闸门关掉，补位就永远跑不起来了。
        """
        with self._lock:
            cfg = self.config
            if not cfg.get("enabled"):
                return False
            if any(
                room.enabled
                and room.state not in ("disabled", "offline", "cooldown")
                for room in self._rooms.values()
            ):
                return True
            autofill = cfg.get("autofill", {})
            return bool(autofill.get("enabled")) and int(cfg.get("max_rooms", 0)) > 0

    def snapshot(self, now: Optional[dt.datetime] = None) -> dict[str, Any]:
        now = now or self._now()
        with self._lock:
            active: list[dict[str, Any]] = []
            for room in self._rooms.values():
                if room.state != "playing" or room.stream is None:
                    continue
                active.append(
                    {
                        "room_id": room.room_id,
                        "title": room.title,
                        "uname": room.uname,
                        "area": room.area,
                        "qn": room.qn,
                        "qn_desc": live_qn_desc(room.qn),
                        "codec": room.codec,
                        "rate_mbps": room.meter.mbps(),
                        "total_bytes": room.total_bytes,
                        "since": (
                            room.since.isoformat(timespec="seconds")
                            if room.since
                            else None
                        ),
                        "origin": room.origin,
                        "url_expires": (
                            room.stream.expires.isoformat(timespec="seconds")
                            if room.stream.expires
                            else None
                        ),
                    }
                )
            configured = self.config.get("rooms", [])
            rooms: list[dict[str, Any]] = []
            for item in configured:
                room = self._rooms.get(int(item["room_id"]))
                if room is None:
                    rooms.append(
                        {
                            "room_id": int(item["room_id"]),
                            "state": "disabled" if not item.get("enabled") else "waiting",
                            "note": item.get("note", ""),
                            "last_error": None,
                        }
                    )
                    continue
                rooms.append(
                    {
                        "room_id": room.room_id,
                        "state": room.state,
                        "note": room.note,
                        "last_error": room.last_error,
                    }
                )
            return {
                "rate_mbps": self.rate_mbps(),
                "active": active,
                "rooms": rooms,
                "last_error": self.last_error,
            }

    # -- 前端接口 ----------------------------------------------------------
    def areas(self) -> dict[str, Any]:
        with self._lock:
            cached = list(self._areas)
            at = self._areas_at
        if cached and self._clock() - at < LIVE_AREAS_TTL:
            return {"areas": cached, "error": None}
        try:
            areas = self.client.live_areas()
        except BiliError as exc:
            return {"areas": [], "error": str(exc)}
        with self._lock:
            self._areas = areas
            self._areas_at = self._clock()
        return {"areas": areas, "error": None}

    def candidates(self, parent_area_id: int = 0, page: int = 1) -> dict[str, Any]:
        parent = max(0, int(parent_area_id))
        page = max(1, min(50, int(page)))
        try:
            if parent <= 0:
                rooms = self.client.live_room_list(0, page, 30)
            else:
                rooms = []
                for index in range(1, LIVE_CANDIDATE_PAGES + 1):
                    batch = self.client.live_room_list(0, index, 30)
                    rooms.extend(
                        room for room in batch if room["parent_area_id"] == parent
                    )
                    if len(rooms) >= 30:
                        break
                rooms = _dedupe_live_rooms(rooms)
        except BiliError as exc:
            return {"rooms": [], "error": str(exc)}
        return {
            "rooms": [
                {
                    "room_id": room["room_id"],
                    "title": room["title"],
                    "uname": room["uname"],
                    "area": room["area"],
                    "online": room["online"],
                }
                for room in rooms
            ],
            "error": None,
        }

    def probe(self, value: Any) -> dict[str, Any]:
        result: dict[str, Any] = {
            "room_id": None,
            "title": None,
            "uname": None,
            "area": None,
            "live_status": 0,
            "max_qn": 0,
            "max_qn_desc": "",
            "current_qn": 0,
            "codecs": [],
            "error": None,
        }
        try:
            room_id = parse_live_room(value)
        except ConfigError as exc:
            result["error"] = str(exc)
            return result
        result["room_id"] = room_id
        if self.client.in_backoff():
            minutes = int(self.client.backoff_remaining() // 60) + 1
            result["error"] = f"B 站风控退避中，约 {minutes} 分钟后重试"
            return result
        try:
            parsed = parse_live_playinfo(
                self.client.live_playinfo(room_id, LIVE_MAX_QN)
            )
            if parsed["current_qn"] < parsed["max_qn"]:
                second = parse_live_playinfo(
                    self.client.live_playinfo(room_id, parsed["max_qn"])
                )
                if second["entries"]:
                    parsed = second
        except BiliError as exc:
            result["error"] = str(exc)
            return result
        result["room_id"] = parsed["room_id"] or room_id
        result["live_status"] = parsed["live_status"]
        result["max_qn"] = parsed["max_qn"]
        result["max_qn_desc"] = live_qn_desc(parsed["max_qn"]) if parsed["max_qn"] else ""
        result["current_qn"] = parsed["current_qn"]
        result["codecs"] = parsed["codecs"]
        try:
            info = self.client.live_room_info(result["room_id"])
        except BiliError as exc:
            result["error"] = str(exc)
            return result
        result["title"] = info["title"] or None
        result["area"] = info["area"] or None
        uname = ""
        with self._lock:
            uname = self._uname_cache.get(result["room_id"], "")
        if not uname:
            try:
                uname = self.client.live_anchor(result["room_id"])
            except BiliError:
                uname = ""
            if uname:
                with self._lock:
                    self._uname_cache[result["room_id"]] = uname
        result["uname"] = uname or None
        return result


class WorkerPool:
    """按 connections 动态增减线程；线程只在内存里读响应体。"""

    def __init__(self, app: "TrafficApp"):
        self.app = app
        self._lock = threading.Lock()
        self._workers: list[tuple[threading.Thread, threading.Event]] = []
        self._supervisor: Optional[threading.Thread] = None

    def start(self) -> None:
        self.reconcile(self.app.get_config()["connections"])
        self._supervisor = threading.Thread(
            target=self._supervise, name="worker-pool", daemon=True
        )
        self._supervisor.start()

    def _supervise(self) -> None:
        while not self.app.stop_event.wait(0.5):
            try:
                self.reconcile(self.app.get_config()["connections"])
            except Exception as exc:  # 守护线程不能静默死掉
                log.error("连接池调度异常：%s", _error_text(exc))
                self.app.stop_event.wait(1.0)

    def reconcile(self, desired: int) -> None:
        desired = max(1, min(MAX_CONNECTIONS, int(desired)))
        with self._lock:
            self._workers = [
                (thread, event)
                for thread, event in self._workers
                if thread.is_alive()
            ]
            active = [(t, e) for t, e in self._workers if not e.is_set()]
            if len(active) > desired:
                for _thread, event in active[desired:]:
                    event.set()
                active = active[:desired]
            while len(active) < desired:
                event = threading.Event()
                thread = threading.Thread(
                    target=self.app.worker_loop,
                    args=(event,),
                    name=f"download-{len(active) + 1}",
                    daemon=True,
                )
                self._workers.append((thread, event))
                active.append((thread, event))
                thread.start()

    def stop(self) -> None:
        with self._lock:
            for _thread, event in self._workers:
                event.set()
            workers = [thread for thread, _event in self._workers]
        self.app.bucket.wake()
        deadline = time.monotonic() + 3.0
        for thread in workers:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(timeout=remaining)
        if self._supervisor is not None:
            self._supervisor.join(timeout=1.0)


def _create_backup_service(app: "TrafficApp") -> Optional[Any]:
    """初始化网盘备份接口；模块缺失或初始化异常时返回 None，不影响下载。"""
    if backup_module is None:
        log.warning("未找到 app/backup.py，网盘备份接口不可用（其他功能不受影响）")
        return None
    try:
        return backup_module.create_service(ratio_provider=app.backup_ratio)
    except Exception as exc:
        log.error("初始化网盘备份接口失败：%s", _error_text(exc))
        return None


class TrafficApp:
    def __init__(
        self,
        data_dir: str,
        index_path: str,
        bind_host: str = "0.0.0.0",
        port: int = DEFAULT_PORT,
        stats_interval: int = STATS_INTERVAL,
        auth: Optional[Any] = None,
    ):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.index_path = index_path
        # 登录页和 index.html 放同一目录。
        self.login_path = os.path.join(os.path.dirname(os.path.abspath(index_path)), "login.html")
        # 网页登录（auth.WebAuth）；None = 不检查登录，只给单元测试用，main() 一定会设置。
        self.auth = auth
        self.bind_host = bind_host
        self.port = int(port)
        self.stats_interval = max(1, int(stats_interval))
        self.stop_event = threading.Event()
        self._cfg_lock = threading.RLock()
        self._config_write_lock = threading.RLock()
        self._refresh_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._started = False
        self._monitor_thread: Optional[threading.Thread] = None
        self._httpd: Optional[http.server.ThreadingHTTPServer] = None
        self._last_state: Optional[str] = None
        self._last_state_log = 0.0
        self._last_monitor_error: Optional[str] = None
        self._warned_no_proc = False
        self._warned_missing_iface = False
        self._bucket_rate = -1.0
        self._last_stats_error: Optional[str] = None
        self._ratio_latched = False
        self._live_rate_bps = 0.0
        self._live_rate_at = -1e18

        self.config_store = ConfigStore(data_dir)
        self.config = copy.deepcopy(self.config_store.config)
        node_now = now_local()
        self.stats = StatsTracker(data_dir, self.config["reset_time"], node_now)
        self.bili = BiliSourceManager(
            data_dir, self.config["bilibili"], stop_event=self.stop_event
        )
        self.live = LiveManager(
            self.config["live"],
            client=self.bili.client,
            stop_event=self.stop_event,
            on_bytes=self._record_live_bytes,
        )
        self.live.set_gate(self.live_can_transfer)
        self.registry = SourceRegistry()
        self.registry.set_kind_gate("bilibili", self.bili.available)
        self.registry.update(self._source_items(), self.stats.source_totals())
        self.bucket = TokenBucket(0.0)
        self.prog_meter = RateMeter()
        self.pool = WorkerPool(self)

        counters = read_proc_net_dev()
        self._counters = counters
        if counters is None:
            self._ifaces: list[str] = []
            self._iface_in_use: list[str] = []
        else:
            self._ifaces = select_ifaces(list(counters), "auto")
            self._iface_in_use = select_ifaces(
                list(counters), self.config["ratio_mode"]["iface"]
            )
            self.stats.ensure_period(node_now, self.config["reset_time"])
            if not self.stats.has_last_counters():
                self.stats.prime(counters, self._iface_in_use)
        self._network_available = bool(self._iface_in_use)
        self._stats_last_save = -1e18
        if self.stats.exists:
            try:
                age = max(0.0, time.time() - os.path.getmtime(self.stats.path))
                self._stats_last_save = time.monotonic() - min(
                    age, float(self.stats_interval)
                )
            except OSError:
                self._stats_last_save = time.monotonic()
        self._decision = self._make_initial_decision(node_now)
        self.bucket.set_rate(self._decision.target_bps)
        self._bucket_rate = self._decision.target_bps
        # 网盘备份页签的接口（读 /backupctl/status、写 /backupctl/requests）。
        self.backup = _create_backup_service(self)

    def backup_ratio(self) -> dict[str, Any]:
        """网盘备份页签顶部显示的今日/当月上下行比例与目标比例。

        今日取当前统计周期（与 /api/status 的 today 一致），当月 = 本月累计
        （不含今天）+ 今天；没有网络数据时返回 None，前端显示“—”。
        """
        now = now_local()
        with self._cfg_lock:
            target = float(self.config["ratio_mode"]["target_ratio"])
        _since, _prog, rx, tx = self.stats.status_values()
        if not self._network_available:
            rx = tx = None
        base_rx, base_tx = self.stats.month_base(now)
        month_rx = None if rx is None else int(base_rx) + int(rx)
        month_tx = None if tx is None else int(base_tx) + int(tx)
        return {
            "today": ratio_value(rx, tx),
            "month": ratio_value(month_rx, month_tx),
            "target": target,
        }

    def _uplink_link(self) -> Optional[dict[str, Any]]:
        """备份调度器给的预估上行联动数据；没有网盘备份服务时返回 None。

        只读 backup.py 缓存过的 overview.json，异常一律吞掉（退回手动值）。
        """
        service = getattr(self, "backup", None)
        reader = getattr(service, "uplink_plan", None) if service is not None else None
        if reader is None:
            return None
        try:
            link = reader()
        except Exception as exc:  # noqa: BLE001 - 联动失败不能影响下载
            log.warning("读取预估上行联动数据失败：%s", _error_text(exc))
            return None
        return link if isinstance(link, dict) else None

    def _make_initial_decision(self, now: dt.datetime) -> Decision:
        since, prog, rx, tx = self.stats.status_values()
        return compute_decision(
            self.config,
            now,
            since,
            prog,
            rx if self._network_available else None,
            tx if self._network_available else None,
            self._network_available,
            self.registry.has_available(now) or self.live.has_rooms(),
            self._ratio_latched,
            self.stats.month_base(now),
            link=self._uplink_link(),
        )

    def _record_live_bytes(self, amount: int) -> None:
        """直播字节：计入当日累计/小时统计/当前速率（不进令牌桶）。"""
        if amount <= 0:
            return
        self.stats.record_prog(amount, now_local())
        self.prog_meter.add(amount)

    def get_config(self) -> dict[str, Any]:
        with self._cfg_lock:
            return copy.deepcopy(self.config)

    def _source_items(self) -> list[dict[str, Any]]:
        """HTTP 源 + B 站源合成一份注册表输入。"""
        with self._cfg_lock:
            http_sources = copy.deepcopy(self.config["sources"])
        items: list[dict[str, Any]] = [
            {
                "url": item["url"],
                "enabled": item["enabled"],
                "max_rate_mbps": item["max_rate_mbps"],
                "type": "http",
                "label": item["url"],
                "ready": True,
            }
            for item in http_sources
        ]
        items.extend(self.bili.registry_items())
        return items

    def _sync_registry(self) -> None:
        self.registry.update(self._source_items(), self.stats.source_totals())

    def apply_config(self, config: dict[str, Any]) -> None:
        """先落盘，成功后原子替换内存配置并立即刷新速率。"""
        with self._config_write_lock:
            self.config_store.save(config)
            with self._cfg_lock:
                self.config = copy.deepcopy(config)
            self.bili.apply_config(config["bilibili"])
            self.live.apply_config(config["live"])
            self._sync_registry()
            self.bucket.wake()
            self.pool.reconcile(config["connections"])
            self.refresh()
        log.info("配置已保存并生效")

    def set_running(self, running: bool) -> bool:
        with self._config_write_lock:
            with self._cfg_lock:
                config = copy.deepcopy(self.config)
            if config["running"] == running:
                return running
            config["running"] = bool(running)
            self.apply_config(config)
        return bool(running)

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        self.refresh()
        self._maybe_save_stats(now_local(), force=not self.stats.exists)
        self.bili.start()
        self.live.start()
        self.pool.start()
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, name="monitor", daemon=True
        )
        self._monitor_thread.start()
        log.info(
            "服务启动：端口 %s，数据目录 %s，比例模式 %s",
            self.port,
            self.data_dir,
            "开" if self.config["ratio_mode"]["enabled"] else "关",
        )

    def _monitor_loop(self) -> None:
        while not self.stop_event.wait(0.5):
            try:
                self.refresh()
                self._last_monitor_error = None
                self._maybe_save_stats(now_local())
            except Exception as exc:
                text = _error_text(exc)
                if text != self._last_monitor_error:
                    log.error("监控循环异常：%s", text)
                    self._last_monitor_error = text
                self.stop_event.wait(1.0)

    def _maybe_save_stats(self, now: dt.datetime, force: bool = False) -> None:
        if not force and time.monotonic() - self._stats_last_save < self.stats_interval:
            return
        self._stats_last_save = time.monotonic()
        try:
            self.stats.save(now)
            self._last_stats_error = None
        except OSError as exc:
            text = _error_text(exc)
            if text != self._last_stats_error:
                log.error("写入 stats.json 失败：%s", text)
                self._last_stats_error = text

    def refresh(self) -> None:
        # monitor 与配置保存可能同时触发刷新；串行化可避免 /proc 计数乱序观察
        # 被误判为计数器归零而重复累计。
        with self._refresh_lock:
            self._refresh_once()

    def _refresh_once(self) -> None:
        now = now_local()
        with self._cfg_lock:
            config = copy.deepcopy(self.config)
        self._sync_registry()
        self.stats.ensure_period(now, config["reset_time"])
        counters = read_proc_net_dev()
        if counters is None:
            if not self._warned_no_proc:
                self._warned_no_proc = True
                if config["ratio_mode"]["enabled"]:
                    log.warning("没有 /proc/net/dev，比例模式不可用，降级为普通限速")
            self._counters = None
            self._ifaces = []
            self._iface_in_use = []
            network_available = False
        else:
            self._warned_no_proc = False
            self._counters = counters
            self._ifaces = select_ifaces(list(counters), "auto")
            selected = select_ifaces(
                list(counters), config["ratio_mode"]["iface"]
            )
            self._iface_in_use = selected
            network_available = bool(selected)
            self.stats.observe(counters, selected, now)
            if not selected and config["ratio_mode"]["iface"] != "auto":
                if not self._warned_missing_iface:
                    self._warned_missing_iface = True
                    log.warning(
                        "指定网卡 %s 不存在，比例模式不可用",
                        config["ratio_mode"]["iface"],
                    )
            else:
                self._warned_missing_iface = False
        self._network_available = network_available
        since, prog, rx, tx = self.stats.status_values()
        decision = compute_decision(
            config,
            now,
            since,
            prog,
            rx if network_available else None,
            tx if network_available else None,
            network_available,
            self.registry.has_available(now) or self.live.has_rooms(),
            self._ratio_latched,
            self.stats.month_base(now),
            link=self._uplink_link(),
        )
        self._ratio_latched = decision.ratio_latched
        with self._cache_lock:
            self._decision = decision
        # 直播是“底子”：直播实际占的带宽从令牌桶里扣掉，剩下的才给录播/HTTP 源。
        # 直播速率每 5 秒采样一次，避免频繁改动令牌桶。
        stamp = time.monotonic()
        if stamp - self._live_rate_at >= LIVE_RATE_INTERVAL:
            self._live_rate_at = stamp
            self._live_rate_bps = self.live.rate_bps() if config["live"]["enabled"] else 0.0
        bucket_bps = max(0.0, decision.target_bps - self._live_rate_bps)
        if abs(self._bucket_rate - bucket_bps) > 0.5:
            self.bucket.set_rate(bucket_bps)
            self._bucket_rate = bucket_bps
        if decision.state != self._last_state:
            stamp = time.monotonic()
            if self._last_state is None or stamp - self._last_state_log >= 120.0:
                log.info("状态：%s（%s）", decision.state, decision.reason)
                self._last_state_log = stamp
            self._last_state = decision.state

    def can_transfer(self) -> bool:
        with self._cache_lock:
            decision = self._decision
        return decision.target_bps > 0 and decision.state in (
            "running",
            "ratio_reached",
        )

    def live_can_transfer(self) -> bool:
        """直播闸门：默认不受比例模式限制（live.ignore_ratio），
        只在停止、时段外、循环暂停、每日上限、总限速为 0 时关闭。"""
        with self._cache_lock:
            decision = self._decision
        if decision.state == "running":
            return decision.target_bps > 0
        if decision.state == "ratio_reached":
            if decision.target_bps > 0:
                return True
            with self._cfg_lock:
                cfg = self.config
            live_cfg = cfg.get("live") or {}
            return bool(live_cfg.get("ignore_ratio", True)) and float(cfg["max_rate_mbps"]) > 0
        return False

    def _source_can_continue(
        self, source: SourceRuntime, worker_stop: threading.Event
    ) -> bool:
        return (
            not self.stop_event.is_set()
            and not worker_stop.is_set()
            and self.can_transfer()
            and self.registry.is_usable(source.url, now_local())
        )

    def _stream_source(
        self,
        source: SourceRuntime,
        view: memoryview,
        worker_stop: threading.Event,
    ) -> int:
        if source.kind == "bilibili":
            return self._stream_bilibili(source, view, worker_stop)
        return self._stream_http(source, view, worker_stop)

    def _stream_http(
        self,
        source: SourceRuntime,
        view: memoryview,
        worker_stop: threading.Event,
    ) -> int:
        conn: Optional[http.client.HTTPConnection] = None
        total = 0
        try:
            conn, response, _final, size = open_http_stream(
                source.url, random_offset(source)
            )
            self.registry.note_size(source.url, size)
            while self._source_can_continue(source, worker_stop):
                if source.max_rate_mbps > 0:
                    if not source.limiter.acquire(
                        CHUNK_SIZE,
                        lambda: source.max_rate_mbps > 0
                        and self._source_can_continue(source, worker_stop),
                    ):
                        break
                if not self.bucket.acquire(
                    CHUNK_SIZE,
                    lambda: self._source_can_continue(source, worker_stop),
                ):
                    break
                amount = response.readinto(view)
                if not amount:
                    break
                total += amount
                now = now_local()
                self.stats.record_prog(amount, now)
                self.stats.record_source(source.url, amount)
                self.registry.record_bytes(source.url, amount)
                self.prog_meter.add(amount)
            # 只有请求正常结束（读到 EOF 或因暂停主动收手）才算一次成功；
            # 这样“能连上但一读就超时”的源也能累计到 3 次失败并冷却。
            self.registry.mark_success(source.url)
        except (OSError, http.client.HTTPException, SourceError, ValueError) as exc:
            self.registry.mark_failure(source.url, _error_text(exc), now_local())
            if total == 0:
                worker_stop.wait(0.25)
        finally:
            if conn is not None:
                conn.close()
        return total

    def _stream_bilibili(
        self,
        source: SourceRuntime,
        view: memoryview,
        worker_stop: threading.Event,
    ) -> int:
        total = 0
        started = time.monotonic()
        # 同一个源最多连续用 BILI_ROTATE_SECONDS，到点放回去重新选，视频之间轮换。
        while (
            self._source_can_continue(source, worker_stop)
            and time.monotonic() - started < BILI_ROTATE_SECONDS
        ):
            try:
                meta = self.bili.ensure_stream(source.url)
            except BiliUnavailable:
                break
            except BiliError as exc:
                self.registry.mark_failure(source.url, _error_text(exc), now_local())
                break
            urls = [meta.url] + list(meta.backup_urls or [])
            start, end = self.bili.reserve(source.url, BILI_READ_WINDOW)
            conn: Optional[http.client.HTTPConnection] = None
            window_bytes = 0
            try:
                conn, response, _final, size = open_bili_stream(urls, start, end)
            except HttpStatusError as exc:
                if exc.status == 416:
                    # 已经读到文件末尾：从头再来，并让轮询换下一个视频。
                    self.bili.rewind(source.url)
                    self.registry.mark_success(source.url)
                    break
                if exc.status in (403, 404, 410):
                    self.bili.invalidate(
                        source.url, f"播放地址失效（HTTP {exc.status}），重新获取"
                    )
                    self.registry.mark_failure(
                        source.url, f"播放地址失效（HTTP {exc.status}）", now_local()
                    )
                    break
                self.registry.mark_failure(source.url, _error_text(exc), now_local())
                break
            except (OSError, http.client.HTTPException, SourceError, ValueError) as exc:
                self.registry.mark_failure(source.url, _error_text(exc), now_local())
                break
            try:
                self.registry.note_size(source.url, size)
                self.bili.note_size(source.url, size)
                while self._source_can_continue(source, worker_stop):
                    if source.max_rate_mbps > 0:
                        if not source.limiter.acquire(
                            CHUNK_SIZE,
                            lambda: source.max_rate_mbps > 0
                            and self._source_can_continue(source, worker_stop),
                        ):
                            break
                    if not self.bucket.acquire(
                        CHUNK_SIZE,
                        lambda: self._source_can_continue(source, worker_stop),
                    ):
                        break
                    amount = response.readinto(view)
                    if not amount:
                        break
                    total += amount
                    window_bytes += amount
                    now = now_local()
                    self.stats.record_prog(amount, now)
                    self.stats.record_source(source.url, amount)
                    self.registry.record_bytes(source.url, amount)
                    self.prog_meter.add(amount)
                    self.bili.maybe_heartbeat(
                        source.url, self.bili.played_seconds(source.url)
                    )
                self.registry.mark_success(source.url)
            except (OSError, http.client.HTTPException, SourceError, ValueError) as exc:
                self.registry.mark_failure(source.url, _error_text(exc), now_local())
                break
            finally:
                if conn is not None:
                    conn.close()
            size_known = self.bili.size_of(source.url)
            if size_known is not None and end + 1 >= size_known:
                # 这段已经读到文件末尾：下次从头开始，本轮换下一个视频。
                self.bili.rewind(source.url)
                break
            if window_bytes <= 0:
                break
        return total

    def worker_loop(self, worker_stop: threading.Event) -> None:
        buffer = bytearray(CHUNK_SIZE)
        view = memoryview(buffer)
        last_error_log = 0.0
        while not self.stop_event.is_set() and not worker_stop.is_set():
            try:
                if not self.can_transfer():
                    worker_stop.wait(0.3)
                    continue
                source = self.registry.choose(now_local())
                if source is None:
                    worker_stop.wait(0.5)
                    continue
                try:
                    amount = self._stream_source(source, view, worker_stop)
                finally:
                    self.registry.release(source)
                if amount <= 0:
                    worker_stop.wait(0.1)
            except Exception as exc:  # 线程必须活着，错误只低频记录
                stamp = time.monotonic()
                if stamp - last_error_log >= 60.0:
                    log.error("下载线程异常：%s", _error_text(exc))
                    last_error_log = stamp
                worker_stop.wait(0.5)

    def history(self, range_name: str = "month", month: Optional[str] = None) -> dict[str, Any]:
        return self.stats.history(now_local(), range_name, month)

    def status(self) -> dict[str, Any]:
        now = now_local()
        with self._cfg_lock:
            config = copy.deepcopy(self.config)
        with self._cache_lock:
            decision = self._decision
            ifaces = list(self._ifaces)
            iface_in_use = list(self._iface_in_use)
            network_available = self._network_available
        since, prog_bytes, rx_bytes, tx_bytes = self.stats.status_values()
        show_rx = rx_bytes if network_available else None
        show_tx = tx_bytes if network_available else None
        target_ratio = float(config["ratio_mode"]["target_ratio"])
        plan_cfg = config["ratio_mode"].get("planned_upload") or {}
        link = self._uplink_link()
        plan_status, plan_source = resolve_plan_status(plan_cfg, now, link)
        passive_target = (
            ratio_target_rx(show_tx or 0, target_ratio) if network_available else None
        )
        target_rx = passive_target
        planned_extra_rx = 0
        if (
            passive_target is not None
            and plan_status.active
            and config["ratio_mode"]["enabled"]
        ):
            planned_target = ratio_target_rx(
                int(show_tx or 0) + plan_status.forecast_bytes, target_ratio
            )
            target_rx = max(passive_target, planned_target)
            planned_extra_rx = max(0, target_rx - passive_target)
        planned_day_bytes = resolve_planned_tx_bytes(
            plan_cfg, link, since, since + dt.timedelta(days=1)
        )
        sources = self.registry.snapshot(now)
        for item in sources:
            if item.get("type") == "bilibili":
                item.update(self.bili.details(item["url"]))
        return {
            "state": decision.state,
            "reason": decision.reason,
            "rate_mbps": self.prog_meter.mbps(),
            "line": self.stats.line_rates(),
            "today": {
                "since": since.isoformat(timespec="seconds"),
                "prog_bytes": int(prog_bytes),
                "rx_bytes": int(show_rx) if show_rx is not None else None,
                "tx_bytes": int(show_tx) if show_tx is not None else None,
                "ratio": ratio_value(show_rx, show_tx),
                "target_ratio": target_ratio,
                "target_rx_bytes": int(target_rx) if target_rx is not None else None,
                "planned_tx_bytes": int(planned_day_bytes),
                "planned_active": bool(plan_status.active),
                "planned_rx_bytes": int(planned_extra_rx),
                # 四期：auto = 跟着备份调度器；manual = 手填；
                # manual_fallback = 联动不可用（调度器离线/数据过期），退回手填值
                "planned_source": plan_source,
                "planned_link": link_summary(link),
            },
            "ratio_available": bool(network_available),
            "ifaces": ifaces,
            "iface_in_use": iface_in_use,
            "sources": sources,
            "bilibili": self.bili.status(),
            "live": self.live.snapshot(now),
            "hourly": self.stats.hourly(now),
            "version": VERSION,
        }

    def stop(self) -> None:
        self.stop_event.set()
        self.bucket.wake()
        self.pool.stop()
        self.live.stop()
        self.bili.stop()
        if self._monitor_thread is not None:
            self._monitor_thread.join(timeout=2.0)
            self._monitor_thread = None
        try:
            self._maybe_save_stats(now_local())
        except Exception:
            pass

    def create_http_server(self) -> http.server.ThreadingHTTPServer:
        server = ThreadingHTTPServer((self.bind_host, self.port), TrafficHTTPHandler)
        server.app = self
        self.port = int(server.server_address[1])
        self._httpd = server
        return server

    def serve_forever(self) -> None:
        server = self._httpd or self.create_http_server()
        log.info("网页服务监听 %s:%s", self.bind_host, self.port)
        server.serve_forever(poll_interval=0.5)


class ThreadingHTTPServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    app: TrafficApp

    def get_request(self):
        sock, address = super().get_request()
        sock.settimeout(20.0)
        return sock, address


class TrafficHTTPHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: ThreadingHTTPServer

    def log_message(self, _format: str, *args: Any) -> None:
        # 不逐条打印请求，避免 7×24 日志膨胀。
        return

    def _send(
        self,
        status: int,
        body: bytes,
        content_type: str,
        extra_headers: Optional[dict[str, str]] = None,
        cookies: Optional[list[str]] = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Connection", "close")
        if extra_headers:
            for key, value in extra_headers.items():
                self.send_header(key, value)
        for cookie in cookies or []:
            self.send_header("Set-Cookie", cookie)
        self.end_headers()
        if self.command != "HEAD":
            try:
                self.wfile.write(body)
            except OSError:
                pass
        self.close_connection = True

    def _json(
        self, status: int, payload: Any, cookies: Optional[list[str]] = None
    ) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
        self._send(status, body, "application/json; charset=utf-8", cookies=cookies)

    # 未登录也能访问的地址：登录页、登录状态、登录/退出接口。
    PUBLIC_GET = ("/login", "/login.html", "/api/me", "/favicon.ico")
    PUBLIC_POST = ("/api/login", "/api/logout")
    PAGE_PATHS = ("/", "/index.html")

    def _authorize(self) -> bool:
        """先查来源网段（只许私有网段 + Tailscale），再查登录。

        未登录：页面 302 到 /login；接口和其他资源 401 JSON（带 login: true，前端据此跳登录页）。
        """
        self.auth_user = None
        self.auth_via = ""
        peer = self.client_address[0] if self.client_address else ""
        if not is_private_ip(peer):
            self._json(403, {"error": "仅允许私有网段访问"})
            return False
        auth = getattr(self.server.app, "auth", None)
        if auth is None:
            return True
        user, via = auth.current_user(self)
        if user:
            self.auth_user = user
            self.auth_via = via
            return True
        path = urllib.parse.urlsplit(self.path).path
        if self.command in ("GET", "HEAD"):
            if path in self.PUBLIC_GET:
                return True
            if path in self.PAGE_PATHS:
                self._send(
                    302, b"", "text/plain; charset=utf-8", {"Location": "/login"}
                )
                return False
        elif self.command == "POST" and path in self.PUBLIC_POST:
            return True
        self._json(401, {"error": "未登录，请先登录", "login": True})
        return False

    def _serve_html(self, file_path: str, name: str) -> None:
        """发送 index.html / login.html（带同样的 CSP）。"""
        try:
            with open(file_path, "rb") as fh:
                body = fh.read()
        except FileNotFoundError:
            self._send(
                404,
                f"{name} 不存在\n".encode("utf-8"),
                "text/plain; charset=utf-8",
            )
            return
        except OSError:
            self._send(
                500,
                f"读取 {name} 失败\n".encode("utf-8"),
                "text/plain; charset=utf-8",
            )
            return
        self._send(
            200,
            body,
            "text/html; charset=utf-8",
            {
                "Content-Security-Policy": (
                    "default-src 'self'; script-src 'self' 'unsafe-inline'; "
                    "style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
                    "connect-src 'self'; base-uri 'none'; frame-ancestors 'none'"
                )
            },
        )

    def _read_json_body(self) -> tuple[Optional[Any], Optional[dict[str, Any]]]:
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            return None, {"error": "请求体为空"}
        try:
            length = int(raw_length)
        except ValueError:
            return None, {"error": "Content-Length 不合法"}
        if length < 0 or length > MAX_BODY:
            return None, {"error": "请求体过大"}
        body = self.rfile.read(length)
        if len(body) != length:
            return None, {"error": "请求体不完整"}
        try:
            return json.loads(
                body.decode("utf-8"),
                parse_constant=lambda value: (_ for _ in ()).throw(
                    ValueError(f"非法数字 {value}")
                ),
            ), None
        except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
            return None, {"error": "请求体不是合法 JSON"}

    def do_GET(self) -> None:
        try:
            self._handle_get()
        except (BrokenPipeError, ConnectionResetError):
            return
        except Exception as exc:
            log.error("处理 GET 请求异常：%s", _error_text(exc))
            try:
                self._json(500, {"error": "服务器内部错误"})
            except OSError:
                pass

    def _handle_get(self) -> None:
        if not self._authorize():
            return
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        if path == "/api/config":
            self._json(200, self.server.app.get_config())
            return
        if path == "/api/history":
            range_name = (query.get("range") or ["month"])[0]
            month = (query.get("month") or [None])[0]
            try:
                self._json(200, self.server.app.history(range_name, month))
            except ValueError as exc:
                self._json(400, {"error": str(exc)})
            return
        if path == "/api/status":
            self._json(200, self.server.app.status())
            return
        if path == "/api/bili/login/poll":
            key = (query.get("key") or [""])[0]
            self._json(200, self.server.app.bili.login_poll(key))
            return
        if path == "/api/bili/search":
            keyword = (query.get("keyword") or [""])[0]
            try:
                page = int((query.get("page") or ["1"])[0])
            except ValueError:
                page = 1
            self._json(200, self.server.app.bili.search(keyword, page))
            return
        if path == "/api/live/areas":
            self._json(200, self.server.app.live.areas())
            return
        if path == "/api/live/candidates":
            try:
                parent = int((query.get("parent_area_id") or ["0"])[0])
            except ValueError:
                parent = 0
            try:
                page = int((query.get("page") or ["1"])[0])
            except ValueError:
                page = 1
            self._json(200, self.server.app.live.candidates(parent, page))
            return
        if path == "/api/backup" or path.startswith("/api/backup/"):
            self._handle_backup("GET")
            return
        if path in ("/", "/index.html"):
            self._serve_html(self.server.app.index_path, "index.html")
            return
        if path in ("/login", "/login.html"):
            if self.auth_user:
                # 已登录还打开登录页：直接回主页
                self._send(302, b"", "text/plain; charset=utf-8", {"Location": "/"})
                return
            self._serve_html(self.server.app.login_path, "login.html")
            return
        if path == "/api/me":
            auth = getattr(self.server.app, "auth", None)
            if auth is None:
                self._json(200, {"ok": True, "user": None, "auth": False})
                return
            status, payload, cookies = auth.me(self)
            self._json(status, payload, cookies)
            return
        self._json(404, {"error": "接口不存在"})

    def do_POST(self) -> None:
        try:
            self._handle_post()
        except (BrokenPipeError, ConnectionResetError):
            return
        except Exception as exc:
            log.error("处理 POST 请求异常：%s", _error_text(exc))
            try:
                self._json(500, {"error": "服务器内部错误"})
            except OSError:
                pass

    def _handle_post(self) -> None:
        if not self._authorize():
            return
        path = urllib.parse.urlsplit(self.path).path
        if path in ("/api/login", "/api/logout"):
            auth = getattr(self.server.app, "auth", None)
            if auth is None:
                self._json(404, {"error": "未启用登录"})
                return
            if path == "/api/logout":
                status, payload, cookies = auth.logout(self)
                self._json(status, payload, cookies)
                return
            body, error = self._read_json_body()
            if error:
                self._json(400, {"ok": False, "error": error.get("error", "请求格式不对")})
                return
            status, payload, cookies = auth.login(self, body)
            self._json(status, payload, cookies)
            return
        if path == "/api/config":
            payload, error = self._read_json_body()
            if error:
                self._json(400, error)
                return
            try:
                config = validate_config(payload)
                self.server.app.apply_config(config)
            except ConfigError as exc:
                self._json(400, {"error": str(exc)})
                return
            except OSError as exc:
                self._json(500, {"error": f"保存配置失败：{_error_text(exc)}"})
                return
            self._json(200, self.server.app.get_config())
            return
        if path == "/api/control":
            payload, error = self._read_json_body()
            if error:
                self._json(400, error)
                return
            if not isinstance(payload, dict) or not isinstance(
                payload.get("running"), bool
            ):
                self._json(400, {"error": "running 必须是 true 或 false"})
                return
            try:
                running = self.server.app.set_running(payload["running"])
            except OSError as exc:
                self._json(500, {"error": f"保存配置失败：{_error_text(exc)}"})
                return
            self._json(200, {"running": running})
            return
        if path == "/api/test-source":
            payload, error = self._read_json_body()
            if error:
                self._json(400, error)
                return
            if not isinstance(payload, dict):
                self._json(
                    200, {"ok": False, "mbps": None, "error": "请求体必须是对象"}
                )
                return
            try:
                url = validate_url(payload.get("url"))
            except ConfigError as exc:
                self._json(200, {"ok": False, "mbps": None, "error": str(exc)})
                return
            self._json(200, test_source_download(url))
            return
        if path == "/api/bili/login/start":
            try:
                result = self.server.app.bili.login_start()
            except BiliError as exc:
                self._json(
                    200, {"qr_url": "", "key": "", "error": _error_text(exc)}
                )
                return
            self._json(200, result)
            return
        if path == "/api/bili/logout":
            self.server.app.bili.logout()
            self._json(200, {"ok": True})
            return
        if path == "/api/bili/probe":
            payload, error = self._read_json_body()
            if error:
                self._json(400, error)
                return
            bvid = payload.get("bvid") if isinstance(payload, dict) else None
            result = self.server.app.bili.probe(bvid if isinstance(bvid, str) else "")
            self._json(200, result)
            return
        if path == "/api/live/probe":
            payload, error = self._read_json_body()
            if error:
                self._json(400, error)
                return
            room = payload.get("room") if isinstance(payload, dict) else None
            result = self.server.app.live.probe(room)
            self._json(200, result)
            return
        if path.startswith("/api/backup/"):
            self._handle_backup("POST")
            return
        self._json(404, {"error": "接口不存在"})

    def _handle_backup(self, method: str) -> None:
        """把 /api/backup/* 交给 app/backup.py；它自己的异常不会影响这里。"""
        service = getattr(self.server.app, "backup", None)
        if service is None:
            self._json(503, {"error": "网盘备份接口不可用"})
            return
        try:
            parsed = urllib.parse.urlsplit(self.path)
            if method == "POST":
                status, payload = service.handle_post(self, parsed.path)
            else:
                status, payload = service.handle_get(
                    parsed.path, urllib.parse.parse_qs(parsed.query)
                )
        except Exception as exc:
            log.error("网盘备份接口异常：%s", _error_text(exc))
            status, payload = 500, {"error": "服务器内部错误"}
        self._json(status, payload)

    def do_HEAD(self) -> None:
        self.do_GET()


def _env_port(default: int) -> int:
    raw = os.environ.get("WEB_PORT", str(default))
    try:
        port = int(raw)
    except ValueError:
        raise SystemExit(f"WEB_PORT 不是整数：{raw}")
    if not (1 <= port <= 65535):
        raise SystemExit("WEB_PORT 必须在 1-65535 之间")
    return port


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )
    data_dir = os.environ.get("DATA_DIR", "/data")
    index_path = os.environ.get(
        "INDEX_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
    )
    port = _env_port(DEFAULT_PORT)
    if os.environ.get("WEB_PASSWORD"):
        log.warning("WEB_PASSWORD 已不再使用：网页改为群晖账号登录（和照片网页共用）")
    try:
        app = TrafficApp(
            data_dir=data_dir,
            index_path=index_path,
            bind_host="0.0.0.0",
            port=port,
            auth=auth_module.WebAuth.from_env(data_dir),
        )
        server = app.create_http_server()
    except OSError as exc:
        log.error("启动失败：%s", _error_text(exc))
        return 1

    def _shutdown(_signum: int, _frame: Any) -> None:
        threading.Thread(target=server.shutdown, name="shutdown", daemon=True).start()

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _shutdown)
            except (ValueError, OSError):
                pass

    log.info("下行流量生成器 %s 启动，数据目录 %s", VERSION, data_dir)
    try:
        app.start()
        app.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        try:
            server.shutdown()
        except Exception:
            pass
        server.server_close()
        app.stop()
        log.info("已停止")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
