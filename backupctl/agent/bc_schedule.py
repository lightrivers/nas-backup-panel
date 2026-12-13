"""三期：上传/打包计划 `schedule.json`（接口约定 §6）。

- 计划文件在 `<backupctl>/schedule.json`，只有调度器写；`status/schedule.json`
  是给网页看的副本（由 `bc_collect.collect_schedule` 生成）。
- 校验：bwlimit 正则、max_hours 0.5–12、max_packages 0–10、max_pending 1–5、
  上传窗口与打包开始时刻不重叠。
- 提醒（不拒绝）：上传窗口覆盖周一 10:00 时，DSM 自动更新会重启 NAS，正在跑的
  上传会被打断；`set_schedule` 的回执里要明确提示用户。
- 每次保存先把旧计划备份到 `backups/schedule.json.<YYYYMMDD-HHMMSS>`（保留 30 份）。

本模块不启动任何任务；窗口计算是纯函数，方便测试。
"""
from __future__ import annotations

import copy
import glob
import json
import os
import re
from datetime import datetime, timedelta

from bc_util import (TZ, at_time, atomic_write_text, ensure_dir, iso, json_text,
                     now as util_now, parse_hhmm, parse_iso, read_json,
                     write_json_if_changed)

# 契约 §6 的 rclone 限速语法。
BW_LIMIT_RE = re.compile(
    r"^(|[0-9]+(\.[0-9]+)?[KMG]?|"
    r"([0-9]{2}:[0-9]{2},(off|[0-9]+(\.[0-9]+)?[KMG]?)\s*){1,6})$"
)
BACKUP_PREFIX = "schedule.json."
BACKUP_KEEP = 30
BACKUP_ID_RE = re.compile(r"^\d{8}-\d{6}$")
MONDAY_TEN_MINUTES = 10 * 60          # 周一 00:00 起算的 10:00
WEEK_MINUTES = 7 * 24 * 60

DEFAULT_SCHEDULE = {
    "schema": 1,
    "upload": {"enabled": True, "start": "01:00", "max_hours": 7, "bwlimit": "",
               "days": [1, 2, 3, 4, 5, 6, 7], "max_packages": 2},
    "pack": {"enabled": True, "start": "20:00", "days": [1, 2, 3, 4, 5, 6, 7],
             "max_pending": 2},
    # 四期：月度增量。默认开（还要 config.inc.enabled 也开、全量队列清空才会打）；
    # 1.2.7 以前写出的 schedule.json 里是 false，部署后由用户在网页保存一次计划即可打开。
    "inc": {"enabled": True, "day_of_month": 1, "start": "20:00"},
    "remote_list": {"enabled": False, "weekday": 7, "start": "12:00"},
    "spotcheck": {"enabled": False, "weekday": 7, "nth": 1, "start": "10:00"},
    "pause_until": None,
    "paused_forever": False,
}

# 字段白名单：顶层和每层嵌套都只认这些。未知字段一律拒绝/丢弃，不写进 schedule.json
# （避免网页或手改塞进来的额外字段被合并、备份、再带出去）。
TOP_FIELDS = frozenset(DEFAULT_SCHEDULE)
NESTED_FIELDS = {
    name: frozenset(value)
    for name, value in DEFAULT_SCHEDULE.items() if isinstance(value, dict)
}


# status/schedule.json 专有、§6 输入里没有的字段：网页会把整份状态复制回来提交，
# set_schedule 先剔除它们再做白名单。
STATUS_ONLY_FIELDS = ("generated_at", "source", "schema")


def strip_status_fields(obj):
    """去掉 status 副本专有字段（generated_at/source/schema），其余原样保留。"""
    if not isinstance(obj, dict):
        return obj
    return {key: value for key, value in obj.items() if key not in STATUS_ONLY_FIELDS}


def unknown_fields(obj):
    """返回未知字段的路径（只字段名，绝不带值）：["secret", "upload.secret"]。"""
    found = []
    if not isinstance(obj, dict):
        return found
    for key, value in obj.items():
        if key not in TOP_FIELDS:
            found.append(str(key))
            continue
        allowed = NESTED_FIELDS.get(key)
        if allowed is None or not isinstance(value, dict):
            continue
        for sub in value:
            if sub not in allowed:
                found.append("%s.%s" % (key, sub))
    return found


def strip_unknown(obj):
    """去掉未知字段后的副本（值本身不动）。"""
    if not isinstance(obj, dict):
        return {}
    clean = {}
    for key, value in obj.items():
        if key not in TOP_FIELDS:
            continue
        allowed = NESTED_FIELDS.get(key)
        if allowed is not None and isinstance(value, dict):
            clean[key] = {sub: copy.deepcopy(sub_value)
                          for sub, sub_value in value.items() if sub in allowed}
        else:
            clean[key] = copy.deepcopy(value)
    return clean


def default_schedule():
    return copy.deepcopy(DEFAULT_SCHEDULE)


def _deep_merge(base, override):
    out = copy.deepcopy(base)
    if not isinstance(override, dict):
        return out
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], value)
        else:
            out[key] = copy.deepcopy(value)
    return out


def normalize(obj):
    """把用户给的部分对象合并到默认值上（缺项用默认值，未知字段去掉）。"""
    merged = _deep_merge(DEFAULT_SCHEDULE, strip_unknown(obj))
    merged["schema"] = 1
    return merged


def merge(base, override):
    """把 override 深度合并进 base（给 set_schedule 用：只给要改的字段也行）。

    未知字段不会合并进来（调用方先用 `unknown_fields` 拒绝）。
    """
    return _deep_merge(base, strip_unknown(override))


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _days_problem(days, label):
    if not isinstance(days, list):
        return "%s 必须是数组（1=周一 … 7=周日）" % label
    for day in days:
        if not _is_int(day) or not 1 <= day <= 7:
            return "%s 里只能有 1..7 的整数" % label
    if len(set(days)) != len(days):
        return "%s 里有重复的星期" % label
    return None


def validate(schedule):
    """校验计划对象；返回中文问题列表（空列表 = 通过）。不抛异常。

    未知字段只报字段名，不回显值（值里可能混着凭据）。
    """
    if not isinstance(schedule, dict):
        return ["计划必须是 JSON 对象"]
    problems = []
    unknown = unknown_fields(schedule)
    if unknown:
        shown = "、".join(unknown[:5])
        if len(unknown) > 5:
            shown += "（共 %d 个）" % len(unknown)
        problems.append("计划里有不认识的字段：%s" % shown)

    upload = schedule.get("upload")
    if not isinstance(upload, dict):
        problems.append("upload 必须是对象")
    else:
        if not isinstance(upload.get("enabled"), bool):
            problems.append("upload.enabled 必须是 true 或 false")
        if parse_hhmm(upload.get("start")) is None:
            problems.append("upload.start 必须是 HH:MM（例如 01:00）")
        max_hours = upload.get("max_hours")
        if not _is_number(max_hours):
            problems.append("upload.max_hours 必须是数字")
        elif not 0.5 <= float(max_hours) <= 12:
            problems.append("upload.max_hours 必须在 0.5–12 小时之间")
        max_packages = upload.get("max_packages")
        if not _is_int(max_packages) or not 0 <= max_packages <= 10:
            problems.append("upload.max_packages 必须是 0–10 的整数")
        bwlimit = upload.get("bwlimit")
        if not isinstance(bwlimit, str):
            problems.append("upload.bwlimit 必须是字符串（空串表示不限速）")
        elif not BW_LIMIT_RE.match(bwlimit):
            problems.append(
                "upload.bwlimit 不符合 rclone 限速语法（示例：\"\"、\"5M\"、\"01:00,off 06:00,3M\"）")
        days_problem = _days_problem(upload.get("days"), "upload.days")
        if days_problem:
            problems.append(days_problem)

    pack = schedule.get("pack")
    if not isinstance(pack, dict):
        problems.append("pack 必须是对象")
    else:
        if not isinstance(pack.get("enabled"), bool):
            problems.append("pack.enabled 必须是 true 或 false")
        if parse_hhmm(pack.get("start")) is None:
            problems.append("pack.start 必须是 HH:MM（例如 20:00）")
        days_problem = _days_problem(pack.get("days"), "pack.days")
        if days_problem:
            problems.append(days_problem)
        max_pending = pack.get("max_pending")
        if not _is_int(max_pending) or not 1 <= max_pending <= 5:
            problems.append("pack.max_pending 必须是 1–5 的整数")

    inc = schedule.get("inc")
    if not isinstance(inc, dict):
        problems.append("inc 必须是对象")
    else:
        if not isinstance(inc.get("enabled"), bool):
            problems.append("inc.enabled 必须是 true 或 false")
        day = inc.get("day_of_month")
        if not _is_int(day) or not 1 <= day <= 31:
            problems.append("inc.day_of_month 必须是 1–31 的整数")
        if parse_hhmm(inc.get("start")) is None:
            problems.append("inc.start 必须是 HH:MM")

    remote_list = schedule.get("remote_list")
    if not isinstance(remote_list, dict):
        problems.append("remote_list 必须是对象")
    else:
        if not isinstance(remote_list.get("enabled"), bool):
            problems.append("remote_list.enabled 必须是 true 或 false")
        if not _is_int(remote_list.get("weekday")) or not 1 <= remote_list["weekday"] <= 7:
            problems.append("remote_list.weekday 必须是 1..7 的整数")
        if parse_hhmm(remote_list.get("start")) is None:
            problems.append("remote_list.start 必须是 HH:MM")

    spotcheck = schedule.get("spotcheck")
    if not isinstance(spotcheck, dict):
        problems.append("spotcheck 必须是对象")
    else:
        if not isinstance(spotcheck.get("enabled"), bool):
            problems.append("spotcheck.enabled 必须是 true 或 false")
        if not _is_int(spotcheck.get("weekday")) or not 1 <= spotcheck["weekday"] <= 7:
            problems.append("spotcheck.weekday 必须是 1..7 的整数")
        if not _is_int(spotcheck.get("nth")) or not 1 <= spotcheck["nth"] <= 5:
            problems.append("spotcheck.nth 必须是 1–5 的整数")
        if parse_hhmm(spotcheck.get("start")) is None:
            problems.append("spotcheck.start 必须是 HH:MM")

    if schedule.get("pause_until") is not None:
        if parse_iso(schedule.get("pause_until")) is None:
            problems.append("pause_until 必须是 ISO8601 时间或 null")
    if not isinstance(schedule.get("paused_forever"), bool):
        problems.append("paused_forever 必须是 true 或 false")

    # 上传窗口与打包开始时刻不能重叠（两边都启用时才看）。
    if not problems and isinstance(upload, dict) and isinstance(pack, dict):
        overlap = upload_pack_overlap(upload, pack)
        if overlap:
            problems.append(overlap)
    return problems


def _minutes(hhmm):
    parsed = parse_hhmm(hhmm)
    if parsed is None:
        return None
    return parsed[0] * 60 + parsed[1]


def upload_pack_overlap(upload, pack):
    """返回“重叠”的中文说明；不重叠返回 None。

    上传窗口 = start 起 max_hours 小时（可跨午夜）；打包开始时刻落在窗口内即算重叠。
    """
    if upload.get("enabled") is not True or pack.get("enabled") is not True:
        return None
    start = _minutes(upload.get("start"))
    pack_start = _minutes(pack.get("start"))
    max_hours = upload.get("max_hours")
    if start is None or pack_start is None or not _is_number(max_hours):
        return None
    span = float(max_hours) * 60.0
    if span >= 24 * 60:
        return "上传窗口覆盖整天，打包开始时刻 %s 必然重叠" % pack.get("start")
    if (pack_start - start) % (24 * 60) < span:
        return ("上传窗口 %s–%s 与打包开始时刻 %s 重叠，请把打包挪到上传窗口之外"
                % (upload.get("start"), _end_text(start, span), pack.get("start")))
    return None


def _end_text(start, span_minutes):
    total = int(round(start + span_minutes)) % (24 * 60)
    return "%02d:%02d" % (total // 60, total % 60)


def covers_monday_ten(upload):
    """上传窗口是否覆盖周一 10:00（DSM 自动更新）。"""
    if not isinstance(upload, dict) or upload.get("enabled") is not True:
        return False
    start = _minutes(upload.get("start"))
    max_hours = upload.get("max_hours")
    days = upload.get("days")
    if start is None or not _is_number(max_hours) or not isinstance(days, list):
        return False
    span = float(max_hours) * 60.0
    if span <= 0 or span >= WEEK_MINUTES:
        return span >= WEEK_MINUTES
    for day in days:
        if not _is_int(day):
            continue
        window_start = (day - 1) * 24 * 60 + start
        window_end = window_start + span
        # 找第一个 >= window_start、且 ≡ 周一 10:00（按周重复）的时刻。
        weeks = -(-(window_start - MONDAY_TEN_MINUTES) // WEEK_MINUTES)
        instant = MONDAY_TEN_MINUTES + weeks * WEEK_MINUTES
        if instant < window_end:
            return True
    return False


def monday_update_hint(schedule):
    """给 set_schedule 回执用的提醒文字；不需要提醒返回 None。"""
    if not covers_monday_ten((schedule or {}).get("upload")):
        return None
    return ("注意：上传窗口覆盖周一 10:00。DSM 自动更新通常发生在周一上午，NAS 会重启，"
            "正在跑的上传可能被打断；调度器会在窗口内重启且剩余 ≥30 分钟时补启动一次，"
            "若想避免中断可把上传开始时间或时长挪开。")


def paused(schedule, now):
    """返回 (是否暂停, 原因文字)。pause_until 过了就自动视为没暂停。"""
    if schedule.get("paused_forever"):
        return True, "已暂停（一直）"
    until = parse_iso(schedule.get("pause_until"))
    if until is not None and until > now:
        return True, "已暂停到 %s" % until.strftime("%m-%d %H:%M")
    return False, None


def window_for(now, upload):
    """now 所在的上传窗口：返回 {"start","end","date"} 或 None。

    窗口可能跨午夜，所以要同时看今天和昨天开始的那一段；`days` 决定哪一天开始。
    """
    if not isinstance(upload, dict) or upload.get("enabled") is not True:
        return None
    parsed = parse_hhmm(upload.get("start"))
    max_hours = upload.get("max_hours")
    days = upload.get("days")
    if parsed is None or not _is_number(max_hours) or float(max_hours) <= 0:
        return None
    if not isinstance(days, list) or not days:
        return None
    hours = float(max_hours)
    for offset in (0, -1):
        day = now.astimezone(TZ) + timedelta(days=offset)
        if (day.weekday() + 1) not in days:
            continue
        start = at_time(day, parsed[0], parsed[1])
        end = start + timedelta(minutes=hours * 60)
        if start <= now < end:
            return {"start": start, "end": end, "date": start.strftime("%Y-%m-%d")}
    return None


# ---------------------------------------------------------------------------
# 文件的读写、备份
# ---------------------------------------------------------------------------


def existing_ids(directory):
    ids = set()
    for path in glob.glob(os.path.join(directory, BACKUP_PREFIX + "*")):
        suffix = os.path.basename(path)[len(BACKUP_PREFIX):]
        if BACKUP_ID_RE.match(suffix):
            ids.add(suffix)
    return ids


def _next_backup_id(paths, when):
    """生成严格大于现有所有备份 id 的新 id（与 batches 版本号同一规则）。"""
    taken = existing_ids(paths.backups_dir)
    floor = max(taken) if taken else None
    base = when.astimezone(TZ).replace(microsecond=0)
    if floor is not None:
        try:
            floor_dt = datetime.strptime(floor, "%Y%m%d-%H%M%S").replace(tzinfo=TZ)
        except ValueError:
            floor_dt = None
        if floor_dt is not None and base <= floor_dt:
            base = floor_dt
    for offset in range(0, 7 * 24 * 3600):
        candidate = (base + timedelta(seconds=offset)).strftime("%Y%m%d-%H%M%S")
        if candidate in taken:
            continue
        if floor is not None and candidate <= floor:
            continue
        return candidate
    raise OSError("生成计划备份版本号失败")


def _prune_backups(paths):
    ids = sorted(existing_ids(paths.backups_dir))
    if len(ids) <= BACKUP_KEEP:
        return []
    removed = ids[:-BACKUP_KEEP]
    for old in removed:
        try:
            os.remove(os.path.join(paths.backups_dir, BACKUP_PREFIX + old))
        except OSError:
            continue
    return removed


class ScheduleStore:
    """`<root>/schedule.json` 的读取（mtime 缓存）与保存（备份 + 原子写）。"""

    def __init__(self, cfg, paths, logger=None, now_fn=util_now):
        self.cfg = cfg
        self.paths = paths
        self.logger = logger
        self.now_fn = now_fn
        self.path = os.path.join(paths.root, "schedule.json")
        self._stamp = None
        self._data = None

    def load(self, refresh=False):
        """返回规范化后的计划；文件不存在/损坏/不合法返回 None（宁可不跑，不乱跑）。"""
        try:
            stamp = os.stat(self.path)
        except OSError:
            return None
        key = (getattr(stamp, "st_mtime_ns", None) or stamp.st_mtime, stamp.st_size)
        if not refresh and self._stamp == key and self._data is not None:
            return copy.deepcopy(self._data)
        raw = read_json(self.path, None)
        if not isinstance(raw, dict):
            if self.logger is not None:
                self.logger.warning("schedule.json 读不了或不是 JSON 对象：%s", self.path)
            return None
        dropped = unknown_fields(raw)
        if dropped and self.logger is not None:
            # 旧文件/手改文件里多出来的字段：丢弃并记一行，不阻断调度。
            self.logger.warning("schedule.json 里有未知字段，已忽略：%s",
                                "、".join(dropped[:5]))
        data = normalize(raw)
        problems = validate(data)
        if problems:
            if self.logger is not None:
                self.logger.warning("schedule.json 内容不合法，不按它启动任务：%s",
                                    "；".join(problems[:3]))
            return None
        self._stamp = key
        self._data = data
        return copy.deepcopy(data)

    def current(self):
        """当前计划；文件还没建时用默认值（不写盘）。"""
        return self.load() or default_schedule()

    def ensure(self):
        """文件不存在时写一份默认计划；返回是否新建。"""
        if os.path.exists(self.path):
            return False
        ensure_dir(self.paths.root)
        data = default_schedule()
        write_json_if_changed(self.path, data, mode=0o644)
        self._stamp = None
        self._data = None
        if self.logger is not None:
            self.logger.info("已创建默认上传/打包计划：%s", self.path)
        return True

    def save(self, schedule, reason=""):
        """校验 + 备份旧文件 + 原子写新计划；返回备份 id（之前没有文件时为 None）。"""
        data = normalize(schedule)
        problems = validate(data)
        if problems:
            raise ValueError("；".join(problems))
        backup_id = None
        if os.path.isfile(self.path):
            backup_id = _next_backup_id(self.paths, self.now_fn())
            ensure_dir(self.paths.backups_dir)
            with open(self.path, "rb") as fh:
                old = fh.read()
            # 备份也过滤未知字段（旧文件里的杂项不再复制进下一份备份）；不是 JSON 就原样
            body = old
            try:
                parsed = json.loads(old.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                parsed = None
            if isinstance(parsed, dict):
                body = (json_text(normalize(parsed)) + "\n").encode("utf-8")
            target = os.path.join(self.paths.backups_dir, BACKUP_PREFIX + backup_id)
            with open(target, "wb") as fh:
                fh.write(body)
            try:
                os.chmod(target, 0o644)
            except OSError:
                pass
            _prune_backups(self.paths)
        ensure_dir(self.paths.root)
        atomic_write_text(self.path, json_text(data) + "\n", mode=0o644)
        self._stamp = None
        self._data = None
        if self.logger is not None:
            self.logger.info("计划已保存（备份 %s）：%s", backup_id or "无（首次）", reason)
        return backup_id


def status_payload(schedule, now):
    """`status/schedule.json` 的内容：计划本身 + schema/generated_at/source。"""
    payload = normalize(schedule)
    payload["schema"] = 1
    payload["generated_at"] = iso(now)
    payload["source"] = "agent"
    return payload
