"""四期：月度增量（`pack.py inc`）的估算、时机与判定。

**pack.py inc 的事实**（2026-11-27 只读核对 NAS 上 `/volume1/docker/nasbackup/app/pack.py`）：
- 包名由 pack.py 自己挑：`inc-YYYYMM`；outbox / uploaded 里已有同名时依次加 `-2`、`-3`；
- 打包范围 = `batches.json` 的 `shares`（即 packer 挂载的共享）里**所有** ctime ≥
  `inc_since` 的普通文件，不按 `full` 的条目过滤；符号链接、Synology 元数据目录跳过；
- 成功打包后 pack.py 自己把 `inc_since` 推进到**这次打包开始的时刻**；没有新文件时
  也推进，并打印 `no new files since inc_since; no package created`；
- `--allow-pending` 跳过"outbox 还有包"的预检（调度器都带这个参数，和 full 一致）。

本模块只负责调度器这边的判断，不启动任何进程：
- 估算"自 inc_since 以来变化了多少"（打包前的空间检查、第一次增量过大的拦截）；
- 下一次增量的时刻、推迟/放弃的理由；
- 从 packages/uploaded 里认出增量包。

估算实现和 pack.py 的 `collect_files` 对齐：只统计挂载共享里的普通文件、跳过
`bc_tree` 也跳过的目录、不跟随符号链接；用 ctime（inode change time）而不是 mtime，
和 pack.py 一致（挪目录/改权限都会更新 ctime）。
"""
from __future__ import annotations

import os
import stat
import time
from datetime import datetime, timedelta

from bc_tree import _is_skipped_dir  # 同一个包里复用跳过规则（与 pack.py 对齐）
from bc_util import TZ, iso, parse_hhmm, parse_iso, read_json

ESTIMATE_FILE = "inc_estimate.json"
PACKER_STATE_FILE = "packer.json"
# 估算扫描的截止时间：和目录树扫描一致（超过就返回部分结果，不打包）。
SCAN_DEADLINE_SECONDS = 1800
SCAN_CHECK_EVERY = 500
# inc_since 的比较容差（packer.json 里是浮点秒）。
SINCE_EPSILON = 1e-3


# ---------------------------------------------------------------------------
# 读 inc_since
# ---------------------------------------------------------------------------


def read_inc_since(staging_state_dir):
    """`state/packer.json` 里的 inc_since（float）；没有/坏掉返回 None。

    没有 inc_since 说明一次 full 都还没打成功，pack.py inc 会直接报错，调度器
    也**不应该**去打增量。
    """
    data = read_json(os.path.join(staging_state_dir, PACKER_STATE_FILE), None)
    if not isinstance(data, dict):
        return None
    value = data.get("inc_since")
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number <= 0:
        return None
    return number


def since_iso(value):
    """inc_since（unix 秒）→ ISO8601；给网页显示用。"""
    if value is None:
        return None
    try:
        return iso(datetime.fromtimestamp(float(value), TZ))
    except (TypeError, ValueError, OSError):
        return None


# ---------------------------------------------------------------------------
# 估算
# ---------------------------------------------------------------------------


class Estimator:
    """收集 ctime ≥ inc_since 的文件（目录树扫描时顺手累加，零额外成本）。"""

    def __init__(self, inc_since, shares=None):
        self.inc_since = float(inc_since)
        # shares 给定时只统计这些共享（packer 实际挂载的，即 batches.shares）
        self.shares = set(shares) if shares is not None else None
        self.bytes = 0
        self.files = 0

    def add(self, share, ctime, size):
        """一个普通文件；share 不在统计范围或 ctime 更早就不算。"""
        if self.shares is not None and share not in self.shares:
            return
        try:
            if float(ctime) < self.inc_since:
                return
            self.bytes += max(0, int(size))
            self.files += 1
        except (TypeError, ValueError):
            return

    def payload(self, source, seconds=None, truncated=False, error=None, now=None):
        return {
            "schema": 1,
            "generated_at": iso(now or datetime.now(TZ)),
            "inc_since": self.inc_since,
            "inc_since_at": since_iso(self.inc_since),
            "bytes": int(self.bytes),
            "files": int(self.files),
            "scan_seconds": seconds,
            "source": source,
            "truncated": bool(truncated),
            "error": error,
        }


def scan(cfg, shares, inc_since, deadline_seconds=SCAN_DEADLINE_SECONDS,
         nice=True, now_fn=None):
    """从零扫一遍共享，返回估算 payload（`source="scan"`）。

    目录树扫描不可用/太旧时的兜底。超过期限就停下并标 `truncated=True`
    （调用方不会拿截断的结果去打包）。任何目录读不了只跳过，不抛异常。
    """
    estimator = Estimator(inc_since, shares)
    started = time.time()
    deadline = started + float(deadline_seconds)
    truncated = False
    error = None
    if nice:
        try:
            os.nice(19)
        except (AttributeError, OSError):
            pass
    volume = cfg.volume_dir
    seen = 0
    for share in shares:
        root = os.path.join(volume, share)
        if not os.path.isdir(root):
            continue
        stack = [(root, share)]
        while stack:
            path, rel = stack.pop()
            try:
                entries = list(os.scandir(path))
            except OSError:
                continue
            for entry in entries:
                seen += 1
                if seen % SCAN_CHECK_EVERY == 0 and time.time() > deadline:
                    truncated = True
                    error = "估算超过 %d 秒，已中止" % int(deadline_seconds)
                    break
                try:
                    info = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                name = entry.name
                if stat.S_ISDIR(info.st_mode):
                    if _is_skipped_dir(name):
                        continue
                    stack.append((entry.path, rel + "/" + name))
                elif stat.S_ISREG(info.st_mode):
                    estimator.add(share, info.st_ctime, info.st_size)
            if truncated:
                break
        if truncated:
            break
    return estimator.payload("scan", seconds=int(time.time() - started),
                             truncated=truncated, error=error, now=now_fn() if now_fn else None)


def estimate_matches(estimate, inc_since):
    """估算文件是不是针对当前的 inc_since（packer.json 换了就不算）。"""
    if not isinstance(estimate, dict) or inc_since is None:
        return False
    value = estimate.get("inc_since")
    if isinstance(value, bool) or value is None:
        return False
    try:
        return abs(float(value) - float(inc_since)) < SINCE_EPSILON
    except (TypeError, ValueError):
        return False


def estimate_age_hours(estimate, now):
    """估算文件多久以前生成的（小时）；读不出来返回 None。"""
    if not isinstance(estimate, dict):
        return None
    stamp = parse_iso(estimate.get("generated_at"))
    if stamp is None:
        return None
    try:
        return max(0.0, (now - stamp).total_seconds() / 3600.0)
    except (TypeError, ValueError):
        return None


def estimate_fresh(estimate, inc_since, now, max_age_hours):
    """估算可用 = 针对当前 inc_since、没截断、没出错、不超过 max_age_hours。"""
    if not estimate_matches(estimate, inc_since):
        return False
    if estimate.get("truncated") or estimate.get("error"):
        return False
    age = estimate_age_hours(estimate, now)
    if age is None:
        return False
    return age <= float(max_age_hours)


# ---------------------------------------------------------------------------
# 时机
# ---------------------------------------------------------------------------


def _month_due(plan, year, month):
    """某月的增量时刻；day_of_month 大于当月天数时取当月最后一天。"""
    day = int(plan.get("day_of_month") or 1)
    hour, minute = _hhmm(plan.get("start") or "20:00")
    if month == 12:
        next_first = datetime(year + 1, 1, 1, tzinfo=TZ)
    else:
        next_first = datetime(year, month + 1, 1, tzinfo=TZ)
    last_day = (next_first - timedelta(days=1)).day
    day = max(1, min(day, last_day))
    return datetime(year, month, day, hour, minute, tzinfo=TZ)


def _hhmm(text):
    parsed = parse_hhmm(text) if isinstance(text, str) else None
    if parsed is None:
        return 20, 0
    return parsed


def due_at(plan, now, late_hours=4.0):
    """本月该打增量的时刻；plan 不合法返回 None。

    返回的是**时刻本身**（可能早于 now，表示已经到点、还在补打期限内）。
    `now` 早于本月时刻、或已过本月时刻 + late_hours 时，返回下个月的时刻
    （由调用方比较 `now >= due` 判断"到点没有"）。
    """
    if not isinstance(plan, dict):
        return None
    if plan.get("day_of_month") is None or plan.get("start") is None:
        # 缺项用默认值，和 schedule.validate 的默认一致
        plan = dict(plan)
        plan.setdefault("day_of_month", 1)
        plan.setdefault("start", "20:00")
    try:
        now_local = now.astimezone(TZ)
    except (AttributeError, ValueError):
        return None
    this_month = _month_due(plan, now_local.year, now_local.month)
    late_until = this_month + timedelta(hours=float(late_hours))
    if now_local < late_until:
        return this_month
    year, month = (now_local.year + 1, 1) if now_local.month == 12 else (
        now_local.year, now_local.month + 1)
    return _month_due(plan, year, month)


def next_run_at(plan, now, late_hours=4.0):
    """给网页显示的下一次增量时刻：已到点且还在补打期限内就是本月时刻。"""
    return due_at(plan, now, late_hours)


def this_month_due(plan, now):
    """本月固定的增量时刻（不管补打期限）；plan 不合法返回 None。"""
    if not isinstance(plan, dict):
        return None
    try:
        now_local = now.astimezone(TZ)
    except (AttributeError, ValueError):
        return None
    return _month_due(plan, now_local.year, now_local.month)


def is_due(plan, now, late_hours=4.0):
    """现在是不是"该打、还在补打期限内"：本月时刻 ≤ now ≤ 本月时刻 + late_hours。"""
    due = this_month_due(plan, now)
    if due is None:
        return False
    late_until = due + timedelta(hours=float(late_hours or 0))
    return due <= now <= late_until


def attempt_key(due):
    """执行记录的 key：本月（YYYY-MM）。"""
    return due.astimezone(TZ).strftime("%Y-%m")


def month_key(now):
    return now.astimezone(TZ).strftime("%Y-%m")


# ---------------------------------------------------------------------------
# packages 判定
# ---------------------------------------------------------------------------


def blocking_full_packages(packages):
    """还没完成的全量包（挡住增量）：to_pack / failed / path_missing / packing。

    判断口径（任务书要求写清）：
    - `uploaded`：已传完，不挡；
    - `skipped`（用户手动跳过）：不挡——用户已决定这个包不打；
    - `in_outbox` / `uploading`：包已经做好了，数据已落地，不挡（增量打的是
      打包之后的新变化，与它在不在 outbox 无关）；
    - `packing` / `to_pack` / `failed` / `path_missing`：还没打出来，挡——
      `path_missing` 虽然是"已知坏包、打包时自动跳过"，但它代表这条全量数据还没
      备份；先由用户重排照片批次，全量队列清空后再开增量（方案第 317 行、待定 #4）。
    """
    blocked = []
    for item in packages or []:
        if not isinstance(item, dict):
            continue
        if item.get("kind") != "full":
            continue
        if item.get("state") in ("uploaded", "skipped", "in_outbox", "uploading"):
            continue
        blocked.append(item.get("name") or "?")
    return blocked


def pending_inc_packages(packages):
    """还没传完的增量包（在 outbox / 正在打 / 正在传 / 待重试）。"""
    pending = []
    for item in packages or []:
        if not isinstance(item, dict) or item.get("kind") != "inc":
            continue
        if item.get("state") in ("in_outbox", "uploading", "packing"):
            pending.append(item.get("name") or "?")
    return pending


def first_inc(uploaded):
    """还没成功传过任何增量包（"第一次增量"）。"""
    for name in uploaded or {}:
        if str(name).startswith("inc-"):
            return False
    return True


def last_inc(packages, uploaded, runs=None):
    """最近一次增量：{"package", "at", "state"}；没有返回 None。

    优先包里记的 uploaded_at / packed_at，最后退回打包日志里的 run 结束时间。
    （`uploaded` 参数保留给调用方判断"有没有增量传过"，本函数不用它。）
    """
    best = None
    best_at = None
    for item in packages or []:
        if not isinstance(item, dict) or item.get("kind") != "inc":
            continue
        at = item.get("uploaded_at") or item.get("packed_at")
        stamp = parse_iso(at) if at else None
        if stamp is not None and (best_at is None or stamp > best_at):
            best_at = stamp
            best = {"package": item.get("name"), "at": iso(stamp),
                    "state": item.get("state")}
    if best is not None:
        return best
    for run in reversed(runs or []):
        # 四期起增量包的 run 记 kind=inc；kind_of_pack 也都写着 inc
        if run.get("kind") not in ("pack", "inc") or run.get("kind_of_pack") != "inc":
            continue
        if run.get("result") != "completed":
            continue
        ended = run.get("ended_at") or run.get("started_at")
        if ended:
            return {"package": "、".join(run.get("packages") or []) or None,
                    "at": ended, "state": "uploaded"}
    return None


def days_since_last(inc_info, now, fallback_at=None):
    """距今多少天没做增量（优先用最近一次增量，没有就用 full 的落地时刻）。"""
    stamp = None
    if isinstance(inc_info, dict):
        stamp = parse_iso(inc_info.get("at"))
    if stamp is None:
        stamp = parse_iso(fallback_at) if fallback_at else None
    if stamp is None:
        return None
    try:
        return max(0, int((now - stamp).total_seconds() // 86400))
    except (TypeError, ValueError):
        return None
