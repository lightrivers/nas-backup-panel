"""NAS 日志解析：uploader / packer / pick_pack。

- rclone 在容器里按 UTC 记时间（已用 SOFT deadline 与 run_job.sh 的 max-duration
  对照确认：`=== 2026-11-22 01:00:01 ===` 那段第一行是 `2026/11/21 17:00:08`，
  正好差 8 小时），所以 rclone 行转换 +08:00 后再用。
- 解析按"段"进行：`=== YYYY-MM-DD HH:MM:SS upload ===` 开头到下一段开头。
- 增量：只从最后一个段头往后读（调用方保存 parse_from）。
- 幂等：同一段重复解析得到同样的 run（id 由开始时间决定，调用方按 id 合并）。
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timedelta, timezone

from bc_util import TZ, iso, parse_iso, redact_lines

HEADER_RE = re.compile(r"^=== (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) (upload|pack|spotcheck) ===$")

RCLONE_TIME_FORMAT = "%Y/%m/%d %H:%M:%S"
PROGRESS_RE = re.compile(
    r"^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2})\s+INFO\s+:\s+"
    r"([0-9.]+)\s+(B|KiB|MiB|GiB|TiB)\s*/\s*([0-9.]+)\s+(B|KiB|MiB|GiB|TiB),\s*"
    r"([0-9]{1,3})%,\s*([0-9.]+)\s+(B|KiB|MiB|GiB|TiB)/s,"
    r"\s*ETA\s+([^,()]*?)\s*(?:\(xfr#(\d+)/(\d+)\))?\s*$"
)
UNIT = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4}

# 没有时间戳时，"下一段开头"最多能当多久的结束时间估计（超过就不是同一次运行了）
MAX_ESTIMATE_SECONDS = 12 * 3600

# 日志解析状态格式版本：升级后强制把现有日志全量重解析一遍（补 ended_at_estimated 等字段）
PARSE_STATE_VERSION = 2

UPLOAD_PACKAGE_RE = re.compile(r"^uploading (\S+) to \S+")
WOULD_PACKAGE_RE = re.compile(r"^would upload (\S+):")
UNLINK_RE = re.compile(r"^local package unlinked: (\S+)")
EXIT_RE = re.compile(r"^(uploader|packer) failed with exit code (-?\d+)")
ALERT_RE = re.compile(r"^ALERT ([A-Za-z0-9_]+):\s*(.*)$")
PACKING_RE = re.compile(r"^packing (\S+): (\d+) files, (\d+) bytes(?: \(([^)]+)\))?")
ERROR_PATH_RE = re.compile(r"^error: source path does not exist:\s*(.*)$")
MAX_DURATION_TEXT = "达到本次 --max-duration，未传完"

PICK_RE = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\] (开始打包|DRY_RUN: 将打包) (\S+)\s*$")
PICK_SKIP_RE = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\] outbox 未上传包 >= (\d+)，跳过本次打包")


def parse_rclone_time(text):
    """rclone 时间戳是 UTC，转成 +08:00。"""
    try:
        naive = datetime.strptime(text, RCLONE_TIME_FORMAT)
    except ValueError:
        return None
    return naive.replace(tzinfo=timezone.utc).astimezone(TZ)


def parse_unit(number, unit):
    try:
        return int(round(float(number) * UNIT[unit]))
    except (KeyError, TypeError, ValueError):
        return 0


class Progress:
    __slots__ = ("ts", "done", "total", "percent", "bps", "files_done", "files_total", "package")

    def __init__(self, ts, done, total, percent, bps, files_done, files_total, package):
        self.ts = ts
        self.done = done
        self.total = total
        self.percent = percent
        self.bps = bps
        self.files_done = files_done
        self.files_total = files_total
        self.package = package

    def as_speed_point(self):
        return (self.ts.astimezone(TZ).strftime("%H:%M"), self.bps)


class Segment:
    """一段日志（一次容器运行）。"""

    def __init__(self, kind, started, header_offset=0):
        self.kind = kind
        self.started = started
        self.header_offset = header_offset
        self.lines = []
        self.progress = []
        self.packages = []
        self.package_bytes = {}
        self.current_package = None
        self.exit_code = None
        self.json_summary = None
        self.max_duration_package = None
        self.unlinked = []
        self.index_lines = []
        self.error_lines = []
        self.alert_lines = []
        self.dry_run = False
        self.finished = False
        self.stale = False
        self.last_ts = None
        self.last_nonempty = ""
        self.pack_files = None
        self.pack_bytes = None
        self.pack_kind = None

    # --- 解析 ---------------------------------------------------------
    def feed(self, line):
        self.lines.append(line)
        if not line:
            return
        self.last_nonempty = line
        header = HEADER_RE.match(line)
        if header:  # 不应该发生：段内不会再出现段头
            return
        progress = PROGRESS_RE.match(line)
        if progress:
            point = Progress(
                ts=parse_rclone_time(progress.group(1)),
                done=parse_unit(progress.group(2), progress.group(3)),
                total=parse_unit(progress.group(4), progress.group(5)),
                percent=int(progress.group(6)),
                bps=parse_unit(progress.group(7), progress.group(8)),
                files_done=int(progress.group(10)) if progress.group(10) else None,
                files_total=int(progress.group(11)) if progress.group(11) else None,
                package=self.current_package,
            )
            if point.ts is not None:
                self.progress.append(point)
                self.last_ts = point.ts
                if self.current_package:
                    self.package_bytes[self.current_package] = point.done
            return
        # 带 rclone 时间戳但不是进度行（Copied / Starting 等）：也取时间
        if line[:4].isdigit() and "/" in line[:8]:
            maybe = parse_rclone_time(line[:19])
            if maybe is not None and (self.last_ts is None or maybe > self.last_ts):
                self.last_ts = maybe
        package = UPLOAD_PACKAGE_RE.match(line)
        if package:
            self._add_package(package.group(1))
            return
        would = WOULD_PACKAGE_RE.match(line)
        if would:
            self._add_package(would.group(1))
            self.dry_run = True
            return
        unlink = UNLINK_RE.match(line)
        if unlink:
            self.unlinked.append(unlink.group(1))
            return
        packing = PACKING_RE.match(line)
        if packing:
            self._add_package(packing.group(1))
            self.pack_files = int(packing.group(2))
            self.pack_bytes = int(packing.group(3))
            return
        if line.startswith("{"):
            summary = _try_json(line)
            if summary is not None and "package" in summary:
                self.json_summary = summary
                self._add_package(str(summary.get("package")))
                if summary.get("kind"):
                    self.pack_kind = str(summary.get("kind"))
                self.finished = True
                return
        exit_match = EXIT_RE.match(line)
        if exit_match:
            self.exit_code = int(exit_match.group(2))
            self.finished = True
            return
        error_path = ERROR_PATH_RE.match(line)
        if error_path:
            self.error_lines.append(line)
            return
        alert = ALERT_RE.match(line)
        if alert:
            self.alert_lines.append((alert.group(1), alert.group(2)))
            return
        if "DRY RUN" in line:
            self.dry_run = True
            return
        if MAX_DURATION_TEXT in line:
            self.max_duration_package = line.split(" ")[0]
            return
        if "_INDEX unchanged" in line or "_INDEX uploaded and verified" in line:
            self.index_lines.append(line)
            self.finished = True
            return
        if "index step skipped" in line or "index_rebuilt" in line or "index rebuilt" in line:
            self.finished = True
            return
        if "verifying " in line and line.endswith("with 7z and par2"):
            return
        if line.startswith("error:") or " failed with exit code " in line:
            self.error_lines.append(line)

    def _add_package(self, name):
        if name == "_INDEX":  # 索引上传不算包
            return
        if name not in self.packages:
            self.packages.append(name)
        self.current_package = name
        self.package_bytes.setdefault(name, 0)

    # --- 结论 ---------------------------------------------------------
    def ended_at(self, fallback=None):
        if self.last_ts is not None:
            return self.last_ts
        if fallback is not None:
            return fallback
        return self.started

    def duration_seconds(self, fallback=None):
        end = self.ended_at(fallback)
        try:
            delta = (end - self.started).total_seconds()
        except TypeError:
            return 0
        return int(delta) if delta > 0 else 0

    def total_bytes(self):
        return int(sum(self.package_bytes.values()))

    def peak_bytes_per_s(self):
        return int(max([p.bps for p in self.progress], default=0))

    def _last_meaningful(self):
        for line in reversed(self.lines):
            if not line or line.startswith("==="):
                continue
            if EXIT_RE.match(line):
                continue
            return line
        return ""

    def classify_upload(self):
        """返回 (result, detail)。"""
        if self.stale and self.exit_code is None and not self.index_lines:
            return "interrupted", "日志没有结束标记就断了（可能 NAS 重启或容器被杀）"
        if self.exit_code == 137:
            return "interrupted", "被中断（退出码 137，多为 NAS 重启或容器被杀）"
        if self.max_duration_package:
            return "time_limit", "%s 达到本次 --max-duration，未传完，留待下次继续" % self.max_duration_package
        if self.exit_code not in (None, 0):
            detail = self.error_lines[-1] if self.error_lines else (
                self._last_meaningful() or "退出码 %d" % self.exit_code)
            return "failed", detail
        if not self.packages:
            if self.alert_lines:
                return "nothing", "没有待传包"
            return "nothing", "没有待传包"
        if len(self.unlinked) >= len(self.packages):
            return "completed", "传完 %s，远端大小已核对" % "、".join(self.packages)
        if self.index_lines:
            return "completed", "上传结束：%s" % "、".join(self.packages)
        return "completed", "上传结束：%s" % "、".join(self.packages)

    def classify_pack(self):
        if self.stale and self.exit_code is None and self.json_summary is None:
            return "interrupted", "日志没有结束标记就断了（可能被打断）"
        if self.exit_code == 137:
            return "interrupted", "被打断（退出码 137）"
        if self.json_summary is not None:
            return "completed", "打包完成 %s" % (self.json_summary.get("package") or "、".join(self.packages))
        if self.exit_code not in (None, 0):
            detail = self.error_lines[-1] if self.error_lines else (
                self._last_meaningful() or "退出码 %d" % self.exit_code)
            return "failed", detail
        if self.error_lines:
            return "failed", self.error_lines[-1]
        return "failed", "没有结束标记（可能被中断）"

    def as_run(self, fallback_end=None, source="dsm_task"):
        """转成 runs.jsonl 的一行；DRY RUN 段返回 None（不算一次上传任务）。

        ended_at_estimated：结束时间不是来自段内时间戳（打包的 elapsed 也算准）时为 True，
        前端标"约"。没有 rclone 进度行/打包 JSON 的段只能估。
        """
        if self.dry_run:
            return None
        ended = self.ended_at(fallback_end)
        duration = self.duration_seconds(fallback_end)
        estimated = self.last_ts is None
        if self.kind == "pack":
            result, detail = self.classify_pack()
            detail = _safe_detail(detail)
            run_bytes = 0
            files = self.pack_files
            volumes = None
            if self.json_summary:
                run_bytes = int(self.json_summary.get("bytes") or 0)
                files = self.json_summary.get("files", files)
                volumes = self.json_summary.get("volumes")
                # 打包日志的结束行有 elapsed，比“下一段开头”准得多
                try:
                    elapsed = float(self.json_summary.get("elapsed") or 0)
                except (TypeError, ValueError):
                    elapsed = 0.0
                if elapsed > 0:
                    ended = self.started + timedelta(seconds=elapsed)
                    duration = int(elapsed)
                    estimated = False  # 打包自己的 elapsed，不是"估"的
            avg = int(run_bytes / duration) if duration and run_bytes else 0
            return {
                "id": None,
                # 四期：增量包的这次运行记为 kind=inc；kind_of_pack 仍然保留，
                # 老前端/老逻辑按 kind_of_pack 也能认出来。
                "kind": "inc" if self.pack_kind == "inc" else "pack",
                "started_at": iso(self.started),
                "ended_at": iso(ended),
                "ended_at_estimated": estimated,
                "packages": list(self.packages),
                "bytes": run_bytes,
                "avg_bytes_per_s": avg,
                "peak_bytes_per_s": 0,
                "exit_code": 0 if self.exit_code is None else self.exit_code,
                "result": result,
                "detail": detail,
                "source": source,
                "files": files,
                "volumes": volumes,
                "kind_of_pack": self.pack_kind or "full",
            }
        result, detail = self.classify_upload()
        detail = _safe_detail(detail)
        run_bytes = self.total_bytes()
        avg = int(run_bytes / duration) if duration and run_bytes else 0
        return {
            "id": None,
            "kind": "upload",
            "started_at": iso(self.started),
            "ended_at": iso(ended),
            "ended_at_estimated": estimated,
            "packages": list(self.packages),
            "bytes": run_bytes,
            "avg_bytes_per_s": avg,
            "peak_bytes_per_s": self.peak_bytes_per_s(),
            "exit_code": 0 if self.exit_code is None else self.exit_code,
            "result": result,
            "detail": detail,
            "source": source,
        }


def _try_json(line):
    try:
        value = json.loads(line)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _safe_detail(text):
    """runs.detail 会给网页和通知看：删敏感整行、截掉 URL 查询串。"""
    text = str(text or "").strip()
    if not text:
        return ""
    cleaned = redact_lines([text])
    if not cleaned:
        return "（内容含敏感字段，已隐藏）"
    return cleaned[0][:400]


class FileAnalysis:
    def __init__(self, path, segments, parse_from, stat_info, missing=False):
        self.path = path
        self.segments = segments
        self.parse_from = parse_from
        self.stat_info = stat_info
        self.missing = missing

    def finished_runs(self):
        """只返回已结束（有结束标记）或已判定为陈旧的段。"""
        out = []
        mtime_dt = None
        if self.stat_info is not None:
            try:
                mtime_dt = datetime.fromtimestamp(self.stat_info[3], TZ)
            except (OSError, ValueError):
                mtime_dt = None
        for index, segment in enumerate(self.segments):
            if not (segment.finished or segment.stale):
                continue
            fallback = None
            if index + 1 < len(self.segments):
                # 契约：没有时间戳时用下一段开头估。但下一段隔了十几小时/几天时，
                # 那显然不是这次运行的结束（只是下一次的开始），宁可按"没有结束时间"记。
                next_start = self.segments[index + 1].started
                if (next_start - segment.started).total_seconds() <= MAX_ESTIMATE_SECONDS:
                    fallback = next_start
            elif segment.stale and mtime_dt is not None:
                if (mtime_dt - segment.started).total_seconds() <= MAX_ESTIMATE_SECONDS:
                    fallback = mtime_dt
            run = segment.as_run(fallback)
            if run is not None:
                out.append(run)
        return out

    def open_segments(self):
        return [seg for seg in self.segments if not seg.finished and not seg.stale]


def analyze_file(path, parse_from=0, stale_after_seconds=7200, now_dt=None,
                 force_full=False):
    """解析一个日志文件（增量）。

    parse_from 指向最后一个段头的字节偏移；每次只重读这个段（可能还在增长）。
    返回 FileAnalysis；调用方把 analysis.parse_from 存进自己的状态文件。
    """
    if not os.path.exists(path):
        return FileAnalysis(path, [], 0, None, missing=True)
    try:
        stat = os.stat(path)
    except OSError:
        return FileAnalysis(path, [], 0, None, missing=True)
    start = 0 if force_full else max(0, int(parse_from or 0))
    if start > stat.st_size:
        start = 0
    try:
        with open(path, "rb") as fh:
            fh.seek(start)
            data = fh.read()
    except OSError:
        return FileAnalysis(path, [], 0, (getattr(stat, "st_dev", 0), getattr(stat, "st_ino", 0), stat.st_size, stat.st_mtime), missing=False)
    segments, new_parse_from = _split_segments(data, start)
    mtime_dt = datetime.fromtimestamp(stat.st_mtime, TZ)
    now_dt = now_dt or mtime_dt
    if segments:
        last = segments[-1]
        if not last.finished:
            last_time = last.ended_at(mtime_dt)
            if (now_dt - last_time).total_seconds() >= stale_after_seconds:
                last.stale = True
                last.finished = True
    return FileAnalysis(
        path,
        segments,
        new_parse_from,
        (getattr(stat, "st_dev", 0), getattr(stat, "st_ino", 0), stat.st_size, stat.st_mtime),
    )


def _split_segments(data, start_offset):
    """把一段字节切成段；返回 (segments, 最后一个段头的绝对偏移)。

    用字节切行，偏移量就是文件的真实偏移（中文是 3 字节）。
    """
    segments = []
    current = None
    last_header_offset = start_offset
    offset = start_offset
    for raw_line in data.split(b"\n"):
        line_len = len(raw_line) + 1  # 补上被 split 去掉的 \n
        line = raw_line.decode("utf-8", errors="replace").rstrip("\r")
        header = HEADER_RE.match(line)
        if header:
            last_header_offset = offset
            started = parse_iso(header.group(1).replace(" ", "T") + "+08:00")
            current = Segment(header.group(2), started or datetime.fromtimestamp(0, TZ), offset)
            segments.append(current)
        elif current is not None:
            current.feed(line)
        offset += line_len
    if not segments:
        # 没有任何段头：这段数据没意义，下次仍从原偏移再试
        return [], start_offset
    return segments, last_header_offset


def run_key_kind(kind):
    """认同一段时用的 kind：pack 和 inc 都是打包容器跑的同一段。

    四期：打包进行中先解析出的 run 还没有 JSON 结束行、kind 是 pack；段结束、
    解析出 `"kind": "inc"` 后变成 inc。两者必须认成同一条，不能重复。
    """
    return "pack" if kind in ("pack", "inc") else kind


def merge_runs(existing, new_runs):
    """existing: 已有的 run 列表（runs.jsonl），new_runs: 本次新解析出的。

    按 (kind, started_at) 认同一段；同一段更新时保留原 id 和 source。
    新段分配 id `<kind>-<YYYYMMDD>-<HHMM>`，同分钟冲突用 -2、-3 后缀。
    """
    by_started = {}
    for run in existing:
        by_started[(run_key_kind(run.get("kind")), run.get("started_at"))] = run
    merged = list(existing)
    for run in new_runs:
        key = (run_key_kind(run.get("kind")), run.get("started_at"))
        previous = by_started.get(key)
        if previous is not None:
            new_id = previous.get("id")
            source = previous.get("source") or run.get("source")
            run["id"] = new_id
            run["source"] = source
            # 就地替换
            for index, item in enumerate(merged):
                if item is previous:
                    merged[index] = run
                    break
            by_started[key] = run
            continue
        st = parse_iso(run.get("started_at"))
        base = "%s-%s" % (run.get("kind"), st.strftime("%Y%m%d-%H%M") if st else "000000-0000")
        taken = {item.get("id") for item in merged}
        candidate = base
        suffix = 2
        while candidate in taken:
            candidate = "%s-%d" % (base, suffix)
            suffix += 1
        run["id"] = candidate
        merged.append(run)
        by_started[key] = run
    merged.sort(key=lambda item: (item.get("started_at") or "", item.get("id") or ""))
    return merged


def pick_pack_events(path):
    """解析 pack-YYYYMM.log 的挑包记录：开始打包 / DRY_RUN / 跳过。"""
    events = []
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.rstrip("\r\n")
                match = PICK_RE.match(line)
                if match:
                    ts = parse_iso(match.group(1).replace(" ", "T") + "+08:00")
                    events.append({"at": ts, "package": match.group(3), "action": "start"})
                    continue
                skip = PICK_SKIP_RE.match(line)
                if skip:
                    ts = parse_iso(skip.group(1).replace(" ", "T") + "+08:00")
                    events.append({"at": ts, "package": None, "action": "skip"})
    except OSError:
        return []
    return [event for event in events if event["at"] is not None]


def attach_pack_packages(runs, events, window_seconds=600):
    """packer 日志里失败段没有包名时，用 pack-*.log 的“开始打包 X”补上。"""
    if not events:
        return runs
    changed = False
    for run in runs:
        if run.get("kind") not in ("pack", "inc") or run.get("packages"):
            continue
        started = parse_iso(run.get("started_at"))
        if started is None:
            continue
        best = None
        for event in events:
            if event["action"] != "start" or not event.get("package"):
                continue
            delta = abs((event["at"] - started).total_seconds())
            if delta <= window_seconds and (best is None or delta < best[0]):
                best = (delta, event["package"])
        if best is not None:
            run["packages"] = [best[1]]
            changed = True
    return runs if not changed else runs


def runs_index(runs):
    return {run.get("id"): run for run in runs if run.get("id")}
