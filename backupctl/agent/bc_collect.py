"""只读采集：日志/runs/speed、docker、包状态、存储、健康、日志尾巴、schedule/batches 副本。

每个采集函数都返回数据并（按契约频率）写状态文件；异常由调用方（Agent）捕获并降级，
这里不吞掉真正的错误。
"""
from __future__ import annotations

import glob
import json
import os
import re
from datetime import datetime, timedelta

import bc_logs
import bc_schedule
import bc_tree
import bc_versions
from bc_util import (TZ, atomic_copy, atomic_write_text, dir_size, file_stamp, iso,
                     json_text, now as util_now, parse_iso, read_json, redact_lines,
                     tail_lines, write_json_if_changed, write_status_json)

# docker ps 失败后的短超时重试（秒）：负载高时 ps 偶尔超过 30 秒，重试一次往往能过
DOCKER_RETRY_TIMEOUT = 15

MEM_RE = re.compile(r"([0-9.]+)\s*([KMGTP]?i?B)\b")
MEM_UNIT = {
    "B": 1, "KB": 1000, "MB": 1000 ** 2, "GB": 1000 ** 3, "TB": 1000 ** 4,
    "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4,
}


def _mem_bytes(text):
    match = MEM_RE.search(text or "")
    if not match:
        return 0
    unit = match.group(2)
    factor = MEM_UNIT.get(unit) or MEM_UNIT.get(unit.upper()) or 1
    try:
        return int(float(match.group(1)) * factor)
    except ValueError:
        return 0


def _safe_int(text):
    try:
        return int(str(text).strip())
    except (TypeError, ValueError):
        return 0


class Collectors:
    def __init__(self, cfg, runner, paths, logger=None, now_fn=util_now,
                 uptime_provider=None, devices=None, annotate_runs=None):
        self.cfg = cfg
        self.runner = runner
        self.paths = paths
        self.logger = logger
        self.now_fn = now_fn
        self.uptime_provider = uptime_provider or _read_uptime
        self.devices = devices
        # 三期：写 runs.jsonl 之前给 run 补 source / 结果覆盖（Agent 注入）。
        self.annotate_runs = annotate_runs

    # --- docker -------------------------------------------------------
    def collect_docker(self, previous=None):
        """docker ps + stats。失败时**保留上一次的视图**（11-26 夜里 docker 采集超时
        会让 running/容器告警闪断，进而反复通知），只把 error/stale 标出来。

        - docker ps 超时/失败：短超时重试一次；仍失败则沿用 previous 的 containers/
          services（没有 previous 才返回空），`stale: true`。
        - docker stats 失败：内存值沿用 previous 里同名的值，不写成 0（否则
          openlist_mem_high 会在 0 和真实值之间来回跳）。
        """
        previous = previous if isinstance(previous, dict) else {}
        docker = self.cfg.docker_bin()
        ps = self.runner.run(
            [docker, "ps", "--format",
             "{{.Names}}|{{.Status}}|{{.Labels}}"], timeout=30)
        if not ps.ok:
            # 负载高时 docker ps 偶尔超过 30 秒：短超时再问一次，别把卡片打黄一整轮
            ps = self.runner.run(
                [docker, "ps", "--format",
                 "{{.Names}}|{{.Status}}|{{.Labels}}"], timeout=DOCKER_RETRY_TIMEOUT)
        containers = []
        services = {}
        error = None
        if not ps.ok:
            error = (ps.err or "docker ps 失败").strip()[:300]
            return {
                "containers": list(previous.get("containers") or []),
                "services": dict(previous.get("services") or {}),
                "error": error,
                "stale": True,
                "stats_error": previous.get("stats_error"),
            }
        for line in ps.out.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = line.split("|", 2)
            if len(parts) < 2:
                continue
            name, status = parts[0], parts[1]
            labels = _parse_labels(parts[2] if len(parts) > 2 else "")
            project = labels.get("com.docker.compose.project")
            service = labels.get("com.docker.compose.service")
            containers.append({
                "name": name,
                "running": status.lower().startswith("up"),
                "project": project,
                "service": service,
                "mem_bytes": 0,
            })
            if project and service:
                # 只把 nasbackup 项目的 uploader/packer/spotcheck 当成备份任务
                if project == "nasbackup":
                    services[service] = status.lower().startswith("up")
        stats_error = None
        stats = self.runner.run(
            [docker, "stats", "--no-stream", "--format",
             "{{.Name}}|{{.MemUsage}}"], timeout=60)
        if stats.ok:
            mem = {}
            for line in stats.out.splitlines():
                if "|" not in line:
                    continue
                name, usage = line.split("|", 1)
                mem[name.strip()] = _mem_bytes(usage)
            for container in containers:
                container["mem_bytes"] = mem.get(container["name"], 0)
        else:
            # stats 失败不算整轮失败：内存沿用上一次同名的值，写 stats_error 说明
            stats_error = (stats.err or "docker stats 失败").strip()[:300]
            old_mem = {item.get("name"): item.get("mem_bytes") or 0
                       for item in previous.get("containers") or []
                       if isinstance(item, dict)}
            for container in containers:
                container["mem_bytes"] = old_mem.get(container["name"], 0)
        return {"containers": containers, "services": services,
                "error": error, "stale": False, "stats_error": stats_error}

    # --- 日志 / runs / speed ------------------------------------------
    def collect_runs(self):
        """增量解析日志，合并进 status/runs.jsonl；返回 runs 和当前打开的段。"""
        log_dir = os.path.join(self.cfg.nasbackup_dir, "logs")
        state_path = os.path.join(self.paths.state_dir, "log_parse.json")
        state = read_json(state_path, {}) or {}
        force_all = state.get("version") != bc_logs.PARSE_STATE_VERSION
        files_state = {} if force_all else (
            state.get("files") if isinstance(state.get("files"), dict) else {})
        now_dt = self.now_fn()
        stale_after = max(3600, int(self.cfg.threshold("stuck_minutes")) * 60 * 4)

        finished = []
        analyses = []
        new_state = {}
        for pattern in ("uploader-*.log", "packer-*.log"):
            for path in sorted(glob.glob(os.path.join(log_dir, pattern))):
                name = os.path.basename(path)
                stamp = file_stamp(path)
                previous = files_state.get(name) or {}
                parse_from = int(previous.get("parse_from") or 0)
                force_full = force_all
                if stamp is not None:
                    identity = [stamp[0], stamp[1]]
                    if previous.get("identity") and previous.get("identity") != identity:
                        force_full = True
                        parse_from = 0
                    if stamp[2] < parse_from:
                        force_full = True
                        parse_from = 0
                if force_full:
                    parse_from = 0
                analysis = bc_logs.analyze_file(
                    path, parse_from, stale_after_seconds=stale_after,
                    now_dt=now_dt, force_full=force_full)
                analyses.append(analysis)
                finished.extend(analysis.finished_runs())
                new_state[name] = {
                    "identity": [analysis.stat_info[0], analysis.stat_info[1]] if analysis.stat_info else None,
                    "size": analysis.stat_info[2] if analysis.stat_info else 0,
                    "parse_from": analysis.parse_from,
                }

        existing = _read_runs_jsonl(os.path.join(self.paths.status_dir, "runs.jsonl"))
        runs = bc_logs.merge_runs(existing, finished)
        for run in runs:  # 老日志已轮转掉的历史行也补上字段（按"估"处理）
            run.setdefault("ended_at_estimated", True)

        # packer 日志里失败段常没有包名：用 pick_pack 的“开始打包 X”补
        events = []
        for path in sorted(glob.glob(os.path.join(log_dir, "pack-*.log"))):
            events.extend(bc_logs.pick_pack_events(path))
        if events:
            runs = bc_logs.attach_pack_packages(runs, events)
            runs.sort(key=lambda item: (item.get("started_at") or "", item.get("id") or ""))

        # 三期：调度器启动的任务补 source=agent/user；卡住/手动停止的 run 改结果。
        if self.annotate_runs is not None:
            try:
                self.annotate_runs(runs)
            except Exception:  # noqa: BLE001 - 标注失败不能影响状态生成
                if self.logger is not None:
                    self.logger.exception("标注 runs 来源失败")

        self._write_runs(runs)
        write_json_if_changed(state_path, {"version": bc_logs.PARSE_STATE_VERSION,
                                           "files": new_state})

        # 速度点：把本次解析到的所有 upload 段（含还在跑的）按日期合并
        points_by_date = {}
        for analysis in analyses:
            for segment in analysis.segments:
                if segment.kind != "upload" or segment.dry_run:
                    continue
                date = segment.started.astimezone(TZ).strftime("%Y-%m-%d")
                bucket = points_by_date.setdefault(date, {})
                for point in segment.progress:
                    bucket[point.ts.astimezone(TZ).strftime("%H:%M")] = int(point.bps)
        for date, points in points_by_date.items():
            if points:
                self._merge_speed(date, points)

        open_upload = None
        open_pack = None
        for analysis in analyses:
            for segment in analysis.open_segments():
                if segment.kind == "upload":
                    open_upload = segment
                elif segment.kind == "pack":
                    open_pack = segment
        return {"runs": runs, "open_upload": open_upload, "open_pack": open_pack}

    def _write_runs(self, runs):
        path = os.path.join(self.paths.status_dir, "runs.jsonl")
        lines = []
        for run in runs:
            clean = {key: value for key, value in run.items() if not key.startswith("_")}
            lines.append(json.dumps(clean, ensure_ascii=False, separators=(",", ":")))
        text = "\n".join(lines) + ("\n" if lines else "")
        try:
            with open(path, "r", encoding="utf-8") as fh:
                if fh.read() == text:
                    return False
        except OSError:
            pass
        atomic_write_text(path, text, mode=0o644)
        return True

    def _merge_speed(self, date, points):
        path = os.path.join(self.paths.speed_dir, date + ".json")
        existing = read_json(path, None)
        merged = {}
        if isinstance(existing, dict) and isinstance(existing.get("points"), list):
            for item in existing["points"]:
                try:
                    merged[str(item[0])] = int(item[1])
                except (IndexError, TypeError, ValueError):
                    continue
        merged.update(points)
        payload = {
            "schema": 1,
            "generated_at": iso(self.now_fn()),
            "date": date,
            "points": [[key, merged[key]] for key in sorted(merged)],
        }
        write_status_json(path, payload)

    # --- 包状态 -------------------------------------------------------
    def collect_packages(self, runs, docker, open_upload=None, open_pack=None,
                         tree_stats=None):
        batches_path = os.path.join(self.cfg.packer_dir, "batches.json")
        batches = read_json(batches_path, None)
        batches_meta = _batches_meta(batches)
        uploaded = _read_uploaded(os.path.join(self.cfg.staging_state_dir, "uploaded.jsonl"))
        outbox = self._read_outbox()
        manifests = self._read_manifests()
        skipped = _read_name_list(os.path.join(self.paths.state_dir, "skipped.json"),
                                  "packages")
        errors = _package_errors(runs)
        upload_first = _upload_times(runs)
        pack_times = _pack_times(runs)

        current_upload = None
        if open_upload is not None and open_upload.current_package:
            current_upload = open_upload.current_package
        current_pack = None
        if open_pack is not None and open_pack.packages:
            current_pack = open_pack.packages[-1]

        services = docker.get("services") or {}
        names = []
        for name in batches_meta["order"]:
            if name not in names:
                names.append(name)
        for name in list(uploaded.keys()) + list(outbox.keys()) + list(manifests.keys()):
            if name not in names and (name.startswith("inc-") or name.startswith("full-")):
                names.append(name)

        packages = []
        for index, name in enumerate(names):
            entries = batches_meta["entries"].get(name, [])
            if name.startswith("inc-") and name not in batches_meta["entries"]:
                entries = []
            kind = "inc" if name.startswith("inc-") else "full"
            up = uploaded.get(name)
            out = outbox.get(name)
            manifest = manifests.get(name)
            missing = [entry for entry in entries
                       if not os.path.exists(_volume_path(self.cfg.volume_dir, entry))]
            bytes_ = 0
            files = None
            volumes = None
            packed_at = None
            if up is not None:
                bytes_ = int(up.get("bytes") or 0)
                files = up.get("files")
                if manifest:
                    volumes = manifest.get("volumes")
                    packed_at = manifests.get(name, {}).get("_created_at")
            elif out is not None:
                bytes_ = out.get("bytes", 0)
                files = out.get("files")
                if manifest:
                    volumes = manifest.get("volumes")
            elif manifest is not None:
                bytes_ = manifest.get("total_bytes") or 0
                volumes = manifest.get("volumes")
                files = manifest.get("_files_count")
                packed_at = manifest.get("_created_at")
            else:
                stats = tree_stats or {}
                total = 0
                known = True
                for entry in entries:
                    size = bc_tree.entry_size(stats, entry)
                    if size is None:
                        # 没有这个条目的精确统计（文件没扫到等）：宁可显示 null，
                        # 也不要用祖先目录的大小把整棵共享算进来。
                        known = False
                        break
                    total += int(size[0])
                bytes_ = total if known else None
            if packed_at is None and manifest is not None:
                packed_at = manifest.get("_created_at")
            if packed_at is None:
                packed_at = pack_times.get(name)

            if up is not None:
                state = "uploaded"
            elif services.get("uploader") and current_upload == name:
                state = "uploading"
            elif services.get("packer") and current_pack == name:
                state = "packing"
            elif name in skipped:
                state = "skipped"
            elif out is not None:
                state = "in_outbox"
            elif missing:
                state = "path_missing"
            elif errors.get(name):
                state = "failed"
            else:
                state = "to_pack"

            verify = {
                "size": "ok" if (up and up.get("verified_at")) else None,
                "size_at": _iso_or_none(up.get("verified_at")) if up else None,
                "remote_list": None,
                "remote_list_at": None,
                "spot": None,
                "spot_at": None,
            }
            record = {
                "name": name,
                "kind": kind,
                "order": index + 1,
                "state": state,
                "entries": entries,
                "missing_entries": missing,
                "bytes": int(bytes_) if bytes_ is not None else None,
                "files": files,
                "volumes": volumes,
                "packed_at": _iso_or_none(packed_at),
                "upload_first_at": upload_first.get(name),
                "uploaded_at": _iso_or_none(up.get("verified_at")) if up else None,
                "verify": verify,
                "last_error": errors.get(name) if state in ("failed", "to_pack", "path_missing") else None,
            }
            packages.append(record)

        payload = {
            "schema": 1,
            "generated_at": iso(self.now_fn()),
            "packages": packages,
        }
        write_status_json(os.path.join(self.paths.status_dir, "packages.json"), payload)
        return {"packages": packages, "batches": batches, "batches_meta": batches_meta,
                "uploaded": uploaded, "outbox": outbox, "skipped": skipped}

    def _read_outbox(self):
        result = {}
        outbox_dir = self.cfg.outbox_dir
        try:
            names = sorted(os.listdir(outbox_dir))
        except OSError:
            return result
        for name in names:
            if name == "_INDEX":
                continue
            path = os.path.join(outbox_dir, name)
            if not os.path.isdir(path):
                continue
            bytes_, files = dir_size(path, skip_names=())
            result[name] = {"bytes": bytes_, "files": files}
        return result

    def _read_manifests(self):
        result = {}
        manifest_dir = os.path.join(self.cfg.staging_state_dir, "manifests")
        for path in sorted(glob.glob(os.path.join(manifest_dir, "*.json"))):
            data = read_json(path, None)
            if not isinstance(data, dict):
                continue
            name = data.get("package") or os.path.splitext(os.path.basename(path))[0]
            entry = dict(data)
            entry["_created_at"] = data.get("created")
            entry["_files_count"] = len(data.get("files") or []) or None
            result[name] = entry
        return result

    # --- 存储 ---------------------------------------------------------
    def collect_storage(self, packages_info):
        volume = self.cfg.volume_dir
        df = self.runner.run(["df", "-B1", volume], timeout=30)
        total = used = avail = 0
        df_error = None
        if df.ok:
            lines = [line for line in df.out.splitlines() if line.strip()]
            if len(lines) >= 2:
                fields = lines[-1].split()
                if len(fields) >= 4:
                    total, used, avail = _safe_int(fields[1]), _safe_int(fields[2]), _safe_int(fields[3])
            else:
                df_error = "df 输出不完整"
        else:
            df_error = (df.err or "df 失败").strip()[:300]

        outbox = packages_info.get("outbox") or {}
        outbox_total = sum(item["bytes"] for item in outbox.values())
        index_bytes = _path_size(os.path.join(self.cfg.outbox_dir, "_INDEX"))
        state_bytes = _path_size(self.cfg.staging_state_dir)
        tmp_bytes = _path_size(os.path.join(self.cfg.staging_dir, "tmp"))
        packages = packages_info.get("packages") or []
        next_pack = None
        auto_skip = bool(self.cfg.get("auto_skip_bad_package", True))
        for package in packages:
            state = package.get("state")
            if state in ("uploaded", "in_outbox", "packing", "uploading", "skipped"):
                continue
            if state == "path_missing" and auto_skip:
                continue  # 会被自动跳过，不算"下一包"
            est = package.get("bytes")
            if not isinstance(est, int):
                # 条目大小还估不出来（精确统计缺失）：包名给出，大小未知
                next_pack = {
                    "package": package["name"],
                    "est_bytes": None,
                    "need_bytes": None,
                    "enough": None,
                }
                break
            need = int(est * 1.15)
            next_pack = {
                "package": package["name"],
                "est_bytes": est,
                "need_bytes": need,
                "enough": (avail >= need) if avail else None,
            }
            break
        payload = {
            "schema": 1,
            "generated_at": iso(self.now_fn()),
            "volume": {"path": volume, "total": total, "used": used, "avail": avail},
            "staging": {
                "outbox_total": outbox_total,
                "outbox_packages": [{"name": name, "bytes": item["bytes"], "files": item["files"]}
                                    for name, item in sorted(outbox.items())],
                "index_bytes": index_bytes,
                "state_bytes": state_bytes,
                "tmp_bytes": tmp_bytes,
                # OpenList 的临时目录就是 backup_staging/tmp（compose 里挂的同一目录）
                "openlist_temp_bytes": tmp_bytes,
            },
            "next_pack": next_pack,
            "remote": {
                "listed_at": None,
                "root": "NAS备份",
                "packages": [],
                "total_bytes": None,
                "quota": None,
                "compare": {"ok": None, "missing": [], "extra": [], "size_mismatch": []},
            },
        }
        if df_error:
            payload["volume"]["error"] = df_error
        write_status_json(os.path.join(self.paths.status_dir, "storage.json"), payload)
        return payload

    # --- 健康 ---------------------------------------------------------
    def collect_health(self, runs, docker, force_smart=False, smart_due=False):
        state_path = os.path.join(self.paths.state_dir, "smart_latest.json")
        saved = read_json(state_path, {}) or {}
        now_dt = self.now_fn()
        smart = saved.get("smart")
        smart_error = None
        if smart_due or force_smart or not isinstance(smart, list) or not smart:
            smart, smart_error = self._collect_smart(now_dt)
            write_json_if_changed(state_path, {"at": iso(now_dt), "smart": smart})
        tailscale = self._collect_tailscale()
        uptime_seconds, boot_at = self.uptime_provider()
        cookie = read_json(os.path.join(self.paths.state_dir, "cookie_check.json"), None)
        notify_state = read_json(os.path.join(self.paths.state_dir, "notify_state.json"), {}) or {}
        last_boot_interrupted = None
        if boot_at:
            boot_dt = parse_iso(boot_at)
            for run in reversed(runs):
                if run.get("result") == "interrupted" and run.get("kind") == "upload":
                    ended = parse_iso(run.get("ended_at"))
                    if ended and boot_dt and ended <= boot_dt:
                        # 只认开机前 6 小时内结束的那次（否则是更早的中断）
                        if (boot_dt - ended).total_seconds() <= 6 * 3600:
                            last_boot_interrupted = {"id": run.get("id"),
                                                     "ended_at": run.get("ended_at")}
                        break
        payload = {
            "schema": 1,
            "generated_at": iso(now_dt),
            "uptime_seconds": uptime_seconds,
            "boot_at": boot_at,
            "last_boot_interrupted_run": last_boot_interrupted,
            "smart": smart or [],
            "tailscale": tailscale,
            "containers": [
                {"name": item["name"], "running": item["running"], "mem_bytes": item["mem_bytes"]}
                for item in docker.get("containers") or []
            ],
            "dsm_notify": {
                "last_sent_at": notify_state.get("last_sent_at"),
                "last_error": notify_state.get("last_error"),
            },
            "cookie_check": _cookie_payload(cookie),
        }
        if smart_error:
            payload["smart_error"] = smart_error
        write_status_json(os.path.join(self.paths.status_dir, "health.json"), payload)
        return payload

    def _collect_smart(self, now_dt):
        smartctl = self.cfg.path("smartctl")
        if self.devices is not None:
            devices = [str(dev) for dev in self.devices if not re.search(r"p\d+$", str(dev))]
        else:
            try:
                devices = sorted(glob.glob("/dev/sata[0-9]*"))
            except OSError:
                devices = []
            devices = [dev for dev in devices if not re.search(r"p\d+$", dev)]
        baseline_path = os.path.join(self.paths.state_dir, "smart_baseline.json")
        baseline = read_json(baseline_path, {}) or {}
        baseline_changed = False
        results = []
        error_text = None
        if not devices:
            error_text = "没有找到 /dev/sata* 设备"
        for dev in devices:
            entry = {
                "dev": dev,
                "serial": None,
                "ok": False,
                "attrs": {},
                "baseline": {},
                "increased": [],
                "checked_at": iso(now_dt),
                "error": None,
            }
            info = self.runner.run([smartctl, "-i", "-d", "sat", dev], timeout=20)
            if info.ok:
                for line in info.out.splitlines():
                    if line.lower().startswith("serial number:"):
                        entry["serial"] = line.split(":", 1)[1].strip()
            attrs = self.runner.run([smartctl, "-A", "-d", "sat", dev], timeout=20)
            # smartctl 退出码可能是位掩码（如"磁盘即将失效"），只要属性解析出来就算读到了
            parsed = _parse_smart_attrs(attrs.out) if attrs.out else {}
            if not parsed:
                entry["error"] = (attrs.err or "读不到 SMART 属性").strip()[:200]
                error_text = error_text or entry["error"]
            else:
                entry["ok"] = True
                entry["attrs"] = parsed
                base = baseline.get(dev)
                if not isinstance(base, dict) or not base.get("attrs"):
                    baseline[dev] = {"serial": entry["serial"], "attrs": dict(parsed),
                                     "at": iso(now_dt)}
                    baseline_changed = True
                    base = baseline[dev]
                elif base.get("serial") and entry["serial"] and base["serial"] != entry["serial"]:
                    # 换盘：基线换成新盘（换盘本身是一次硬件变动，日志里会看到）
                    baseline[dev] = {"serial": entry["serial"], "attrs": dict(parsed),
                                     "at": iso(now_dt)}
                    baseline_changed = True
                    base = baseline[dev]
                entry["baseline"] = dict(base.get("attrs") or {})
                entry["increased"] = [
                    key for key, value in parsed.items()
                    if key in entry["baseline"] and value > int(entry["baseline"][key])
                ]
            results.append(entry)
        if baseline_changed:
            write_json_if_changed(baseline_path, baseline)
        return results, error_text

    def _collect_tailscale(self):
        tailscale = self.cfg.path("tailscale")
        result = {"iface_up": False, "backend_state": None, "error": None}
        ip = self.runner.run(["ip", "link", "show", "tailscale0"], timeout=15)
        if ip.ok and "tailscale0" in ip.out:
            result["iface_up"] = True
        status = self.runner.run([tailscale, "status", "--json"], timeout=20)
        if status.ok:
            try:
                data = json.loads(status.out)
                result["backend_state"] = data.get("BackendState")
            except ValueError:
                result["error"] = "tailscale status 输出无法解析"
        else:
            result["error"] = (status.err or "tailscale status 失败").strip()[:200]
        return result

    # --- 日志尾巴 -----------------------------------------------------
    def collect_log_tail(self):
        now_dt = self.now_fn()
        month = now_dt.astimezone(TZ).strftime("%Y%m")
        log_dir = os.path.join(self.cfg.nasbackup_dir, "logs")
        payload = {
            "schema": 1,
            "generated_at": iso(now_dt),
            "upload": redact_lines(tail_lines(os.path.join(log_dir, "uploader-%s.log" % month), 200)),
            "pack": redact_lines(tail_lines(os.path.join(log_dir, "packer-%s.log" % month), 100)),
            "agent": redact_lines(tail_lines(self.paths.agent_log, 100)),
            "audit": self.collect_audit(100),
        }
        write_status_json(os.path.join(self.paths.status_dir, "log_tail.json"), payload)
        return payload

    def collect_audit(self, limit=100):
        """最近的操作审计：audit.jsonl + requests/done 回执，按时间倒序。"""
        entries = []
        seen = set()

        def add(entry):
            key = (entry.get("at"), entry.get("action"), entry.get("status"),
                   entry.get("message"), entry.get("from_ip"))
            if key in seen:
                return
            seen.add(key)
            entries.append(entry)

        audit_path = self.paths.audit_log
        try:
            with open(audit_path, "r", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        item = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(item, dict):
                        continue
                    add({
                        "at": item.get("at") or item.get("finished_at") or item.get("time"),
                        "action": item.get("action"),
                        "from_ip": item.get("from_ip"),
                        "status": item.get("status"),
                        "message": _audit_message(item.get("message") or item.get("detail")),
                    })
        except OSError:
            pass

        done_dir = self.paths.done_dir
        try:
            names = os.listdir(done_dir)
        except OSError:
            names = []
        for name in names:
            if not name.endswith(".result.json"):
                continue
            receipt = read_json(os.path.join(done_dir, name), None)
            if not isinstance(receipt, dict):
                continue
            request_id = receipt.get("id") or name[:-len(".result.json")]
            request = read_json(os.path.join(done_dir, str(request_id) + ".json"), None)
            from_ip = None
            if isinstance(request, dict):
                from_ip = request.get("from_ip")
            add({
                "at": receipt.get("finished_at"),
                "action": receipt.get("action"),
                "from_ip": from_ip,
                "status": receipt.get("status"),
                "message": _audit_message(receipt.get("message")),
            })

        def sort_key(entry):
            dt = parse_iso(entry.get("at"))
            return dt.timestamp() if dt is not None else 0

        entries.sort(key=sort_key, reverse=True)
        return entries[:limit]

    # --- schedule 副本 ------------------------------------------------
    def collect_schedule(self):
        now_dt = self.now_fn()
        path = os.path.join(self.paths.status_dir, "schedule.json")
        if self.cfg.phase < 3:
            payload = {
                "schema": 1,
                "generated_at": iso(now_dt),
                "upload": {"enabled": True, "start": "01:00", "max_hours": 7, "bwlimit": "",
                           "days": [1, 2, 3, 4, 5, 6, 7], "max_packages": 2},
                "pack": {"enabled": True, "start": "20:00", "days": [1, 2, 3, 4, 5, 6, 7],
                         "max_pending": 2},
                "inc": {"enabled": False, "day_of_month": 1, "start": "20:00"},
                "remote_list": {"enabled": False, "weekday": 7, "start": "12:00"},
                "spotcheck": {"enabled": False, "weekday": 7, "nth": 1, "start": "10:00"},
                "pause_until": None,
                "paused_forever": False,
                "source": "dsm_task",
            }
        else:
            live = read_json(os.path.join(self.paths.root, "schedule.json"), None)
            if isinstance(live, dict):
                # 缺项用默认值补齐，保证网页/schema 拿到的字段齐全
                payload = bc_schedule.normalize(live)
                payload["schema"] = 1
                payload["generated_at"] = iso(now_dt)
                payload["source"] = "agent"
            else:
                payload = {"schema": 1, "generated_at": iso(now_dt), "missing": True,
                           "source": "agent"}
        write_status_json(path, payload)
        return payload

    # --- batches 副本 + 版本 ------------------------------------------
    def collect_batches_copies(self):
        now_dt = self.now_fn()
        batches_path = os.path.join(self.cfg.packer_dir, "batches.json")
        batches = read_json(batches_path, None)
        status_path = os.path.join(self.paths.status_dir, "batches.json")
        if isinstance(batches, dict):
            # v1.1：status/batches.json 是正式文件的逐字节副本（不加 schema 字段）。
            # 内容没变就不重写，避免每分钟改 mtime 让网页缓存反复失效。
            try:
                if not _same_bytes(batches_path, status_path):
                    atomic_copy(batches_path, status_path)
            except OSError:
                self._write_json_exact(status_path, batches)
        else:
            write_json_if_changed(status_path, {"missing": True})
        versions = []
        backup_dir = self.paths.backups_dir
        meta = bc_versions.load_meta(self.paths)
        for path in sorted(glob.glob(os.path.join(backup_dir, "batches.json.*")), reverse=True):
            name = os.path.basename(path)
            suffix = name.rsplit(".", 1)[-1]
            try:
                stamp = os.stat(path)
                size = stamp.st_size
                mtime = datetime.fromtimestamp(stamp.st_mtime, TZ)
            except OSError:
                size = 0
                mtime = None
            by, summary, meta_at = bc_versions.describe(meta, suffix)
            versions.append({
                "id": suffix,
                "at": meta_at or (iso(mtime) if mtime else None),
                "by": by,
                "summary": summary,
                "bytes": size,
            })
        payload = {"schema": 1, "generated_at": iso(now_dt), "versions": versions}
        write_status_json(os.path.join(self.paths.status_dir, "batches_versions.json"),
                              payload)
        return {"batches": batches, "versions": payload}

    def _write_json_exact(self, path, obj):
        text = json_text(obj) + "\n"
        try:
            with open(path, "r", encoding="utf-8") as fh:
                if fh.read() == text:
                    return
        except OSError:
            pass
        atomic_write_text(path, text, mode=0o644)


# --- 模块级小工具 -----------------------------------------------------

def _parse_labels(text):
    labels = {}
    for part in (text or "").split(","):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        labels[key.strip()] = value.strip()
    return labels


def _read_runs_jsonl(path):
    runs = []
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except ValueError:
                    continue
                if isinstance(item, dict):
                    runs.append(item)
    except OSError:
        return []
    return runs


def _read_uploaded(path):
    result = {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except ValueError:
                    continue
                name = item.get("package")
                if name:
                    result[name] = item
    except OSError:
        return {}
    return result


def _same_bytes(first, second):
    """两个文件逐字节相同返回 True；任一读不了返回 False（交给复制去处理错误）。"""
    try:
        with open(first, "rb") as fh_a, open(second, "rb") as fh_b:
            while True:
                chunk_a = fh_a.read(64 * 1024)
                chunk_b = fh_b.read(64 * 1024)
                if chunk_a != chunk_b:
                    return False
                if not chunk_a:
                    return True
    except OSError:
        return False


def _read_name_list(path, key):
    data = read_json(path, None)
    if isinstance(data, list):
        return {str(item) for item in data}
    if isinstance(data, dict):
        value = data.get(key)
        if isinstance(value, list):
            return {str(item) for item in value}
        if isinstance(value, dict):
            return set(value.keys())
    return set()


def _batches_meta(batches):
    meta = {"order": [], "entries": {}, "mounted_shares": []}
    if not isinstance(batches, dict):
        return meta
    shares = batches.get("shares")
    if isinstance(shares, list):
        meta["mounted_shares"] = [str(item) for item in shares]
    for section in ("full", "inc"):
        block = batches.get(section)
        if not isinstance(block, dict):
            continue
        for name, entries in block.items():
            meta["order"].append(name)
            if isinstance(entries, list):
                meta["entries"][name] = [str(entry).strip("/") for entry in entries]
            else:
                meta["entries"][name] = []
    return meta


def _package_errors(runs):
    errors = {}
    for run in runs:
        for name in run.get("packages") or []:
            if run.get("result") == "failed":
                errors[name] = run.get("detail") or "任务失败"
            elif run.get("result") in ("completed", "time_limit"):
                errors.pop(name, None)
    return errors


def _upload_times(runs):
    first = {}
    for run in runs:
        if run.get("kind") != "upload":
            continue
        for name in run.get("packages") or []:
            first.setdefault(name, run.get("started_at"))
    return first


def _pack_times(runs):
    """没有 manifest 时用日志里最后一次成功打包的结束时间当 packed_at。"""
    result = {}
    for run in runs:
        # 四期：增量包的 run 记 kind=inc，同样算"打包时间"
        if run.get("kind") not in ("pack", "inc") or run.get("result") != "completed":
            continue
        for name in run.get("packages") or []:
            result[name] = run.get("ended_at")
    return result


def _iso_or_none(value):
    if not value:
        return None
    dt = parse_iso(value) if isinstance(value, str) else value
    if isinstance(dt, datetime):
        return iso(dt)
    return None


def _audit_message(text):
    """审计消息给网页看：和日志尾巴一样脱敏。"""
    text = str(text or "").strip()
    if not text:
        return ""
    cleaned = redact_lines([text])
    return cleaned[0][:300] if cleaned else "（内容含敏感字段，已隐藏）"


def _cookie_payload(cookie):
    if not isinstance(cookie, dict):
        return {"at": None, "ok": None, "detail": None}
    return {"at": cookie.get("at"), "ok": cookie.get("ok"), "detail": cookie.get("detail")}


def _volume_path(volume, entry):
    return os.path.join(volume, *str(entry).strip("/").split("/"))


def _path_size(path):
    if not path or not os.path.exists(path):
        return 0
    if os.path.isfile(path):
        try:
            return os.path.getsize(path)
        except OSError:
            return 0
    bytes_, _files = dir_size(path, skip_names=())
    return bytes_


def _parse_smart_attrs(text):
    """解析 `smartctl -A` 输出，返回 {"5": 0, "187": 0, ...}（只取关键属性）。"""
    keys = ("5", "187", "197", "198", "199")
    attrs = {}
    for line in (text or "").splitlines():
        fields = line.split()
        if len(fields) < 10 or not fields[0].isdigit():
            continue
        attr_id = str(int(fields[0]))
        if attr_id not in keys:
            continue
        raw = fields[9]
        match = re.match(r"^(-?\d+)", raw)
        if not match:
            continue
        attrs[attr_id] = int(match.group(1))
    return attrs


def _read_uptime():
    """/proc/uptime → (seconds, boot_at)；拿不到返回 (None, None)。"""
    try:
        with open("/proc/uptime", "r", encoding="utf-8") as fh:
            seconds = int(float(fh.read().split()[0]))
    except (OSError, ValueError, IndexError):
        return None, None
    boot = util_now() - timedelta(seconds=seconds)
    return seconds, iso(boot)
