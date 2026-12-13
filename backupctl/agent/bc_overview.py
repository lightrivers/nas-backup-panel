"""overview.json 的组装：正在运行的任务、健康灯、今晚计划、总量。"""
from __future__ import annotations

from datetime import timedelta

from bc_alerts import worst_level
from bc_batches import pack_candidate
from bc_util import TZ, human_bytes, iso, parse_hhmm, parse_iso

GIB = 1024 ** 3


def _short(value):
    dt = parse_iso(value) if isinstance(value, str) else value
    if dt is None:
        return "-"
    return dt.astimezone(TZ).strftime("%m-%d %H:%M")


def _hhmm(value):
    dt = parse_iso(value) if isinstance(value, str) else value
    if dt is None:
        return "-"
    return dt.astimezone(TZ).strftime("%H:%M")


def compute_running(m):
    """从 docker 正在跑的容器 + 日志里还没结束的段推出 overview.running。"""
    cfg = m["cfg"]
    docker = m.get("docker") or {}
    services = docker.get("services") or {}
    upload_seg = m.get("open_upload")
    pack_seg = m.get("open_pack")
    if services.get("uploader"):
        return _upload_running(cfg, upload_seg, m["now"])
    if services.get("packer"):
        return _pack_running(pack_seg, m["now"], "pack")
    if services.get("spotcheck"):
        return _pack_running(pack_seg, m["now"], "spotcheck")
    return None


def _upload_running(cfg, segment, now):
    result = {
        "kind": "upload",
        "package": None,
        "started_at": None,
        "done_bytes": None,
        "total_bytes": None,
        "percent": None,
        "bytes_per_s": None,
        "eta_seconds": None,
        "files_done": None,
        "files_total": None,
        "last_progress_at": None,
        "stuck": False,
    }
    if segment is None:
        return result
    result["started_at"] = iso(segment.started)
    if segment.packages:
        result["package"] = segment.current_package or segment.packages[-1]
    if segment.progress:
        last = segment.progress[-1]
        result["done_bytes"] = last.done
        result["total_bytes"] = last.total
        result["percent"] = last.percent
        result["bytes_per_s"] = last.bps
        result["files_done"] = last.files_done
        result["files_total"] = last.files_total
        result["last_progress_at"] = iso(last.ts)
        if last.bps and last.total and last.done is not None:
            remaining = max(0, last.total - last.done)
            result["eta_seconds"] = int(remaining / last.bps) if last.bps > 0 else None
    result["stuck"] = upload_stuck(cfg, segment, now)
    return result


def upload_stuck(cfg, segment, now):
    """卡住判定：15 分钟无进度，或进度速度连续低于阈值达 15 分钟。"""
    if segment is None:
        return False
    stuck_minutes = max(1, int(cfg.threshold("stuck_minutes")))
    threshold = int(cfg.threshold("stuck_tx_bytes_per_s"))
    last_ts = segment.progress[-1].ts if segment.progress else segment.started
    idle = (now - last_ts).total_seconds() >= stuck_minutes * 60
    if idle:
        return True
    if not segment.progress:
        return False
    window_start = now - timedelta(minutes=stuck_minutes)
    points = [point for point in segment.progress if point.ts >= window_start]
    if len(points) < 2:
        return False
    if (now - points[0].ts).total_seconds() < stuck_minutes * 60 - 120:
        return False  # 窗口还没满
    return all(point.bps < threshold for point in points)


def _pack_running(segment, now, kind):
    result = {
        "kind": kind,
        "package": None,
        "started_at": None,
        "done_bytes": None,
        "total_bytes": None,
        "percent": None,
        "bytes_per_s": None,
        "eta_seconds": None,
        "files_done": None,
        "files_total": None,
        "last_progress_at": None,
        "stuck": False,
    }
    if segment is not None:
        result["started_at"] = iso(segment.started)
        if segment.packages:
            result["package"] = segment.packages[-1]
        result["files_total"] = segment.pack_files
        result["total_bytes"] = segment.pack_bytes
    return result


def build_health_items(m, alerts):
    cfg = m["cfg"]
    now = m["now"]
    errors = m.get("collect_errors") or {}
    items = []

    def add(key, label, level, text):
        items.append({"key": key, "label": label, "level": level, "text": text})

    # 上传
    runs = m.get("runs") or []
    upload_runs = [run for run in runs if run.get("kind") == "upload"]
    running = m.get("running")
    last = upload_runs[-1] if upload_runs else None
    if running and running.get("kind") == "upload" and running.get("stuck"):
        add("upload", "上传", "red", "上传卡住了（%s）" % (running.get("package") or "-"))
    elif running and running.get("kind") == "upload":
        add("upload", "上传", "green",
            "正在上传 %s %s%%（%s/s）" % (
                running.get("package") or "-",
                running.get("percent") if running.get("percent") is not None else "?",
                human_bytes(running.get("bytes_per_s") or 0)))
    elif last is None:
        add("upload", "上传", "grey", "还没有上传记录")
    elif last.get("result") == "failed":
        add("upload", "上传", "red", "上次上传失败：%s" % (last.get("detail") or "")[:80])
    elif last.get("result") == "interrupted":
        add("upload", "上传", "yellow", "上次上传被中断（%s）" % _short(last.get("started_at")))
    else:
        packages = "、".join(last.get("packages") or []) or "无待传包"
        add("upload", "上传", "green",
            "%s–%s %s" % (_short(last.get("started_at")),
                          _hhmm(last.get("ended_at")), packages))

    # 夸克登录
    cookie = m.get("cookie_check") or {}
    if cookie.get("at") is None:
        add("cookie", "夸克登录", "grey", "还没预检")
    elif cookie.get("ok") is False:
        add("cookie", "夸克登录", "red", "预检失败：%s" % (cookie.get("detail") or "")[:60])
    else:
        hours = _hours_between(cookie.get("at"), now)
        if hours is not None and hours > 36:
            add("cookie", "夸克登录", "yellow", "预检已 %d 小时没跑" % int(hours))
        else:
            add("cookie", "夸克登录", "green", "%s 预检通过" % _short(cookie.get("at")))

    # 磁盘
    volume = (m.get("storage") or {}).get("volume") or {}
    avail = volume.get("avail")
    if "storage" in errors:
        add("disk", "磁盘", "yellow", "采集失败：%s" % str(errors["storage"])[:60])
    elif isinstance(avail, int) and avail > 0:
        text = "剩余 %s" % human_bytes(avail)
        if avail < cfg.threshold("disk_avail_red_gib") * GIB:
            add("disk", "磁盘", "red", text)
        elif avail < cfg.threshold("disk_avail_yellow_gib") * GIB:
            add("disk", "磁盘", "yellow", text)
        else:
            add("disk", "磁盘", "green", text)
    else:
        add("disk", "磁盘", "yellow" if volume.get("error") else "grey",
            volume.get("error") or "还没有磁盘数据")

    # SMART
    health_data = m.get("health") or {}
    smart = health_data.get("smart") or []
    if "health" in errors:
        add("smart", "硬盘健康", "grey", "健康采集失败")
    elif not smart:
        if health_data.get("smart_error"):
            add("smart", "硬盘健康", "yellow",
                "读不到 SMART：%s" % str(health_data.get("smart_error"))[:60])
        else:
            add("smart", "硬盘健康", "grey", "还没检查")
    else:
        increased = [item for item in smart if item.get("increased")]
        unreadable = [item for item in smart if item.get("error")]
        if increased:
            add("smart", "硬盘健康", "red",
                "%s 关键属性增加" % "、".join(item["dev"].rsplit("/", 1)[-1] for item in increased))
        elif unreadable:
            add("smart", "硬盘健康", "yellow",
                "%s 读不到 SMART" % "、".join(item["dev"].rsplit("/", 1)[-1] for item in unreadable))
        else:
            add("smart", "硬盘健康", "green", "%d 块盘正常" % len(smart))

    # Tailscale
    tailscale = (m.get("health") or {}).get("tailscale") or {}
    if "health" in errors:
        add("tailscale", "Tailscale", "grey", "健康采集失败")
    elif tailscale.get("iface_up") and tailscale.get("backend_state") == "Running":
        add("tailscale", "Tailscale", "green", "在线")
    elif tailscale.get("error") and not tailscale.get("iface_up"):
        add("tailscale", "Tailscale", "yellow", "检查失败：%s" % str(tailscale.get("error"))[:60])
    else:
        add("tailscale", "Tailscale", "yellow",
            "网卡%s，后端 %s" % ("在线" if tailscale.get("iface_up") else "不在",
                               tailscale.get("backend_state") or "未知"))

    # 容器（用最新 docker 采集；health.json 里的容器信息 30 分钟才刷一次）
    containers = ((m.get("docker") or {}).get("containers")
                  or health_data.get("containers") or [])
    docker_error = (m.get("docker") or {}).get("error")
    openlist = _find(containers, "nasbackup", "openlist")
    downlink = _find(containers, "downlink", "downlink")
    if "health" in errors:
        add("containers", "容器", "grey", "健康采集失败")
    elif docker_error:
        add("containers", "容器", "yellow", "docker 采集失败：%s" % str(docker_error)[:60])
    elif openlist is None or not openlist.get("running"):
        add("containers", "容器", "red", "OpenList 没在运行")
    elif downlink is None or not downlink.get("running"):
        add("containers", "容器", "yellow", "刷下行容器没在运行")
    elif openlist is not None and openlist.get("mem_bytes", 0) > cfg.threshold("openlist_mem_yellow_mib") * 1024 ** 2:
        add("containers", "容器", "yellow",
            "OpenList %s" % human_bytes(openlist.get("mem_bytes")))
    elif openlist is not None:
        add("containers", "容器", "green", "openlist %s" % human_bytes(openlist.get("mem_bytes")))
    else:
        add("containers", "容器", "grey", "没有容器数据")

    # 批次路径
    packages = m.get("packages") or []
    bad = [item for item in packages
           if item.get("state") not in ("uploaded", "in_outbox", "packing", "uploading")
           and item.get("missing_entries")]
    if "packages" in errors or "copies" in errors:
        add("batches", "批次路径", "grey", "采集失败")
    elif not m.get("batches"):
        add("batches", "批次路径", "grey", "读不到 batches.json")
    elif bad:
        first = bad[0]
        extra = "" if len(bad) == 1 else "，另有 %d 个包" % (len(bad) - 1)
        add("batches", "批次路径", "red",
            "%s 缺 %d 项%s" % (first["name"], len(first["missing_entries"]), extra))
    else:
        add("batches", "批次路径", "green", "全部路径存在")

    # 覆盖
    tree = m.get("tree")
    if not tree:
        add("coverage", "覆盖", "grey", "还没扫描目录树")
    else:
        uncovered = [item for item in tree.get("uncovered") or []
                     if not _excluded(m, item.get("path"))]
        shares = [item for item in uncovered if item.get("kind") == "share"]
        if shares:
            add("coverage", "覆盖", "yellow", "%d 个共享未进打包" % len(shares))
        elif uncovered:
            add("coverage", "覆盖", "yellow", "%d 个目录未进打包" % len(uncovered))
        else:
            add("coverage", "覆盖", "green", "全部覆盖")

    # 回读核对（四期才有内容）
    add("verify", "回读核对", "grey", "未开始")

    # 调度器
    if errors:
        add("agent", "调度器", "yellow",
            "运行中（采集失败：%s）" % "、".join(sorted(errors)))
    else:
        add("agent", "调度器", "green", "运行中")

    return items


def build_overview(m):
    now = m["now"]
    alerts = m.get("alerts") or []
    items = build_health_items(m, alerts)
    overall = worst_level([item["level"] for item in items])
    return {
        "schema": 1,
        "generated_at": iso(now),
        "agent": {
            "version": m.get("version") or "1.0.0",
            "started_at": m.get("agent_started_at"),
            "heartbeat_at": iso(now),
            "scheduling_enabled": bool(m["cfg"].scheduling_enabled),
            "phase": int(m["cfg"].phase),
        },
        "health": {"overall": overall, "items": items},
        "alerts": alerts,
        "tonight": build_tonight(m),
        "running": m.get("running"),
        "totals": _totals(m.get("packages") or []),
        # 四期（附加字段）：月度增量的下次时间、预估大小和当前卡在哪。
        "inc": m.get("inc"),
        "ratio": None,
    }


def build_tonight(m):
    cfg = m["cfg"]
    now = m["now"]
    schedule = m.get("schedule") or {}
    packages = m.get("packages") or []
    paused, pause_reason = _pause_state(schedule, now)

    pack_plan = schedule.get("pack") or {}
    upload_plan = schedule.get("upload") or {}

    pack_at = _next_time(now, pack_plan.get("start") or "20:00", pack_plan.get("days"))
    pack_skipped = []
    pack_package = None
    pack_reason = None
    if paused:
        pack_reason = pause_reason
    elif pack_plan.get("enabled") is False:
        pack_reason = "打包计划已关闭"
    else:
        # 三期真按这个节奏打包：outbox 已满（待传包数 ≥ max_pending）就不打。
        # phase<3 保持二期行为（只显示"会打哪个包"，不看 outbox 满没满）。
        if cfg.phase >= 3:
            outbox_pending = len([item for item in packages
                                  if item.get("state") == "in_outbox"])
            pack_package, pack_skipped, pack_reason = _pack_candidate(
                packages, bool(cfg.get("auto_skip_bad_package", True)),
                outbox_pending, pack_plan.get("max_pending", 2))
        else:
            pack_package, pack_skipped, pack_reason = _pack_candidate(
                packages, bool(cfg.get("auto_skip_bad_package", True)))
    est_bytes = None
    if pack_package:
        for item in packages:
            if item["name"] == pack_package:
                value = item.get("bytes")
                est_bytes = value if isinstance(value, int) else None
                break

    upload_at = _next_time(now, upload_plan.get("start") or "01:00", upload_plan.get("days"))
    upload_packages = [item for item in packages if item.get("state") in ("in_outbox", "uploading")]
    upload_bytes = int(sum(item.get("bytes") or 0 for item in upload_packages))
    upload_reason = None
    if paused:
        upload_reason = pause_reason
    elif upload_plan.get("enabled") is False:
        upload_reason = "上传计划已关闭"
    elif not upload_packages:
        upload_reason = "outbox 没有待传包"

    return {
        "pack": {
            "at": iso(pack_at) if pack_at else None,
            "package": pack_package,
            "est_bytes": est_bytes,
            "skipped": pack_skipped,
            "reason": pack_reason if pack_reason else None,
        },
        "upload": {
            "at": iso(upload_at) if upload_at else None,
            "max_hours": upload_plan.get("max_hours", 7),
            "bwlimit": upload_plan.get("bwlimit", ""),
            "packages": [item["name"] for item in upload_packages],
            "est_bytes": upload_bytes,
            "est_bytes_per_s": _recent_avg_speed(m.get("runs") or []),
            "paused": paused,
            # 四期（附加字段）：今晚到底会不会传。刷下行据此决定要不要按
            # 预估上行提前多下（false → 计划上行为 0）。
            "active": upload_reason is None and bool(upload_packages),
            "reason": upload_reason,
        },
    }


def _pack_candidate(packages, auto_skip, outbox_pending=None, max_pending=None):
    """挑包逻辑与三期共用（bc_batches.pack_candidate），这里保持旧返回值。"""
    return pack_candidate(packages, auto_skip, outbox_pending, max_pending)


def _pause_state(schedule, now):
    if schedule.get("paused_forever"):
        return True, "已暂停（一直）"
    until = parse_iso(schedule.get("pause_until"))
    if until is not None and until > now:
        return True, "已暂停到 %s" % until.astimezone(TZ).strftime("%m-%d %H:%M")
    return False, None


def _next_time(now, text, days):
    parsed = parse_hhmm(text) if isinstance(text, str) else None
    if parsed is None:
        return None
    hour, minute = parsed
    day_set = set(days) if isinstance(days, list) and days else {1, 2, 3, 4, 5, 6, 7}
    for offset in range(0, 8):
        candidate = (now + timedelta(days=offset)).replace(
            hour=hour, minute=minute, second=0, microsecond=0)
        if (candidate.weekday() + 1) in day_set and candidate > now:
            return candidate
    return None


def _recent_avg_speed(runs):
    speeds = []
    for run in reversed(runs):
        if run.get("kind") != "upload":
            continue
        if run.get("result") not in ("completed", "time_limit"):
            continue
        avg = int(run.get("avg_bytes_per_s") or 0)
        if avg > 0:
            speeds.append(avg)
        if len(speeds) >= 7:
            break
    if not speeds:
        return None
    return int(sum(speeds) / len(speeds))


def _totals(packages):
    uploaded = [item for item in packages if item.get("state") == "uploaded"]
    outbox = [item for item in packages if item.get("state") == "in_outbox"]
    skipped = [item for item in packages if item.get("state") == "skipped"]
    to_pack = [item for item in packages
               if item.get("state") in ("to_pack", "path_missing", "failed", "packing")]
    return {
        "packages_total": len(packages),
        "uploaded": len(uploaded),
        "in_outbox": len(outbox),
        "to_pack": len(to_pack),
        "skipped": len(skipped),
        "uploaded_bytes": int(sum(item.get("bytes") or 0 for item in uploaded)),
    }


def _find(containers, project, service):
    for item in containers:
        if item.get("project") == project and item.get("service") == service:
            return item
    return None


def _excluded(m, path):
    if not path:
        return False
    for excluded in m.get("excluded_paths") or []:
        if path == excluded or path.startswith(excluded + "/"):
            return True
    return False


def _hours_between(value, now):
    dt = parse_iso(value) if isinstance(value, str) else value
    if dt is None:
        return None
    try:
        return (now - dt).total_seconds() / 3600.0
    except TypeError:
        return None
