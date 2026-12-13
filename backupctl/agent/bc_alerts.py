"""告警生成、去重、静音、通知（接口约定 §7）。

- 同一告警只在"出现"和"红色恢复"时通知；黄色恢复不通知。
- ack_alert 只静音（muted_until），告警仍显示在 overview.alerts 里。
- 每天 daily_digest 把仍存在的红色告警汇总发一条（静音的不算）。
"""
from __future__ import annotations

import os

from bc_util import human_bytes, iso, now as util_now, parse_iso, read_json, write_json_if_changed

LEVEL_ORDER = {"grey": 0, "green": 1, "yellow": 2, "red": 3}
RED_OR_YELLOW = ("red", "yellow")


def worst_level(levels):
    usable = [level for level in levels if level in LEVEL_ORDER and level != "grey"]
    if not usable:
        return "grey"
    return max(usable, key=lambda level: LEVEL_ORDER[level])


def _def(code, level, title, detail=None, advice=None, link_tab=None, obj=None):
    return {
        "id": code if not obj else "%s:%s" % (code, obj),
        "code": code,
        "level": level,
        "title": title,
        "detail": detail,
        "advice": advice,
        "link_tab": link_tab,
        "object": obj,
    }


def build_alert_defs(m):
    """根据采集结果生成当前应存在的告警（dict 列表）。"""
    cfg = m["cfg"]
    now = m["now"]
    defs = []
    runs = m.get("runs") or []
    upload_runs = [run for run in runs if run.get("kind") == "upload"]
    # 四期：增量包的 run 记 kind=inc，跟 full 一样参与打包失败/重试判断
    pack_runs = [run for run in runs if run.get("kind") in ("pack", "inc")]
    last_upload = upload_runs[-1] if upload_runs else None
    last_pack = pack_runs[-1] if pack_runs else None
    running = m.get("running")
    packages = m.get("packages") or []
    packages_by_name = {item.get("name"): item for item in packages
                        if isinstance(item, dict)}

    # --- 上传相关 -----------------------------------------------------
    if last_upload and last_upload.get("result") == "failed":
        defs.append(_def(
            "upload_failed", "red",
            "上次上传失败（退出码 %s）" % last_upload.get("exit_code"),
            detail=(last_upload.get("detail") or "")[:300],
            advice="看 历史与日志；必要时在网页上暂停今晚的上传或人工排查处理",
            link_tab="history",
            obj=last_upload.get("id"),
        ))
    if running and running.get("kind") == "upload" and running.get("stuck"):
        advice = _stuck_advice(cfg, m.get("stuck_retry"))
        defs.append(_def(
            "upload_stuck", "red",
            "上传卡住了（%s 分钟没有有效进度）" % cfg.threshold("stuck_minutes"),
            detail="当前包 %s，速度长期低于 %s/s" % (
                running.get("package") or "-",
                human_bytes(cfg.threshold("stuck_tx_bytes_per_s"))),
            advice=advice,
            link_tab="overview",
            obj=running.get("package"),
        ))
    slow_nights = _slow_run_count(upload_runs, cfg.threshold("slow_bytes_per_s"),
                                 cfg.threshold("slow_nights"))
    unlimited = not ((m.get("schedule") or {}).get("upload") or {}).get("bwlimit")
    if (unlimited and slow_nights >= cfg.threshold("slow_nights")
            and not (last_upload and last_upload.get("result") == "failed")):
        defs.append(_def(
            "upload_slow", "red",
            "连续 %d 晚上传速度低于 %s/s" % (slow_nights,
                                          human_bytes(cfg.threshold("slow_bytes_per_s"))),
            detail="可能是夸克风控降速；不要自动放宽限速，先观察",
            advice="请结合网络环境确认是否被限速",
            link_tab="history",
        ))

    cookie = m.get("cookie_check") or {}
    if cookie.get("ok") is False:
        defs.append(_def(
            "cookie_invalid", "red",
            "夸克登录预检失败",
            detail=(cookie.get("detail") or "")[:300],
            advice="请更新远端登录 cookie",
            link_tab="overview",
        ))
    else:
        cookie_hours = _hours_since(cookie.get("at"), now)
        if cookie.get("ok") and cookie_hours != float("inf") and cookie_hours > 36:
            defs.append(_def(
                "cookie_invalid", "yellow",
                "夸克登录预检已超过 %d 小时没跑" % int(cookie_hours),
                detail="调度器可能没在 18:00 执行预检",
                advice="检查调度器与日志",
                link_tab="overview",
            ))

    # --- 磁盘 / 空间 ---------------------------------------------------
    volume = (m.get("storage") or {}).get("volume") or {}
    avail = volume.get("avail")
    if isinstance(avail, int) and avail > 0:
        red_gib = cfg.threshold("disk_avail_red_gib")
        yellow_gib = cfg.threshold("disk_avail_yellow_gib")
        if avail < red_gib * 1024 ** 3:
            defs.append(_def("disk_low", "red", "磁盘空间不足：剩 %s" % human_bytes(avail),
                             detail="/volume1 剩余低于 %d GiB" % red_gib,
                             advice="清理空间或扩容", link_tab="storage"))
        elif avail < yellow_gib * 1024 ** 3:
            defs.append(_def("disk_low", "yellow", "磁盘空间偏少：剩 %s" % human_bytes(avail),
                             detail="/volume1 剩余低于 %d GiB" % yellow_gib,
                             advice="留意 /volume1 用量", link_tab="storage"))
    elif volume.get("error"):
        defs.append(_def("disk_low", "yellow", "读不到磁盘空间", detail=volume.get("error"),
                         advice="检查 df 命令", link_tab="storage"))

    storage = m.get("storage") or {}
    outbox = (storage.get("staging") or {}).get("outbox_packages") or []
    outbox_total = (storage.get("staging") or {}).get("outbox_total") or 0
    max_pending = ((m.get("schedule") or {}).get("pack") or {}).get("max_pending", 2)
    if len(outbox) > max_pending or outbox_total > cfg.threshold("outbox_yellow_gib") * 1024 ** 3:
        defs.append(_def(
            "outbox_backlog", "yellow",
            "outbox 积压：%d 个包 %s" % (len(outbox), human_bytes(outbox_total)),
            detail="打包会因此暂停，等上传清掉 outbox",
            advice="看 历史与日志 里的上传情况", link_tab="storage"))

    next_pack = storage.get("next_pack")
    if isinstance(next_pack, dict) and next_pack.get("enough") is False:
        defs.append(_def(
            "next_pack_no_space", "red",
            "下一包空间不够：%s" % (next_pack.get("package") or "-"),
            detail="需要 %s，剩余 %s" % (human_bytes(next_pack.get("need_bytes")),
                                      human_bytes(avail)),
            advice="清理空间或调整打包顺序", link_tab="storage", obj=next_pack.get("package")))

    # --- 运行中断 -----------------------------------------------------
    if last_upload and last_upload.get("result") == "interrupted":
        defs.append(_def(
            "run_interrupted", "yellow",
            "上次上传被中断",
            detail="%s（%s）" % (last_upload.get("detail") or "", last_upload.get("started_at") or ""),
            advice="NAS 重启/更新打断，下一晚会续传；如反复出现检查 DSM 更新计划",
            link_tab="history", obj=last_upload.get("id")))

    # --- 打包 ---------------------------------------------------------
    if (last_pack and last_pack.get("result") == "failed"
            and _pack_failure_active(last_pack, packages_by_name, pack_runs)):
        defs.append(_def(
            "pack_failed", "red",
            "打包失败：%s" % ("、".join(last_pack.get("packages") or []) or "未知包"),
            detail=(last_pack.get("detail") or "")[:300],
            advice="到 打包规则 页检查路径；坏包会被自动跳过（会告警）",
            link_tab="batches", obj=last_pack.get("id")))

    # --- 批次路径 / 覆盖 ----------------------------------------------
    for package in packages:
        # 已上传、已在 outbox（包已做好）的不用再管源路径；它们的数据已经落地
        if package.get("state") in ("uploaded", "in_outbox", "packing", "uploading"):
            continue
        missing = package.get("missing_entries") or []
        if missing:
            defs.append(_def(
                "batch_path_missing", "red",
                "%s 有 %d 个源路径不存在" % (package["name"], len(missing)),
                detail="第一条：%s%s" % (missing[0],
                                       "（候选：%s）" % "、".join(_candidates(m, package, missing[0]))
                                       if _candidates(m, package, missing[0]) else ""),
                advice="到 打包规则 页重排这个包", link_tab="batches",
                obj=package["name"]))

    uncovered = (m.get("tree") or {}).get("uncovered") or []
    uncovered = [item for item in uncovered if not _is_excluded(m, item.get("path"))]
    if uncovered:
        shares = [item for item in uncovered if item.get("kind") == "share"]
        dirs = [item for item in uncovered if item.get("kind") != "share"]
        if shares:
            title = "%d 个共享没进打包" % len(shares)
        else:
            title = "%d 个目录没进打包" % len(dirs)
        names = "、".join(item["path"] for item in uncovered[:5])
        defs.append(_def(
            "uncovered", "yellow", title,
            detail="例如：%s%s" % (names, " …" if len(uncovered) > 5 else ""),
            advice="到 打包规则 页把需要的目录加进包，或标记“不备份”",
            link_tab="batches"))

    # --- 月度增量（四期） ----------------------------------------------
    inc = m.get("inc") or {}
    if isinstance(inc, dict) and inc.get("active"):
        estimate = inc.get("estimate") or {}
        est_bytes = estimate.get("bytes")
        fresh = bool(estimate.get("fresh"))
        # 1) 第一次增量预估过大：不自动打，等人决定（方案第 317 行）
        if (inc.get("first") and fresh and isinstance(est_bytes, int)
                and est_bytes > int(inc.get("max_first_gib") or 300) * 1024 ** 3):
            defs.append(_def(
                "inc_too_large", "yellow",
                "第一次增量预估 %s，超过 %d GiB" % (
                    human_bytes(est_bytes), int(inc.get("max_first_gib") or 300)),
                detail="超过上限时调度器不会自动打包，需要人决定：先重做照片全量，还是接受一次大增量",
                advice="到 打包规则 页看预估；定好后手动打一次增量（或重排照片批次）",
                link_tab="batches"))
        # 2) 空间不够：拦下并告警，不自动打包
        avail = ((m.get("storage") or {}).get("volume") or {}).get("avail")
        if fresh and isinstance(est_bytes, int) and isinstance(avail, int):
            need = int(est_bytes * 1.15)
            if need > avail:
                defs.append(_def(
                    "inc_no_space", "red",
                    "增量包放不下：需要 %s，只剩 %s" % (human_bytes(need), human_bytes(avail)),
                    detail="按 1.15 倍预估（含 PAR2 与 7z 开销），调度器不会打这个增量",
                    advice="清理 /volume1 空间；空间够了会继续", link_tab="storage"))
        # 3) 全量队列清空后仍然积压：变化量超过阈值，或太久没做增量
        if inc.get("full_queue_clear"):
            threshold_gib = cfg.threshold("inc_backlog_gib")
            backlog_days = int(inc.get("backlog_days") or 35)
            days = inc.get("days_since_last")
            reasons = []
            if fresh and isinstance(est_bytes, int) and est_bytes > threshold_gib * 1024 ** 3:
                reasons.append("自 %s 起累计变化 %s（阈值 %d GiB）" % (
                    inc.get("inc_since_at") or "上次增量",
                    human_bytes(est_bytes), threshold_gib))
            if isinstance(days, int) and days > backlog_days:
                reasons.append("已经 %d 天没做增量（阈值 %d 天）" % (days, backlog_days))
            if reasons:
                defs.append(_def(
                    "inc_backlog", "yellow",
                    "增量积压：%s" % reasons[0],
                    detail="；".join(reasons),
                    advice="看网页的增量预估；全量都传完了就让它按时打，或调大 inc 的阈值",
                    link_tab="overview"))

    tree_timeout = m.get("tree_timeout_at")
    if tree_timeout:
        hours = _hours_since(tree_timeout, now)
        if hours is not None and hours < 24:
            defs.append(_def(
                "agent_tree_scan_timeout", "yellow",
                "目录树扫描超时（%d 分钟）" % 30,
                detail="上一次扫描在 %s 中止，树数据可能不完整" % tree_timeout,
                advice="下次 19:30 会重试；若连续超时请人工检查磁盘与目录",
                link_tab="batches"))

    # --- 硬盘 / 网络 / 容器 -------------------------------------------
    health = m.get("health") or {}
    for smart in health.get("smart") or []:
        increased = smart.get("increased") or []
        if increased:
            defs.append(_def(
                "smart_increased", "red",
                "SMART 关键属性增加：%s" % smart.get("dev"),
                detail="属性 %s 比基线增加" % "、".join(increased),
                advice="立刻备份重要数据并检查这块盘（硬约束：SMART 增加要立刻提醒）",
                link_tab="overview", obj=smart.get("dev")))
        elif smart.get("error"):
            defs.append(_def(
                "smart_unreadable", "yellow",
                "读不到 SMART：%s" % smart.get("dev"),
                detail=str(smart.get("error"))[:300],
                advice="检查 smartctl 与硬盘连接", link_tab="overview", obj=smart.get("dev")))

    tailscale = health.get("tailscale") or {}
    if not (tailscale.get("iface_up") and tailscale.get("backend_state") == "Running"):
        defs.append(_def(
            "tailscale_down", "yellow",
            "Tailscale 不在线",
            detail="网卡%s，后端状态 %s" % ("在线" if tailscale.get("iface_up") else "不在",
                                        tailscale.get("backend_state") or "未知"),
            advice="检查 Tailscale 套件与 tailscale0 网卡", link_tab="overview"))

    containers = _containers(m)
    openlist = _find_container(containers, "nasbackup", "openlist")
    downlink = _find_container(containers, "downlink", "downlink")
    docker_ok = not ((m.get("docker") or {}).get("error"))
    if docker_ok and (openlist is None or not openlist.get("running")):
        defs.append(_def("container_down", "red", "OpenList 容器没在运行",
                         detail=(openlist or {}).get("name") or "没找到 nasbackup-openlist 容器",
                         advice="docker compose start openlist（在 nasbackup 目录）",
                         link_tab="overview", obj="openlist"))
    if docker_ok and (downlink is None or not downlink.get("running")):
        defs.append(_def("container_down", "yellow", "刷下行容器没在运行",
                         detail=(downlink or {}).get("name") or "没找到 downlink 容器",
                         advice="检查 downlink 容器", link_tab="overview", obj="downlink"))
    if openlist is not None and openlist.get("mem_bytes"):
        limit = cfg.threshold("openlist_mem_yellow_mib") * 1024 ** 2
        if openlist["mem_bytes"] > limit:
            defs.append(_def(
                "openlist_mem_high", "yellow",
                "OpenList 内存偏高：%s" % human_bytes(openlist["mem_bytes"]),
                detail="超过 %d MiB；11-21 曾因它涨到 2 GB 导致上传卡住" %
                       cfg.threshold("openlist_mem_yellow_mib"),
                advice="观察；持续偏高可在白天重启 openlist", link_tab="overview"))

    # --- 上传程序自己的告警（state/status.json → dsm_status_alert） ----
    for item in m.get("status_alerts") or []:
        code = None
        level = "yellow"
        message = ""
        if isinstance(item, dict):
            code = item.get("code")
            message = item.get("message") or item.get("detail") or ""
            if code in ("upload_failing", "manual_mismatch", "spotcheck_failed"):
                level = "red"
        elif isinstance(item, str):
            code = item
        if not code:
            continue
        defs.append(_def(
            "dsm_status_alert", level,
            "上传程序告警：%s" % code,
            detail=str(message)[:300],
            advice="看 历史与日志；请人工确认", link_tab="history", obj=str(code)))

    return defs


def _stuck_advice(cfg, stuck_retry):
    """卡住告警的建议文字：三期按自动重试进度说清楚。"""
    if cfg.phase < 3 or not cfg.scheduling_enabled:
        return "三期起可自动停止并重试一次；现在请在网页停止后手动重跑"
    if not isinstance(stuck_retry, dict):
        return "调度器会自动停止并重试一次；仍卡住请在网页停止"
    limit = int(stuck_retry.get("limit") or 0)
    count = int(stuck_retry.get("count") or 0)
    if limit <= 0:
        return "自动重试已关闭（stuck_auto_retry=0），请在网页停止后手动重跑"
    if count >= limit:
        return "调度器已自动停止并重试过一次仍卡住，请在网页停止后检查网络与夸克"
    return "调度器会自动停止并重试一次；仍卡住请在网页停止"


def _pack_failure_active(last_pack, packages_by_name, pack_runs=None):
    """打包失败的告警是否还该存在。

    包后来打包成功（进了 outbox/正在上传/已上传）→ 不再告警；如果这次失败是
    源路径失效导致的，且该包现在的 missing_entries 已经清空（路径恢复）→ 也不再
    告警。其它原因（7z 失败、磁盘满等）要等打包成功才消失。

    11-26 补充：失败段解析不出包名（日志里没有 "packing X" 行）时，旧逻辑只能一直
    挂着红。现在只要**之后有一次打包成功**（同一窗口补跑），这条就自动消除。
    """
    names = [str(name) for name in (last_pack.get("packages") or []) if name]
    if not names:
        if _later_pack_success(last_pack, pack_runs or []):
            return False
        return True
    detail = str(last_pack.get("detail") or "").lower()
    path_failure = ("source path does not exist" in detail or "路径" in detail)
    for name in names:
        package = packages_by_name.get(name)
        if package is None:
            return True
        if package.get("state") in ("in_outbox", "uploading", "uploaded", "packing"):
            continue
        if package.get("missing_entries"):
            return True
        if not path_failure:
            return True
    return False


def _later_pack_success(last_pack, pack_runs):
    """这次失败之后有没有打包成功的 run（同一窗口的补跑）。"""
    started = last_pack.get("started_at")
    for run in pack_runs:
        if run.get("kind") != "pack":
            continue
        if run.get("id") == last_pack.get("id"):
            continue
        if run.get("result") not in ("completed", "time_limit"):
            continue
        run_started = run.get("started_at")
        if started and run_started and run_started <= started:
            continue
        return True
    return False


def _candidates(m, package, entry):
    for item in (m.get("tree") or {}).get("missing_entries") or []:
        if item.get("package") == package.get("name") and item.get("entry") == entry:
            return item.get("candidates") or []
    return []


def _containers(m):
    """容器状态优先用最新一次 docker 采集（overview 每 20–60 秒刷新），health 是 30 分钟前的。"""
    docker = m.get("docker") or {}
    if docker.get("containers"):
        return docker["containers"]
    return (m.get("health") or {}).get("containers") or []


def _find_container(containers, project, service):
    for item in containers:
        if item.get("project") == project and item.get("service") == service:
            return item
    return None


def _is_excluded(m, path):
    if not path:
        return False
    for excluded in m.get("excluded_paths") or []:
        if path == excluded or path.startswith(excluded + "/"):
            return True
    return False


def _hours_since(value, now):
    dt = parse_iso(value) if isinstance(value, str) else value
    if dt is None:
        return float("inf")
    try:
        return (now - dt).total_seconds() / 3600.0
    except TypeError:
        return float("inf")


def _slow_run_count(upload_runs, threshold_bps, needed):
    """最近连续几晚（有实际传输的）平均速度低于阈值。"""
    count = 0
    for run in reversed(upload_runs):
        if run.get("result") not in ("completed", "time_limit"):
            if run.get("result") == "nothing":
                continue
            break
        avg = int(run.get("avg_bytes_per_s") or 0)
        if avg <= 0:
            break
        if avg < threshold_bps:
            count += 1
            if count >= needed:
                return count
        else:
            break
    return count


class AlertEngine:
    """告警状态机：去重、静音、恢复判定、通知节流（11-26 日间修补）。

    11-26 夜里的问题：同一件事（上传卡住 / 被中断）反复触发 DSM 告警任务 20。
    根因有三层，这里逐层收口：
    1) **恢复抖动**：底层条件抖动（docker 采集超时、日志解析相邻两轮结果不同）
       会让告警"消失"一轮再"出现"，旧逻辑把它当成新告警立刻再通知。
       现在恢复要**连续缺失 resolve_seconds**（默认 180 秒）才算，期间再出现不通知；
       真恢复了以后再出现，**renotify_seconds**（默认 6 小时）内也不再通知。
    2) **升级**：黄 → 红仍然立即通知（这是"升级"，要让人知道变严重了）。
    3) **小时上限**：一小时内最多发 max_per_hour 条（默认 6），超出的只记次数、
       由每日汇总补；防止任何没想到的抖动再次变成刷屏。
    """

    def __init__(self, state_path, notifier, logger=None, now_fn=util_now, keep_days=30,
                 confirm_seconds=0, resolve_seconds=180, renotify_seconds=6 * 3600,
                 max_per_hour=6, immediate_codes=("smart_increased",)):
        self.state_path = state_path
        self.notifier = notifier
        self.logger = logger
        self.now_fn = now_fn
        self.keep_days = keep_days
        self.confirm_seconds = max(0, int(confirm_seconds or 0))
        self.resolve_seconds = max(0, int(resolve_seconds or 0))
        self.renotify_seconds = max(0, int(renotify_seconds or 0))
        self.max_per_hour = max(0, int(max_per_hour if max_per_hour is not None else 0))
        self.immediate_codes = set(immediate_codes or ())
        self.state = read_json(state_path, {}) or {}
        if not isinstance(self.state.get("alerts"), dict):
            self.state["alerts"] = {}
        if not isinstance(self.state.get("notify_times"), list):
            self.state["notify_times"] = []

    def evaluate(self, defs, now=None):
        """更新状态并处理通知；返回给 overview 的 active alerts 列表。

        展示（active）跟着当前定义走，不做延迟：告警一出现就在网页上；
        延迟/节流只作用在"通知"上。
        """
        now = now or self.now_fn()
        now_iso = iso(now)
        entries = self.state["alerts"]
        active_ids = set()
        active = []
        for definition in defs:
            alert_id = definition["id"]
            active_ids.add(alert_id)
            previous = entries.get(alert_id) or {}
            resolved_at = parse_iso(previous.get("resolved_at")) if previous.get("resolved_at") else None
            # 恢复后又出现：renotify_seconds 内只展示、不再通知（抖动）；超过才算新告警
            reappeared_recently = (resolved_at is not None
                                   and (now - resolved_at).total_seconds() < self.renotify_seconds)
            if resolved_at is not None:
                previous = {}          # 恢复过的告警再次出现，算新告警（first_seen 重算）
            first_seen = previous.get("first_seen") or now_iso
            present_since = previous.get("present_since") or now_iso
            muted_until = previous.get("muted_until")
            entry = dict(previous)
            entry.update({
                "first_seen": first_seen,
                "present_since": present_since,
                "last_seen": now_iso,
                "level": definition["level"],
                "title": definition["title"],
                "resolved_at": None,
                "absent_since": None,
            })
            entries[alert_id] = entry
            muted = _muted(muted_until, now)
            if not muted and not reappeared_recently and self._should_notify(
                    definition, previous, entry, now):
                if self._budget_ok(now):
                    self._notify_alert(definition, now_iso)
                    entry["notified_level"] = definition["level"]
                    entry["notified_at"] = now_iso
                    self._remember_notify(now)
                else:
                    entry["notify_suppressed"] = int(entry.get("notify_suppressed") or 0) + 1
                    if self.logger is not None:
                        self.logger.warning(
                            "通知超过每小时上限（%d 条），本次只记状态：%s",
                            self.max_per_hour, definition["title"])
            active.append({
                "id": alert_id,
                "code": definition["code"],
                "level": definition["level"],
                "title": definition["title"],
                "detail": definition["detail"],
                "advice": definition["advice"],
                "link_tab": definition["link_tab"],
                "first_seen": first_seen,
                "last_seen": now_iso,
                "muted_until": muted_until,
            })
        # 本轮没出现的告警：连续缺失够 resolve_seconds 才算恢复
        for alert_id, entry in entries.items():
            if alert_id in active_ids:
                continue
            if entry.get("resolved_at"):
                continue
            absent_since = parse_iso(entry.get("absent_since")) or now
            entry["absent_since"] = iso(absent_since)
            if (now - absent_since).total_seconds() < self.resolve_seconds:
                continue
            entry["resolved_at"] = now_iso
            if entry.get("level") == "red" and entry.get("notified_level") == "red":
                if not _muted(entry.get("muted_until"), now) and self._budget_ok(now):
                    self._notify_recovered(entry, now_iso)
                    self._remember_notify(now)
        self._prune(now)
        write_json_if_changed(self.state_path, self.state)
        active.sort(key=lambda item: (-LEVEL_ORDER.get(item["level"], 0), item["id"]))
        return active

    # --- 通知判定 -----------------------------------------------------
    def _should_notify(self, definition, previous, entry, now):
        """这条告警这次该不该发通知。

        - 第一次出现：确认期（confirm_seconds）过后发；immediate_codes 立即发
          ——"SMART 关键属性增加要立刻提醒"是硬约束。
        - 一直在：只有黄→红算升级，立即发；其余不重复发（每日汇总兜底）。
        - 恢复后又出现：renotify_seconds 内不发（抖动），超过才当新告警发。
        """
        level = definition["level"]
        if level not in RED_OR_YELLOW:
            return False
        if not previous:
            if definition["code"] in self.immediate_codes:
                return True
            since = parse_iso(entry.get("present_since")) or now
            return (now - since).total_seconds() >= self.confirm_seconds
        if definition["level"] == "red" and previous.get("notified_level") != "red":
            return True
        # 一直在但没通知过（例如上次被静音/被限额），补发一次
        if not previous.get("notified_level"):
            return True
        return False

    def _budget_ok(self, now):
        """每小时通知上限（0 = 不限）。"""
        if not self.max_per_hour:
            return True
        cutoff = now.timestamp() - 3600
        times = [item for item in self.state.get("notify_times") or []
                 if isinstance(item, (int, float)) and item >= cutoff]
        self.state["notify_times"] = times
        return len(times) < self.max_per_hour

    def _remember_notify(self, now):
        times = [item for item in self.state.get("notify_times") or []
                 if isinstance(item, (int, float)) and item >= now.timestamp() - 3600]
        times.append(now.timestamp())
        self.state["notify_times"] = times


    def ack(self, alert_id, hours):
        now = self.now_fn()
        until = now.timestamp() + int(hours) * 3600
        from datetime import datetime
        muted_until = iso(datetime.fromtimestamp(until, now.tzinfo))
        entry = self.state["alerts"].setdefault(alert_id, {})
        entry["muted_until"] = muted_until
        write_json_if_changed(self.state_path, self.state)
        return muted_until

    def digest(self, now=None):
        """把仍存在、没被静音的红色告警汇总发一条；没有就不发。"""
        now = now or self.now_fn()
        reds = []
        for entry in self.state["alerts"].values():
            if entry.get("resolved_at"):
                continue
            if entry.get("level") != "red":
                continue
            if _muted(entry.get("muted_until"), now):
                continue
            reds.append(entry)
        if not reds:
            return False
        body = "；".join(str(entry.get("title") or "") for entry in reds)
        self.notifier.send("每日汇总：%d 条红色告警仍在" % len(reds), body)
        return True

    def _notify_alert(self, definition, now_iso):
        title = "[%s] %s" % ("红" if definition["level"] == "red" else "黄",
                             definition["title"])
        body = definition.get("detail") or definition.get("advice")
        self.notifier.send(title, body)

    def _notify_recovered(self, entry, now_iso):
        self.notifier.send("[已恢复] %s" % (entry.get("title") or "告警"),
                           "之前这条红色告警现在已消失。")

    def _prune(self, now):
        cutoff = now.timestamp() - self.keep_days * 86400
        for alert_id in list(self.state["alerts"].keys()):
            entry = self.state["alerts"][alert_id]
            resolved = parse_iso(entry.get("resolved_at")) if entry.get("resolved_at") else None
            if resolved is not None and resolved.timestamp() < cutoff:
                del self.state["alerts"][alert_id]


def _muted(muted_until, now):
    dt = parse_iso(muted_until) if isinstance(muted_until, str) else muted_until
    if dt is None:
        return False
    try:
        return dt > now
    except TypeError:
        return False


def alert_state_path(paths):
    return os.path.join(paths.state_dir, "alerts_state.json")
