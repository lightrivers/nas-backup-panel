#!/usr/bin/env python3
"""backupctl：网盘备份调度器（NAS 宿主机 root 常驻）。

一期（phase=1）只读：采集状态、解析日志、扫描目录树、生成告警并用 DSM 通知；
**绝不启动打包或上传**。推进阶段见 README 与任务书里程碑。

用法：
  python3 backupctl.py --config /volume1/docker/backupctl/config.json
  python3 backupctl.py --config ... --once            # 跑一轮全部采集后退出（部署验证）
  python3 backupctl.py --config ... --once --skip-tree
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
import traceback
from datetime import timedelta

import bc_alerts
import bc_batches
import bc_collect
import bc_inc
import bc_jobs
import bc_notify
import bc_overview
import bc_requests
import bc_schedule
import bc_tree
import bc_versions
from bc_config import GIB, Config, ConfigError
from bc_notify import Notifier
from bc_runner import CommandRunner
from bc_util import (TZ, at_time, ensure_dir, human_bytes, iso, now as util_now,
                     parse_hhmm, parse_iso, read_json, redact_lines,
                     write_json_if_changed, write_status_json)

VERSION = "1.3.0"
REQUEST_INTERVAL = 10
LOG_INTERVAL = 30
LOG_TAIL_INTERVAL = 60
STORAGE_INTERVAL = 600
HEALTH_INTERVAL = 1800
# 按计划打包最多允许晚 2 小时（调度器重启/错过一次）；再晚就等明天，免得压到上传窗口。
PACK_LATE_LIMIT = timedelta(hours=2)
# 四期：增量估算（单独扫盘时）多久最多扫多久；和目录树扫描一致。
INC_SCAN_DEADLINE = 1800

COOKIE_ARGS = [
    "compose", "run", "--rm", "-T", "uploader", "python3", "/app/upload.py",
    "--staging", "/staging", "--remote", "quark:", "--root", "NAS备份",
    "--rclone-config", "/config/rclone/rclone.conf", "--dry-run",
]


class AgentPaths:
    def __init__(self, root):
        self.root = os.path.abspath(root)
        self.status_dir = os.path.join(self.root, "status")
        self.speed_dir = os.path.join(self.status_dir, "speed")
        self.state_dir = os.path.join(self.root, "state")
        self.requests_dir = os.path.join(self.root, "requests")
        self.done_dir = os.path.join(self.requests_dir, "done")
        self.backups_dir = os.path.join(self.root, "backups")
        self.agent_log = os.path.join(self.root, "agent.log")
        self.audit_log = os.path.join(self.root, "audit.jsonl")
        self.timers = os.path.join(self.state_dir, "timers.json")

    def ensure(self):
        for path in (self.root, self.status_dir, self.speed_dir, self.state_dir,
                     self.requests_dir, self.done_dir, self.backups_dir):
            ensure_dir(path)


class RotatingStderrHandler(logging.StreamHandler):
    """start.sh 把本进程的 stderr 重定向到 agent.log；这里自己轮转 ≤5MB × 3。"""

    def __init__(self, path, max_bytes=5 * 1024 * 1024, backups=2):
        super().__init__(sys.stderr)
        self.path = os.path.abspath(path)
        self.max_bytes = max_bytes
        self.backups = backups

    def emit(self, record):
        self._rotate()
        super().emit(record)

    def _rotate(self):
        try:
            st = os.stat(self.path)
        except OSError:
            return
        if st.st_size < self.max_bytes:
            return
        try:
            fd_st = os.fstat(2)
        except OSError:
            return
        if (fd_st.st_dev, fd_st.st_ino) != (st.st_dev, st.st_ino):
            return  # stderr 不是 agent.log（例如手动 --once），不去动别人的文件
        for index in range(self.backups - 1, 0, -1):
            src = "%s.%d" % (self.path, index)
            dst = "%s.%d" % (self.path, index + 1)
            if os.path.exists(src):
                try:
                    os.replace(src, dst)
                except OSError:
                    return
        try:
            os.replace(self.path, self.path + ".1")
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
            os.dup2(fd, 2)
            try:
                os.dup2(fd, 1)
            except OSError:
                pass
            os.close(fd)
        except OSError:
            pass


def setup_logging(paths):
    logger = logging.getLogger("backupctl")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    handler = RotatingStderrHandler(paths.agent_log)
    handler.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S"))
    logger.handlers = [handler]
    return logger


class NullNotifier:
    """--no-notify 用：不发 DSM 通知。"""

    def send(self, title, body=None):
        return True, None

    def flush_due(self, now=None):
        return True, None


class Agent:
    def __init__(self, cfg, runner, paths, logger, now_fn=util_now,
                 uptime_provider=None, notify=True, version=VERSION, smart_devices=None,
                 launcher=None):
        self.cfg = cfg
        self.runner = runner
        self.paths = paths
        self.logger = logger
        self.now_fn = now_fn
        self.version = version
        # 三期：开机时刻（窗口内重启补启动要用）；取不到就是 None。
        self._uptime_provider = uptime_provider or bc_collect._read_uptime
        self.boot_at = None
        try:
            _seconds, boot_text = self._uptime_provider()
            self.boot_at = parse_iso(boot_text) if boot_text else None
        except Exception:  # noqa: BLE001 - 读不到开机时间就当作未知
            self.boot_at = None
        # 三期的计划、进程状态和启动器（测试注入假 launcher，绝不真起进程）。
        self.schedule_store = bc_schedule.ScheduleStore(
            cfg, paths, logger=logger, now_fn=now_fn)
        # 任务锁归包装脚本 job_wrapper.sh；调度器只做非阻塞试探，不持有。
        self.lock_probe = bc_jobs.JobLockProbe(paths)
        self.jobs = bc_jobs.JobState(paths, logger=logger, now_fn=now_fn)
        self.launcher = launcher or bc_jobs.ProcessLauncher(logger=logger)
        self._probe_cache = {}          # service -> (monotonic, True/False/None)
        self._probe_alert_at = {}       # service -> monotonic（查询失败的告警节流）
        self.jobs_ops = bc_jobs.JobsOps(
            cfg, paths, runner, self.launcher, self.jobs, self.schedule_store,
            logger=logger, now_fn=now_fn, lock_probe=self.lock_probe, hooks={
                "running_services": self._running_services,
                "refresh_inputs": self._refresh_job_inputs,
                "on_schedule_changed": self._refresh_after_schedule_change,
                "current_upload_started_at": self._current_upload_started_at,
                "probe_service": self._probe_service,
                "container_id": self._container_id,
                "invalidate_probe": self._invalidate_probe,
            })
        self.collectors = bc_collect.Collectors(
            cfg, runner, paths, logger=logger, now_fn=now_fn,
            uptime_provider=self._uptime_provider, devices=smart_devices,
            annotate_runs=self._annotate_runs)
        notifier = Notifier(cfg, runner, os.path.join(paths.state_dir, "notify_state.json"),
                            queue_path=bc_notify.notify_queue_path(paths),
                            logger=logger, now_fn=now_fn) if notify else NullNotifier()
        self.notifier = notifier
        self.alert_engine = bc_alerts.AlertEngine(
            os.path.join(paths.state_dir, "alerts_state.json"), notifier,
            logger=logger, now_fn=now_fn,
            resolve_seconds=self._alert_number("resolve_seconds", 180),
            renotify_seconds=self._alert_number("renotify_seconds", 6 * 3600),
            max_per_hour=self._alert_number("max_per_hour", 6),
            confirm_seconds=self._alert_number("confirm_seconds", 0))
        self.m = {"cfg": cfg, "now": now_fn(), "version": version,
                  "agent_started_at": iso(now_fn()), "collect_errors": {}}
        self.data_lock = threading.RLock()
        self.stop_event = threading.Event()
        self._docker_error_logged_at = None
        self.tree_thread = None
        self.cookie_thread = None
        # 四期：增量估算线程 + 被拦下的日志节流（同一理由每小时最多一行）
        self.inc_thread = None
        self._inc_lock = threading.Lock()
        self._inc_log_at = {}
        # 增量判断限频：被全量队列挡住时可能持续几周，不能每 10 秒查一次 docker
        self._inc_check_at = None
        self._tree_callbacks = []
        self._tree_lock = threading.Lock()
        self.timers = read_json(paths.timers, {}) or {}
        self._next = {}
        # 二期：打包规则的校验/应用/回滚、共享挂载、不备份、跳过包。
        self.batches_ops = bc_batches.BatchesOps(
            cfg, paths, runner, logger=logger, now_fn=now_fn,
            running_services=self._running_services,
            pack_running=self._pack_running,
            on_batches_changed=self._refresh_after_batches_change,
            on_excluded_changed=self._refresh_after_excluded_change,
            on_skip_changed=self._refresh_after_skip_change,
            tree_scan=self.start_tree_scan)
        self.request_processor = bc_requests.RequestProcessor(
            cfg, paths, logger, hooks={
                "ack_alert": self._ack_alert,
                "test_notify": self._test_notify,
                "running_services": self._running_services,
                "submit_tree_scan": self.start_tree_scan,
                "submit_cookie_check": self.start_cookie_check,
                "batches_ops": self.batches_ops,
                "schedule_ops": self.jobs_ops,
            }, now_fn=now_fn)

    # --- 对外动作 -----------------------------------------------------
    def _running_services(self):
        """互斥判断前先刷新一次 docker ps，别拿一分钟前的状态拒绝/放行。"""
        try:
            self.refresh_docker()
        except Exception:  # noqa: BLE001 - 刷新失败就退回缓存
            self.logger.exception("刷新容器状态失败")
        return (self.m.get("docker") or {}).get("services") or {}

    def _pack_running(self):
        """打包是否在跑：docker ps 里的 packer，或 overview 判定的 running.kind=pack。"""
        services = self._running_services()
        if services.get("packer"):
            return True
        running = self.m.get("running") or {}
        return running.get("kind") == "pack"

    # --- 三期钩子（给 bc_jobs.JobsOps 用） -----------------------------
    def _refresh_job_inputs(self):
        """启动任务前刷新包状态：要拿最新的 outbox 和包状态做判断。"""
        self.refresh_packages()
        return {"packages": self.m.get("packages") or [],
                "outbox": self.m.get("outbox") or {}}

    def _refresh_after_schedule_change(self):
        with self.data_lock:
            self._collect("copies", self.refresh_copies)
            self._collect("overview", lambda: self.refresh_overview(notify=False))

    def _current_upload_started_at(self):
        """当前这次上传的 run 开始时刻；拿到的若是启动之前的段，返回 None（别把旧 run 标成 stopped）。

        第四轮：**只认开始时间 ≥ 本次 active 启动时刻的 run**（去掉 5 分钟容差）。
        日志段还没写出来/还停在上一次的段上时返回 None，`stop_upload` 会改用本次 active 的
        启动时刻去认领（`not_before`），结果关联到"它之后开始的第一条 run"。
        """
        running = self.m.get("running") or {}
        started_at = None
        if running.get("kind") == "upload" and running.get("started_at"):
            started_at = running["started_at"]
        else:
            segment = self.m.get("open_upload")
            if segment is not None:
                started_at = iso(segment.started)
        entry = self.jobs.active("upload")
        launch_at = parse_iso((entry or {}).get("at"))
        started = parse_iso(started_at)
        if started is not None and launch_at is not None and started < launch_at:
            return None
        return started_at

    def _annotate_runs(self, runs):
        """日志解析出的 run：补 source（agent/user），并应用卡住/停止的结果覆盖。"""
        try:
            self.jobs.annotate_runs(runs)
        except Exception:  # noqa: BLE001 - 标注失败不能影响状态生成
            self.logger.exception("标注 runs 的来源/结果失败")

    def _audit(self, action, status, message):
        """调度器自己发起的动作（按计划启动、卡住重试）也写一行 audit.jsonl。"""
        payload = {"at": iso(self.now_fn()), "action": action, "from_ip": None,
                   "status": status, "message": str(message)[:800]}
        try:
            ensure_dir(os.path.dirname(self.paths.audit_log))
            with open(self.paths.audit_log, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(payload, ensure_ascii=False) + "\n")
        except OSError:
            self.logger.exception("写 audit.jsonl 失败：%s", action)

    def _ack_alert(self, alert_id, hours):
        muted = self.alert_engine.ack(alert_id, hours)
        self.logger.info("告警 %s 静音到 %s", alert_id, muted)
        return muted

    def _test_notify(self):
        return self.notifier.send("测试通知", "这是一条来自备份调度器的测试通知。")

    def start_tree_scan(self, callback=None):
        with self._tree_lock:
            if callback is not None:
                self._tree_callbacks.append(callback)
            if self.tree_thread is not None and self.tree_thread.is_alive():
                self.logger.info("目录树扫描已在运行，本次请求排队等它结束")
                return False
            self.tree_thread = threading.Thread(
                target=self._tree_worker, name="tree-scan", daemon=True)
            self.tree_thread.start()
            return True

    def tree_running(self):
        return self.tree_thread is not None and self.tree_thread.is_alive()

    def start_cookie_check(self, callback=None):
        if self.cookie_thread is not None and self.cookie_thread.is_alive():
            if callback is not None:
                callback(False, "已有一个夸克登录预检在进行")
            return False
        self.cookie_thread = threading.Thread(
            target=self._cookie_worker, args=(callback,), name="cookie-check", daemon=True)
        self.cookie_thread.start()
        return True

    # --- 四期：月度增量 -------------------------------------------------
    def _inc_cfg(self, key, default=None):
        section = self.cfg.get("inc")
        if not isinstance(section, dict):
            return default
        return section.get(key, default)

    def _inc_late_hours(self):
        try:
            return float(self._inc_cfg("late_hours", 4) or 4)
        except (TypeError, ValueError):
            return 4.0

    def _inc_estimate_path(self):
        return os.path.join(self.paths.state_dir, bc_inc.ESTIMATE_FILE)

    def _inc_estimate(self):
        data = read_json(self._inc_estimate_path(), None)
        return data if isinstance(data, dict) else None

    def _save_inc_estimate(self, payload):
        write_json_if_changed(self._inc_estimate_path(), payload)

    def _inc_enabled(self, schedule):
        """增量总开关（config.inc.enabled）与计划里的 inc.enabled 都要开。"""
        if not bool(self._inc_cfg("enabled", True)):
            return False
        plan = (schedule or {}).get("inc") or {}
        return plan.get("enabled") is True

    def _log_inc_blocked(self, reason, now):
        """增量的"这次还打不了"原因：同一句话每小时最多记一行，免得刷满 agent.log。"""
        stamp = time.monotonic()
        last = self._inc_log_at.get(reason)
        if last is not None and stamp - last < 3600:
            return
        self._inc_log_at[reason] = stamp
        self.logger.info("按计划不打增量：%s", reason)

    def start_inc_scan(self, callback=None):
        """单独扫一遍共享估算增量（目录树扫描没跑/估算过期时的兜底）。

        放到后台线程，不阻塞主循环；同一时刻只允许一个。
        """
        with self._inc_lock:
            if self.inc_thread is not None and self.inc_thread.is_alive():
                return False
            self.inc_thread = threading.Thread(
                target=self._inc_scan_worker, args=(callback,),
                name="inc-scan", daemon=True)
            self.inc_thread.start()
            return True

    def inc_scan_running(self):
        return self.inc_thread is not None and self.inc_thread.is_alive()

    def _inc_scan_worker(self, callback=None):
        ok = False
        message = ""
        try:
            inc_since = bc_inc.read_inc_since(self.cfg.staging_state_dir)
            if inc_since is None:
                message = "packer.json 里没有 inc_since，不做增量估算"
                self.logger.warning(message)
            else:
                batches = read_json(os.path.join(self.cfg.packer_dir, "batches.json"), None)
                meta = (bc_collect._batches_meta(batches) if isinstance(batches, dict)
                        else {"mounted_shares": []})
                payload = bc_inc.scan(
                    self.cfg, meta["mounted_shares"], inc_since,
                    deadline_seconds=INC_SCAN_DEADLINE, now_fn=self.now_fn)
                self._save_inc_estimate(payload)
                ok = not payload.get("truncated")
                message = "增量估算%s：%d 个文件 %s（%s 秒）" % (
                    "完成" if ok else "中止（超时）", payload.get("files") or 0,
                    human_bytes(payload.get("bytes")), payload.get("scan_seconds"))
                self.logger.info(message)
        except Exception as exc:  # noqa: BLE001 - 估算失败不能影响主循环
            message = "增量估算失败：%s" % exc
            self.logger.error("增量估算失败：%s\n%s", exc, traceback.format_exc())
        with self.data_lock:
            self._collect("overview", lambda: self.refresh_overview(notify=True))
        if callback is not None:
            try:
                callback(ok, message)
            except Exception:  # noqa: BLE001
                self.logger.exception("增量估算回调出错")

    def _inc_context(self, now):
        """给 overview / 告警 / 启动判断用的增量现状（从现有状态算，不另写状态文件）。"""
        schedule = self.m.get("schedule") or {}
        plan = schedule.get("inc") or {}
        late = self._inc_late_hours()
        config_enabled = bool(self._inc_cfg("enabled", True))
        schedule_enabled = plan.get("enabled") is True
        active = bool(config_enabled and schedule_enabled
                      and self.cfg.phase >= 3 and self.cfg.scheduling_enabled)
        due = bc_inc.due_at(plan, now, late) if plan else None
        due_now = bool(plan and bc_inc.is_due(plan, now, late))
        inc_since = bc_inc.read_inc_since(self.cfg.staging_state_dir)
        estimate = self._inc_estimate()
        try:
            max_age = float(self._inc_cfg("estimate_max_age_hours", 24) or 24)
        except (TypeError, ValueError):
            max_age = 24.0
        fresh = bc_inc.estimate_fresh(estimate, inc_since, now, max_age)
        packages = self.m.get("packages") or []
        blocking = bc_inc.blocking_full_packages(packages)
        pending = bc_inc.pending_inc_packages(packages)
        uploaded = self.m.get("uploaded") or {}
        runs = self.m.get("runs") or []
        last = bc_inc.last_inc(packages, uploaded, runs)
        fallback_at = None
        if last is None:
            for item in packages:
                if item.get("kind") != "full" or item.get("state") != "uploaded":
                    continue
                at = item.get("uploaded_at")
                if at and (fallback_at is None or str(at) > str(fallback_at)):
                    fallback_at = at
        days = bc_inc.days_since_last(last, now, fallback_at)
        first = bc_inc.first_inc(uploaded)

        if not config_enabled:
            blocked = "config.inc.enabled 已关闭"
        elif not schedule_enabled:
            blocked = "计划里的增量已关闭"
        elif not active:
            blocked = "调度未启用（phase<3 或 scheduling_enabled=false）"
        elif due_now and blocking:
            blocked = "全量队列还没清空：%s" % "、".join(blocking[:4])
        elif due_now and pending:
            blocked = "增量包还在处理：%s" % "、".join(pending[:3])
        elif due_now and inc_since is None:
            blocked = "packer.json 里还没有 inc_since（一次全量都还没打成功）"
        elif due_now and not fresh:
            blocked = "增量估算还没做或已过期，正在/等待扫描"
        else:
            blocked = None

        estimate_payload = None
        if isinstance(estimate, dict):
            estimate_payload = {
                "bytes": estimate.get("bytes"),
                "files": estimate.get("files"),
                "at": estimate.get("generated_at"),
                "source": estimate.get("source"),
                "fresh": fresh,
                "truncated": bool(estimate.get("truncated")),
                "error": estimate.get("error"),
            }
        try:
            max_first = int(self._inc_cfg("max_first_gib", 300) or 300)
        except (TypeError, ValueError):
            max_first = 300
        try:
            backlog_days = int(self._inc_cfg("backlog_days", 35) or 35)
        except (TypeError, ValueError):
            backlog_days = 35
        return {
            "enabled": config_enabled,
            "schedule_enabled": schedule_enabled,
            "active": active,
            "day_of_month": plan.get("day_of_month", 1),
            "start": plan.get("start", "20:00"),
            "next_run_at": iso(due) if due is not None else None,
            "due_now": due_now,
            "inc_since_at": bc_inc.since_iso(inc_since),
            "estimate": estimate_payload,
            "estimate_fresh": fresh,
            "first": first,
            "last": last,
            "days_since_last": days,
            "full_queue_clear": not blocking,
            "blocking_packages": blocking,
            "pending_packages": pending,
            "blocked_reason": blocked,
            "max_first_gib": max_first,
            "backlog_days": backlog_days,
        }

    def _inc_check_due(self):
        """增量判断限频：每 5 分钟最多完整判断一次。

        到点之后可能被"全量队列还没清空"挡住几周，如果每 10 秒都查一次 docker
        （_job_busy 要 docker ps）会给 NAS 添无谓的负担。被挡住的代价最多是
        清空后再等 5 分钟，对月度任务没有影响。
        """
        stamp = time.monotonic()
        last = self._inc_check_at
        if last is not None and stamp - last < 300:
            return False
        self._inc_check_at = stamp
        return True

    def _maybe_start_inc(self, now, schedule):
        """按月打一次增量：全量队列清空之后，day_of_month 的 start 时刻。

        和打包共用包装进程的锁（kind=pack），所以不会和打包抢 packer 容器；
        尝试记录用 attempt_kind=inc、key=YYYY-MM（每月一次）。
        """
        if not self._inc_enabled(schedule):
            return False
        if not self._inc_check_due():
            return False
        plan = schedule.get("inc") or {}
        late = self._inc_late_hours()
        due = bc_inc.this_month_due(plan, now)
        if due is None or now < due:
            return False
        key = bc_inc.attempt_key(due)
        if self.jobs.attempt("inc").get("date") == key:
            return False
        if self.jobs.backoff_blocked("inc", now, key):
            return False
        if not bc_inc.is_due(plan, now, late):
            # 本月的时刻已经过了补打期限：只记日志（每小时最多一行），不写 jobs.json。
            # 这里往后只剩下几次小文件读取，不值得为它写状态（写失败还会拖累打包/上传）。
            self._log_inc_blocked(
                "已过增量时间（%s）%g 小时以上，本月不补" % (iso(due), late), now)
            return False
        if bc_schedule.window_for(now, schedule.get("upload") or {}):
            self._log_inc_blocked("已进入上传窗口，增量等窗口结束再打", now)
            return False
        if self._job_busy(("pack", "upload", "spotcheck")):
            return False
        # 包状态用主循环 60 秒刷一次的那份：这里被挡住时会每 10 秒看一次，
        # 不能每次都重扫 outbox（dir_size 很贵）。
        packages = self.m.get("packages") or []
        blocking = bc_inc.blocking_full_packages(packages)
        if blocking:
            self._log_inc_blocked(
                "全量队列还没清空（%s），增量等全量传完再打" % "、".join(blocking[:4]), now)
            return False
        pending = bc_inc.pending_inc_packages(packages)
        if pending:
            self._log_inc_blocked(
                "增量包还在处理（%s），这次先不打" % "、".join(pending[:3]), now)
            return False
        max_pending = int((schedule.get("pack") or {}).get("max_pending", 2))
        outbox_pending = len(self.m.get("outbox") or {})
        if outbox_pending >= max_pending:
            self._log_inc_blocked(
                "outbox 已有 %d 个待传包，等上传清掉再打增量" % outbox_pending, now)
            return False
        inc_since = bc_inc.read_inc_since(self.cfg.staging_state_dir)
        if inc_since is None:
            self._log_inc_blocked(
                "packer.json 里没有 inc_since（还没有成功打过全量），不打增量", now)
            return False
        estimate = self._inc_estimate()
        try:
            max_age = float(self._inc_cfg("estimate_max_age_hours", 24) or 24)
        except (TypeError, ValueError):
            max_age = 24.0
        if not bc_inc.estimate_fresh(estimate, inc_since, now, max_age):
            started = self.start_inc_scan(None)
            self._log_inc_blocked(
                "增量估算%s，%s" % (
                    "还没做" if estimate is None else "已过期",
                    "正在扫描（扫完自动继续）" if started else "等上一次扫描结束"), now)
            return False
        est_bytes = int(estimate.get("bytes") or 0)
        if est_bytes <= 0:
            self._mark_attempt(
                "inc", key,
                "自 %s 起没有新文件，本月不打增量"
                % (estimate.get("inc_since_at") or "上次增量"), now)
            self.logger.info("按计划不打增量：自 inc_since 起没有新文件")
            return False
        first = bc_inc.first_inc(self.m.get("uploaded") or {})
        try:
            max_first = int(self._inc_cfg("max_first_gib", 300) or 300)
        except (TypeError, ValueError):
            max_first = 300
        if first and est_bytes > max_first * GIB:
            self._mark_attempt(
                "inc", key,
                "第一次增量预估 %s，超过 %d GiB，没有自动打包（等人决定）"
                % (human_bytes(est_bytes), max_first), now)
            self.logger.warning(
                "第一次增量预估 %s，超过 %d GiB，按约定不自动打包，等待人工确认",
                human_bytes(est_bytes), max_first)
            return False
        need = int(est_bytes * 1.15)
        avail = ((self.m.get("storage") or {}).get("volume") or {}).get("avail")
        if isinstance(avail, int) and need > avail:
            self._log_inc_blocked(
                "增量预估需要 %s，磁盘只剩 %s，等空间够了再打"
                % (human_bytes(need), human_bytes(avail)), now)
            return False
        expected = "inc-" + due.astimezone(TZ).strftime("%Y%m")
        result = self.jobs_ops.launch_inc(source="agent", now=now, commit={
            "key": key,
            "attempt_kind": "inc",
            "attempt": {"key": key,
                        "reason": "已启动增量（预估 %s）" % human_bytes(est_bytes)},
            "audit": {"action": "run_inc",
                      "message": "按计划开始打增量 %s（预估 %s）"
                                 % (expected, human_bytes(est_bytes))},
        })
        if not result["ok"]:
            self._mark_attempt("inc", key, "启动失败：%s" % result["error"], now)
            self.logger.error("按计划启动增量失败：%s", result["error"])
            return False
        self.logger.info("按计划开始打增量（预估 %s，包名由 pack.py 定为 %s 或其后缀）",
                         human_bytes(est_bytes), expected)
        return True

    # --- 工作线程 -----------------------------------------------------
    def _tree_worker(self):
        ok = True
        message = ""
        try:
            payload, stats = self._perform_tree_scan()
            with self.data_lock:
                self.m["tree"] = payload
                self.m["tree_stats"] = stats
                self.m["tree_timeout_at"] = None
                self.m.setdefault("collect_errors", {}).pop("tree", None)
                self._clear_tree_timeout()
                self.refresh_packages()
                self.refresh_storage()
                self.refresh_overview(notify=True)
            message = "扫描完成：%d 个共享，用时 %d 秒" % (
                len(payload.get("shares") or []), payload.get("scan_seconds") or 0)
            self.logger.info(message)
        except bc_tree.TreeScanTimeout as exc:
            ok = False
            message = str(exc)
            with self.data_lock:
                self.m.setdefault("collect_errors", {})["tree"] = message[:200]
                self._record_tree_timeout()
                self.refresh_overview(notify=True)
            self.logger.warning(message)
        except Exception as exc:  # noqa: BLE001 - 扫描失败不能让主循环退出
            ok = False
            message = "扫描失败：%s" % exc
            self.logger.error("目录树扫描失败：%s\n%s", exc, traceback.format_exc())
            with self.data_lock:
                self.m.setdefault("collect_errors", {})["tree"] = message[:200]
                self.refresh_overview(notify=True)
        with self._tree_lock:
            callbacks, self._tree_callbacks = self._tree_callbacks, []
        for callback in callbacks:
            try:
                callback(ok, message)
            except Exception:  # noqa: BLE001
                self.logger.exception("树扫描回调出错")

    def _perform_tree_scan(self):
        batches = read_json(os.path.join(self.cfg.packer_dir, "batches.json"), None)
        meta = bc_collect._batches_meta(batches) if batches else {"order": [], "entries": {},
                                                                  "mounted_shares": []}
        entries = []
        for name in meta["order"]:
            for entry in meta["entries"].get(name) or []:
                entries.append({"package": name, "entry": entry})
        uploaded_names = set()
        uploaded_path = os.path.join(self.cfg.staging_state_dir, "uploaded.jsonl")
        try:
            with open(uploaded_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        item = json.loads(line)
                    except ValueError:
                        continue
                    if item.get("package"):
                        uploaded_names.add(item["package"])
        except OSError:
            pass
        excluded = self._excluded_paths()
        # 四期：目录树本来就要 stat 每个文件，顺手累加"自 inc_since 以来的变化"，
        # 给 20:00 的增量做空间/大小判断，不额外扫盘。
        inc_since = bc_inc.read_inc_since(self.cfg.staging_state_dir)
        estimator = (bc_inc.Estimator(inc_since, meta["mounted_shares"])
                     if inc_since is not None else None)
        scanner = bc_tree.TreeScanner(
            self.cfg, entries, uploaded_names, meta["mounted_shares"], excluded,
            now_fn=self.now_fn, runner=self.runner, logger=self.logger,
            inc_estimator=estimator)
        result, stats = scanner.scan()
        if estimator is not None:
            self._save_inc_estimate(estimator.payload(
                "tree", seconds=result.get("scan_seconds"), now=self.now_fn()))
        write_status_json(os.path.join(self.paths.status_dir, "tree.json"), result)
        # 条目（含文件）的精确大小存一份内部状态，重启后没重扫也能估算包大小
        entry_sizes = scanner.entry_stats()
        payload = {
            "generated_at": iso(self.now_fn()),
            "entries": {path: [value[0], value[1]]
                        for path, value in entry_sizes.items()},
        }
        write_json_if_changed(os.path.join(self.paths.state_dir, "entry_stats.json"),
                              payload)
        return result, stats

    def _record_tree_timeout(self):
        payload = {"at": iso(self.now_fn())}
        write_json_if_changed(os.path.join(self.paths.state_dir, "tree_timeout.json"), payload)
        self.m["tree_timeout_at"] = payload["at"]

    def _clear_tree_timeout(self):
        path = os.path.join(self.paths.state_dir, "tree_timeout.json")
        try:
            if os.path.exists(path):
                os.remove(path)
        except OSError:
            pass

    def _cookie_worker(self, callback):
        ok = False
        message = ""
        detail = ""
        try:
            result = self.runner.run(
                [self.cfg.docker_bin()] + COOKIE_ARGS,
                cwd=self.cfg.nasbackup_dir, timeout=900)
            text = result.text()
            reachable = "remote root reachable" in text
            ok = result.ok and reachable
            if ok:
                line = [item for item in text.splitlines() if "remote root reachable" in item]
                detail = line[0].strip() if line else "remote root reachable"
                message = "预检通过：%s" % detail
            else:
                if result.timed_out:
                    detail = "命令超时"
                else:
                    detail = (result.err or text).strip().splitlines()[-1] if (result.err or text).strip() else "退出码 %d" % result.rc
                if not reachable:
                    detail = "输出里没有 remote root reachable：%s" % detail
                message = "预检失败：%s" % detail
            self.logger.info("夸克登录预检：%s", "通过" if ok else message)
        except Exception as exc:  # noqa: BLE001
            detail = str(exc)
            message = "预检失败：%s" % exc
            self.logger.error("夸克登录预检出错：%s\n%s", exc, traceback.format_exc())
        payload = {"at": iso(self.now_fn()), "ok": ok,
                   "detail": _safe_detail(detail)}
        write_json_if_changed(os.path.join(self.paths.state_dir, "cookie_check.json"), payload)
        with self.data_lock:
            self.m["cookie_check"] = payload
            self.refresh_overview(notify=True)
        if callback is not None:
            try:
                callback(ok, message)
            except Exception:  # noqa: BLE001
                self.logger.exception("预检回调出错")

    # --- 采集刷新 -----------------------------------------------------
    def refresh_docker(self):
        """docker ps/stats：失败时沿用上一次的视图（见 bc_collect.collect_docker）。

        11-26 夜里 docker 采集超时两次，旧实现会把 services 清空 → running 变 None →
        上传卡住告警"消失"再"出现"，每次都算新告警，重复通知。同样的错误 10 分钟
        只记一行日志，免得把 agent.log 刷满。
        """
        previous = self.m.get("docker") or {}
        data = self.collectors.collect_docker(previous=previous)
        self.m["docker"] = data
        if data.get("error"):
            now = self.now_fn()
            last = self._docker_error_logged_at
            if last is None or (now - last).total_seconds() >= 600:
                self.logger.warning("docker 采集失败：%s（沿用上一次的容器状态）",
                                    data["error"])
                self._docker_error_logged_at = now
        if data.get("stats_error") and not previous.get("stats_error"):
            self.logger.info("docker stats 失败：%s（内存沿用上一次的值）",
                             data["stats_error"])

    def refresh_runs(self):
        data = self.collectors.collect_runs()
        self.m["runs"] = data["runs"]
        self.m["open_upload"] = data["open_upload"]
        self.m["open_pack"] = data["open_pack"]

    def _excluded_paths(self):
        data = read_json(os.path.join(self.paths.state_dir, "excluded.json"), None)
        if isinstance(data, list):
            return [str(item) for item in data]
        if isinstance(data, dict) and isinstance(data.get("paths"), list):
            return [str(item) for item in data["paths"]]
        return []

    def _status_alerts(self):
        data = read_json(os.path.join(self.cfg.staging_state_dir, "status.json"), None)
        if isinstance(data, dict) and isinstance(data.get("alerts"), list):
            return data["alerts"]
        return []

    def _tree_timeout_at(self):
        data = read_json(os.path.join(self.paths.state_dir, "tree_timeout.json"), None)
        if isinstance(data, dict):
            return data.get("at")
        return None

    def _cookie_state(self):
        data = read_json(os.path.join(self.paths.state_dir, "cookie_check.json"), None)
        if isinstance(data, dict):
            return data
        return {"at": None, "ok": None, "detail": None}

    def _tree_from_disk(self):
        data = read_json(os.path.join(self.paths.status_dir, "tree.json"), None)
        if isinstance(data, dict) and isinstance(data.get("shares"), list):
            flat = bc_tree.flatten_stats(data)
            # 文件条目不在树里，用上次扫描存的精确大小补上
            saved = read_json(os.path.join(self.paths.state_dir, "entry_stats.json"), None)
            if isinstance(saved, dict) and isinstance(saved.get("entries"), dict):
                for path, value in saved["entries"].items():
                    if not isinstance(value, list) or len(value) != 2:
                        continue
                    try:
                        flat[str(path)] = (int(value[0]), int(value[1]))
                    except (TypeError, ValueError):
                        continue
            return data, flat
        return None, {}

    def refresh_packages(self):
        if "runs" not in self.m:
            self.refresh_runs()
        docker = self.m.get("docker") or {}
        info = self.collectors.collect_packages(
            self.m.get("runs") or [], docker,
            open_upload=self.m.get("open_upload"),
            open_pack=self.m.get("open_pack"),
            tree_stats=self.m.get("tree_stats") or {})
        self.m["packages"] = info["packages"]
        self.m["batches"] = info["batches"]
        self.m["batches_meta"] = info["batches_meta"]
        self.m["uploaded"] = info["uploaded"]
        self.m["outbox"] = info["outbox"]
        self.m["skipped"] = info["skipped"]

    def refresh_storage(self):
        if "packages" not in self.m:
            self.refresh_packages()
        info = {"packages": self.m.get("packages") or [],
                "outbox": {name: {"bytes": item.get("bytes", 0), "files": item.get("files")}
                           for name, item in (self.m.get("outbox") or {}).items()}}
        self.m["storage"] = self.collectors.collect_storage(info)

    def refresh_health(self, force_smart=False, smart_due=False):
        if "runs" not in self.m:
            self.refresh_runs()
        if "docker" not in self.m:
            self.refresh_docker()
        self.m["health"] = self.collectors.collect_health(
            self.m.get("runs") or [], self.m.get("docker") or {},
            force_smart=force_smart, smart_due=smart_due)
        self.m["cookie_check"] = (self.m["health"].get("cookie_check")
                                  or self._cookie_state())

    def refresh_copies(self):
        self.m["schedule"] = self.collectors.collect_schedule()
        copies = self.collectors.collect_batches_copies()
        self.m["batches"] = copies["batches"]
        self.m["batches_versions"] = copies["versions"]

    # 二期动作改完文件后立即刷新的状态（目录树重扫由 BatchesOps 的 tree_scan 钩子负责）
    def _refresh_after_batches_change(self):
        with self.data_lock:
            self._collect("copies", self.refresh_copies)
            self._collect("packages", self.refresh_packages)
            self._collect("storage", self.refresh_storage)
            self._collect("overview", lambda: self.refresh_overview(notify=True))

    def _refresh_after_excluded_change(self):
        with self.data_lock:
            self._collect("packages", self.refresh_packages)
            self._collect("overview", lambda: self.refresh_overview(notify=True))

    def _refresh_after_skip_change(self):
        with self.data_lock:
            self._collect("packages", self.refresh_packages)
            self._collect("storage", self.refresh_storage)
            self._collect("overview", lambda: self.refresh_overview(notify=True))

    def ensure_batches_versions(self):
        """首次启动存初始版本；导入 NAS 上的 .bak-20261123（都只做一次）。"""
        return bc_versions.BatchesVersions(
            self.cfg, self.paths, logger=self.logger, now_fn=self.now_fn).ensure()

    def refresh_log_tail(self):
        self.collectors.collect_log_tail()

    def _ensure_inputs(self):
        self.m.setdefault("cfg", self.cfg)
        self.m["excluded_paths"] = self._excluded_paths()
        self.m["status_alerts"] = self._status_alerts()
        self.m["tree_timeout_at"] = self._tree_timeout_at()
        self.m.setdefault("cookie_check", self._cookie_state())
        # 卡住自动重试的进度（告警文案要看）：count = 本窗口已重试次数。
        self.m["stuck_retry"] = self._stuck_retry_payload()
        if not self.m.get("tree") or not self.m.get("tree_stats"):
            tree, flat = self._tree_from_disk()
            if tree is not None:
                self.m["tree"] = tree
                self.m["tree_stats"] = flat

    def _stuck_retry_payload(self):
        """给告警文案用：当前这次上传（本窗口）已经自动重试过几次。"""
        limit = int(self.cfg.get("stuck_auto_retry", 1) or 0)
        count = 0
        try:
            now = self.now_fn()
            schedule = self.schedule_store.load()
            window = bc_schedule.window_for(
                now, (schedule or {}).get("upload") or {})
            key = window["date"] if window else None
            if key is None:
                running = self.m.get("running") or {}
                if running.get("kind") == "upload":
                    key = running.get("started_at")
                segment = self.m.get("open_upload")
                if key is None and segment is not None:
                    key = iso(segment.started)
            if key:
                count = self.jobs.stuck_count(key)
        except Exception:  # noqa: BLE001 - 只影响告警措辞，失败当 0
            count = 0
        return {"count": count, "limit": limit}

    def refresh_overview(self, notify=True):
        self._ensure_inputs()
        self.m["now"] = self.now_fn()
        self.m["running"] = bc_overview.compute_running(self.m)
        # 四期：月度增量的现状（下次时间、预估、被什么挡住）
        self.m["inc"] = self._inc_context(self.m["now"])
        defs = bc_alerts.build_alert_defs(self.m)
        if notify:
            self.m["alerts"] = self.alert_engine.evaluate(defs, self.m["now"])
        else:
            # 只渲染，不改告警状态（--no-notify 验证用；避免把"已通知"记成真）
            self.m["alerts"] = _render_alerts(self.alert_engine, defs, self.m["now"])
        self._sync_health_extras()
        overview = bc_overview.build_overview(self.m)
        path = os.path.join(self.paths.status_dir, "overview.json")
        write_json_if_changed(path, overview)
        self.m["overview"] = overview
        self._schedule_after_overview()

    def _schedule_after_overview(self):
        running = self.m.get("running")
        self._next["overview"] = time.monotonic() + (20 if running else 60)

    def _alert_number(self, key, default):
        """config.alerts.<key>（11-26 新增，可选）：告警去重/节流参数。"""
        section = self.cfg.get("alerts") if hasattr(self.cfg, "get") else None
        if not isinstance(section, dict):
            return default
        value = section.get(key, default)
        if isinstance(value, bool):
            return default
        try:
            return max(0, int(value))
        except (TypeError, ValueError):
            return default

    def _sync_health_extras(self):
        """通知/预检状态是 overview 刷新时才变的，顺手更新 health.json 的两块。"""
        health = self.m.get("health")
        if not isinstance(health, dict):
            return
        notify_state = read_json(os.path.join(self.paths.state_dir, "notify_state.json"), {}) or {}
        cookie = self._cookie_state()
        health["dsm_notify"] = {"last_sent_at": notify_state.get("last_sent_at"),
                                "last_error": notify_state.get("last_error"),
                                # 附加字段（11-26）：队列有没有被 DSM 任务 20 消费
                                "queue_bytes": int(notify_state.get("last_queue_bytes") or 0),
                                "unconsumed_count": int(notify_state.get("unconsumed_count") or 0),
                                "unconsumed_since": notify_state.get("unconsumed_since")}
        health["cookie_check"] = {"at": cookie.get("at"), "ok": cookie.get("ok"),
                                  "detail": cookie.get("detail")}
        write_status_json(os.path.join(self.paths.status_dir, "health.json"), health)

    # --- 定时动作 -----------------------------------------------------
    def timed_actions(self, now):
        today = now.strftime("%Y%m%d")
        changed = False
        hour, minute = self.cfg.time_hm("tree_scan")
        if now >= at_time(now, hour, minute) and self.timers.get("tree_scan") != today:
            if self.tree_running():
                self.logger.info("到点扫描，但已经有一次在跑，算今天已扫")
            else:
                self.logger.info("开始每日目录树扫描（%02d:%02d 定时或补跑）", hour, minute)
                self.start_tree_scan(None)
            self.timers["tree_scan"] = today
            changed = True
        hour, minute = self.cfg.time_hm("cookie_check")
        if now >= at_time(now, hour, minute) and self.timers.get("cookie_check") != today:
            self._collect("docker", self.refresh_docker)  # 互斥判断要用最新状态
            if self._services_busy():
                if self._cookie_retry_due(now):
                    self.logger.info("到点预检，但有任务在跑，10 分钟后再试")
                    self._next["cookie_retry"] = time.monotonic() + 600
            elif self.cookie_thread is None or not self.cookie_thread.is_alive():
                self.logger.info("开始夸克登录预检（%02d:%02d 定时或补跑）", hour, minute)
                self.start_cookie_check(None)
                self.timers["cookie_check"] = today
                changed = True
        hour, minute = self.cfg.time_hm("smart_check")
        if now >= at_time(now, hour, minute) and self.timers.get("smart_check") != today:
            self.logger.info("开始每日 SMART 检查（%02d:%02d）", hour, minute)
            self.refresh_health(force_smart=True)
            self.timers["smart_check"] = today
            changed = True
        hour, minute = self.cfg.time_hm("daily_digest")
        if now >= at_time(now, hour, minute) and self.timers.get("digest") != today:
            self.logger.info("每日告警汇总（%02d:%02d）", hour, minute)
            try:
                self.alert_engine.digest(now)
            except Exception:  # noqa: BLE001
                self.logger.exception("发送每日汇总失败")
            self.timers["digest"] = today
            changed = True
        if changed:
            write_json_if_changed(self.paths.timers, self.timers)

    def _services_busy(self):
        services = (self.m.get("docker") or {}).get("services") or {}
        return any(services.get(name) for name in ("uploader", "packer", "spotcheck"))

    def _cookie_retry_due(self, now):
        return time.monotonic() >= self._next.get("cookie_retry", 0)

    # --- 调度执行（三期：按 schedule.json 启动打包/上传） ---------------
    def maybe_start_jobs(self, now):
        """按计划启动打包/上传；返回本轮启动的动作名列表。

        第一道硬闸：`phase < 3` 或 `scheduling_enabled=false` 时绝不启动。
        （第二道在 bc_jobs.JobsOps 的手动动作里。）任何异常只记日志，不影响主循环。

        顺序很重要（M3 第二轮修复）：**先回收子进程、核对 active**，再看计划。
        `schedule.json` 损坏/被移走只影响"是否按计划启动"，不影响回收和状态刷新；
        互斥看 wrapper 的锁和快速 docker ps，不看计划。
        """
        started = []
        try:
            self._reap_jobs(now)
        except Exception:  # noqa: BLE001 - 回收失败也不能影响主循环
            self.logger.exception("回收任务包装进程时出错")
        if self.cfg.phase < 3 or not self.cfg.scheduling_enabled:
            return started
        try:
            schedule = self.schedule_store.load()
        except Exception:  # noqa: BLE001 - 读计划出错也不能影响主循环
            self.logger.exception("读取 schedule.json 失败")
            return started
        if schedule is None:
            # 文件不存在/不合法：宁可不跑，也不拿默认值乱启动（手动动作仍可用）。
            return started
        try:
            self.jobs.prune(now)
            paused, _reason = bc_schedule.paused(schedule, now)
            if not paused:
                # 旧窗口留下的退避/待重试先按它自己的窗口结算，别封掉当前窗口（第四轮）。
                self._settle_stale_state(now, schedule)
                if self.jobs.pending_confirm() is not None:
                    # 上一趟已经 Popen、还没确认启动（wrapper 刚起）：等下一轮回收确认，
                    # 别在确认前叠加第二次启动。
                    return started
                # 暂停时不自动停止/重试：用户暂停了计划，就让当前任务自然结束。
                if self.jobs.pending_retry() is None:
                    self._handle_stuck(now, schedule)
                self._handle_pending_retry(now, schedule)
                if self.jobs.pending_retry() is None:
                    # 四期：增量优先（每月一次，和包装进程共用 pack 锁/容器）。
                    try:
                        inc_started = self._maybe_start_inc(now, schedule)
                    except Exception:  # noqa: BLE001 - 增量出错不能挡住打包/上传
                        self.logger.exception("按计划启动增量时出错")
                        inc_started = False
                    if inc_started:
                        started.append("inc")
                    if self.jobs.pending_confirm() is None:
                        if self._maybe_catchup_upload(now, schedule):
                            started.append("upload:catchup")
                        else:
                            if not inc_started and self._maybe_start_pack(now, schedule):
                                started.append("pack")
                            if self._maybe_start_upload(now, schedule):
                                started.append("upload")
            self.jobs.save()
        except Exception:  # noqa: BLE001 - 调度出错不能让主循环退出
            self.logger.exception("按计划启动任务时出错")
        return started

    @staticmethod
    def _wrapper_code_reason(code):
        if code == bc_jobs.WRAPPER_YIELD_CODE:
            return "让位：已有同类任务/容器正在启动或运行"
        if code == bc_jobs.WRAPPER_UNSURE_CODE:
            return "不确定：docker 查询失败/没有 timeout/flock 故障"
        return "退出码 %s" % code

    def _reap_jobs(self, now):
        """回收已退出的包装进程，并确认"这一趟到底启动了没有"（M3 第四轮：只认启动标记）。

        - wrapper 写的 `state/<kind>.started` 里 token 与 `pending_confirm` 的 token 一致
          → 已启动，这时才提交 attempt/catchup/重试计次/来源记录；
        - wrapper 已退出且标记不匹配 → 没启动（不管退出码是 200、201、其他还是拿不到），
          撤销这趟并退避；退出码只用于日志和告警文案；
        - wrapper 还活着且标记不匹配 → 继续等，不做任何提交。
        退出码统一走 `Popen.poll()`（`reap_all`），不会因为身份读取先碰到僵尸而丢掉。
        """
        before = dict(self.jobs.state.get("active") or {})
        try:  # 清理 3 天前的按令牌命名的启动标记（当前待确认那份保留）
            pending_now = self.jobs.pending_confirm() or {}
            self.jobs.prune_started_markers(keep_tokens=[pending_now.get("token")])
        except Exception:  # noqa: BLE001 - 清理失败不影响调度
            self.logger.exception("清理启动标记失败")
        for pid, code in self.launcher.reap_all():
            cleared = self.jobs.clear_active_by_pid(pid)
            outcome = self._resolve_confirm(now, pid=pid, code=code)
            level = "info" if code == 0 else "warning"
            getattr(self.logger, level)(
                "任务包装进程 pid %s 已退出（退出码 %s）%s", pid, code,
                "；清掉 active：%s" % "、".join(cleared) if cleared else "")
            if outcome == "not_started":
                self.logger.warning(
                    "任务包装进程退出码 %s（%s），启动标记里没有这次的令牌，本次没有启动任务",
                    code, self._wrapper_code_reason(code))
            self._audit("job_exit", "done" if code == 0 else "failed",
                        "任务包装进程 pid %s 退出（%s）" % (pid, code))
        self._resolve_confirm(now)      # 还在跑的：只看启动标记，不看锁/容器
        for kind in ("pack", "upload"):
            self.jobs.active_reason(kind, self.launcher, now)
        if (self.jobs.state.get("active") or {}) != before:
            # 计划坏了也要落盘（回收/判活不依赖 schedule.json）
            self.jobs.save()

    # --- 启动确认（评审第四轮必改 1/3：启动令牌 + 已启动标记） -----------
    def _resolve_confirm(self, now, pid=None, code=None):
        """确认（或撤销）`pending_confirm` 那一趟；返回 confirmed/not_started/None。

        只有一条规则：`state/<kind>.started` 里的 token == `pending_confirm` 的 token
        → 已启动。锁被占、容器出现、退出码都不能用来推断"启动了没有"。
        """
        pending = self.jobs.pending_confirm()
        if pending is None:
            return None
        if pid is not None and pending.get("pid") != pid:
            return None
        if self._started_by_this_launch(pending):
            self._commit_confirm(pending, now, "启动标记里的令牌匹配")
            return "confirmed"
        if pid is not None:
            # wrapper 已退出而标记不匹配：没启动。退出码只用来写原因（200/201/其他/拿不到）
            self._launch_not_started(pending, now, code=code)
            return "not_started"
        if self._confirm_pid_alive(pending):
            # 还在跑（预检还没做完）：继续等，不做任何提交
            return None
        # 进程刚退出、标记可能刚好在两次读之间写出来：判定前再确认一次，别把"标记晚一步"
        # 当成本次没启动（评审第四轮必改 3 的交错场景）。
        if self._started_by_this_launch(pending):
            self._commit_confirm(pending, now, "启动标记里的令牌匹配")
            return "confirmed"
        self._launch_not_started(
            pending, now, code=None,
            reason="包装进程已不在，启动标记里没有这次的令牌")
        return "not_started"

    def _started_by_this_launch(self, pending):
        """启动标记里的 token（和 wrapper pid）是不是这一次的。"""
        token = pending.get("token") or ""
        if not token:
            return False           # 没有令牌（旧记录/兜底写的空令牌）一律不算
        try:
            marker = self.jobs.started_marker(pending.get("kind"), token)
        except Exception:  # noqa: BLE001 - 读标记失败按"没看到"处理，下一轮再看
            self.logger.exception("读取启动标记失败")
            return False
        if not marker or (marker.get("token") or "") != token:
            return False
        marker_pid = marker.get("pid")
        want_pid = pending.get("pid")
        if marker_pid and want_pid is not None and str(marker_pid) != str(want_pid):
            return False
        return True

    def _confirm_pid_alive(self, pending):
        pid = pending.get("pid")
        if pid is None:
            return False
        try:
            return bool(self.launcher.alive(pid, pending.get("identity")))
        except Exception:  # noqa: BLE001 - 判断不了就按还在跑处理，别急着撤销
            self.logger.exception("判断包装进程是否存活失败")
            return True

    def _kind_label(self, kind):
        return {"pack": "打包", "upload": "上传", "inc": "增量"}.get(kind, "任务")

    def _commit_confirm(self, pending, now, why):
        """确认启动了：这时才提交 attempt/catchup/重试计次/来源记录/audit。

        四期：`attempt_kind` 让"增量"用 pack 的包装进程启动、但按 inc 记账（每月的 key）。
        """
        kind = pending.get("kind")
        attempt_kind = pending.get("attempt_kind") or kind
        self.jobs.remove_started_marker_token(kind, pending.get("token"))
        label = self._kind_label(attempt_kind)
        at = parse_iso(pending.get("at")) or now
        current = self._current_key(attempt_kind, now)
        self.jobs.add_launch(kind, pending.get("source") or "agent", at)
        attempt = pending.get("attempt") or {}
        if attempt.get("key"):
            self._record_attempt(attempt_kind, attempt["key"], attempt.get("reason"),
                                 now, current)
        catchup = pending.get("catchup") or {}
        if catchup.get("key") and catchup["key"] == current:
            self.jobs.mark_catchup(catchup["key"],
                                   catchup.get("reason") or "已补启动", now)
        stuck = pending.get("stuck") or {}
        count = None
        if stuck.get("key"):
            count = self.jobs.bump_stuck(stuck["key"], now)
            if stuck.get("started_at"):
                self.jobs.add_override(
                    "upload", stuck["started_at"], "stuck_retry",
                    stuck.get("detail") or "上传卡住，调度器已自动停止并重试一次", now)
            self.jobs.clear_pending_retry()
        self.jobs.clear_pending_confirm()
        self.jobs.clear_backoff(attempt_kind)
        self.jobs.save()
        audit = pending.get("audit") or {}
        if audit.get("action"):
            message = audit.get("message") or ""
            if pending.get("pid") is not None:
                message = "%s，pid %s" % (message, pending.get("pid"))
            self._audit(audit["action"], "done", message)
        self.logger.info("已确认%s启动（%s，pid %s）", label, why, pending.get("pid"))
        if count:
            self.logger.warning("卡住重试已启动（第 %d 次，pid %s）", count,
                                pending.get("pid"))
        return True

    # --- 窗口 key（评审第四轮必改 2：按窗口隔离重试状态） -----------------
    def _load_schedule(self):
        try:
            return self.schedule_store.load() or {}
        except Exception:  # noqa: BLE001 - 计划坏了按"没有窗口"处理
            self.logger.exception("读取 schedule.json 失败")
            return {}

    def _current_key(self, kind, now, schedule=None):
        """当前窗口 key：上传 = 所在窗口的开始日期；打包 = 今天的日期；增量 = 本月。"""
        if kind == "inc":
            return bc_inc.month_key(now)
        if kind == "upload":
            schedule = self._load_schedule() if schedule is None else schedule
            try:
                window = bc_schedule.window_for(now, (schedule or {}).get("upload") or {})
            except Exception:  # noqa: BLE001
                window = None
            if window is not None:
                return window["date"]
        return now.astimezone(TZ).strftime("%Y-%m-%d")

    def _record_attempt(self, kind, key, reason, now, current=None):
        """给某个窗口记一条 attempt；绝不覆盖"当前窗口已有记录"（旧窗口只按自己的结算）。"""
        if current is None:
            current = self._current_key(kind, now)
        existing = self.jobs.attempt(kind).get("date")
        if key != current and existing == current:
            self.logger.info(
                "%s 的旧窗口记录（%s）要记 attempt，但当前窗口（%s）已有记录，保留当前记录",
                "打包" if kind == "pack" else "上传", key, current)
            return False
        self.jobs.mark_attempt(kind, key, reason, now)
        return True

    def _settle_stale_state(self, now, schedule):
        """旧窗口留下的退避/待重试：只按它自己的窗口结算，清掉后当前窗口全新处理。

        评审第四轮必改 2：上一晚的 `backoff.tries`、上一晚的 `pending_retry` 都不能
        封掉今晚（不阻止启动、不对当前窗口 `mark_catchup` 或记 attempt）。
        """
        changed = False
        for kind in ("pack", "upload", "inc"):
            key = self._current_key(kind, now, schedule)
            entry = self.jobs.launch_backoff(kind)
            if entry is None or not entry.get("key") or entry["key"] == key:
                continue
            old = entry["key"]
            label = self._kind_label(kind)
            text = ("上一次任务的退避重试没走完（%s），按旧周期结算，不再继承次数"
                    % (entry.get("reason") or "—"))
            self._record_attempt(kind, old, text, now, key)
            self.jobs.clear_backoff(kind)
            self._audit("launch_backoff_dropped", "failed",
                        "%s在旧窗口 %s 的退避已按旧窗口结算：%s" % (label, old, text))
            self.logger.info("%s旧窗口 %s 的退避已结算（%s），当前窗口重新计次",
                             label, old, entry.get("reason") or "")
            changed = True
        pending = self.jobs.pending_retry()
        if pending is not None and pending.get("key"):
            key = self._current_key("upload", now, schedule)
            if pending["key"] != key:
                text = ("上传卡住后等待旧任务退出（旧窗口 %s）跨了窗口，本次不自动重试"
                        % pending["key"])
                self._record_attempt("upload", pending["key"], text, now, key)
                self.jobs.clear_pending_retry()
                self.jobs.clear_backoff("upload")
                self._audit("stuck_retry_skipped", "failed", text)
                self.logger.warning("%s；当前窗口按全新处理", text)
                try:
                    self.notifier.send("网盘备份调度器", text)
                except Exception:  # noqa: BLE001 - 通知失败不影响调度
                    self.logger.exception("发送重试相关通知出错")
                changed = True
        if changed:
            self.jobs.save()
        return changed

    def _retry_window_ok(self, kind, now):
        """退避之后还值得再试吗：上传看窗口是否还剩 ≥30 分钟；打包/增量看补打期限。"""
        schedule = self._load_schedule()
        if kind == "inc":
            plan = schedule.get("inc") or {}
            return bc_inc.is_due(plan, now, self._inc_late_hours())
        if kind == "upload":
            window = bc_schedule.window_for(now, schedule.get("upload") or {})
            return (window is not None
                    and (window["end"] - now).total_seconds() >= 30 * 60)
        plan = schedule.get("pack") or {}
        parsed = parse_hhmm(plan.get("start"))
        if parsed is None:
            return False
        return now <= at_time(now, parsed[0], parsed[1]) + PACK_LATE_LIMIT

    def _launch_not_started(self, pending, now, code=None, reason=None):
        """没启动（标记不匹配）：撤销这趟的提交，退避后再试（或放弃）。"""
        kind = pending.get("kind")
        attempt_kind = pending.get("attempt_kind") or kind
        self.jobs.remove_started_marker_token(kind, pending.get("token"))
        key = pending.get("key")
        label = self._kind_label(attempt_kind)
        reason = reason or self._wrapper_code_reason(code)
        tries = int(pending.get("tries") or 0) + 1
        self.jobs.clear_pending_confirm()
        self._audit("job_not_started", "failed",
                    "%s包装进程没有启动任务（%s），本次不算已启动" % (label, reason))
        self.logger.warning("本次没有真正启动%s（%s），不记入尝试", label, reason)
        if pending.get("retry") is False:
            # 用户点过停止：不再自动重试
            self.jobs.clear_backoff(attempt_kind)
            self.jobs.save()
            return False
        current = self._current_key(attempt_kind, now)
        if key and key != current:
            # 旧窗口的那一趟：只按它自己的窗口结算，不退避、不封当前窗口
            self._record_attempt(attempt_kind, key,
                                 "上一窗口的启动没成功（%s）" % reason, now, current)
            self.jobs.clear_backoff(attempt_kind)
            self.jobs.save()
            self.logger.info("%s旧窗口 %s 的启动没成功，已按旧窗口结算", label, key)
            return False
        give_up_reason = None
        if tries > bc_jobs.LAUNCH_MAX_RETRIES:
            give_up_reason = ("没启动成功超过 %d 次，本%s不再自动重试"
                              % (bc_jobs.LAUNCH_MAX_RETRIES,
                                 "窗口" if kind == "upload" else "天"))
        elif not self._retry_window_ok(attempt_kind, now):
            give_up_reason = ("上传窗口剩余不足 30 分钟，不再自动重试"
                              if attempt_kind == "upload"
                              else "已过%s补打时间，不再自动重试" % label)
        if give_up_reason:
            self._give_up_launch(pending, now, give_up_reason, tries - 1)
            return False
        until = now + timedelta(seconds=bc_jobs.LAUNCH_RETRY_SECONDS)
        self.jobs.set_backoff(attempt_kind, key, until, tries, reason, now)
        self.jobs.save()
        self.logger.info("%s 秒后再试（第 %d 次）", bc_jobs.LAUNCH_RETRY_SECONDS, tries)
        return True

    def _give_up_launch(self, pending, now, reason, retried):
        """放弃自动重试：记尝试（挡住同窗口的正常启动和补启动）、作废待重试、告警。"""
        kind = pending.get("kind")
        attempt_kind = pending.get("attempt_kind") or kind
        key = pending.get("key")
        label = self._kind_label(attempt_kind)
        text = "放弃自动重试：%s（已退避重试 %d 次）" % (reason, retried)
        current = self._current_key(attempt_kind, now)
        if key:
            self._record_attempt(attempt_kind, key, text, now, current)
            if kind == "upload" and key == current:
                # 放弃结果对所有路径生效：同一 tick 也不能再走补启动（只封它自己的窗口）
                self.jobs.mark_catchup(key, "启动一直没成功，本窗口不再补启动", now)
        if attempt_kind == "upload":
            self.jobs.clear_pending_retry()
        self.jobs.clear_backoff(attempt_kind)
        self.jobs.save()
        self._audit("launch_give_up", "failed", text)
        self.logger.error("按计划启动%s一直没成功：%s", label, text)
        try:
            self.notifier.send("网盘备份调度器",
                               "%s没有启动成功（%s），本次不再自动重试" % (label, reason))
        except Exception:  # noqa: BLE001
            self.logger.exception("发送启动失败通知出错")
        return False

    def _probe_service(self, service):
        """互斥用的快速查询：只跑一次 docker ps（≤10 秒），不碰 docker stats。

        返回 True/False；查询失败返回 None（调用方按"不确定，不启动"处理）。
        8 秒内复用结果，同一轮决定里不反复 docker ps。
        """
        stamp = time.monotonic()
        cached = self._probe_cache.get(service)
        if cached is not None and stamp - cached[0] < 8:
            return cached[1]
        args = [self.cfg.docker_bin(), "ps",
                "--filter", "label=com.docker.compose.project=nasbackup",
                "--filter", "label=com.docker.compose.service=%s" % service,
                "--format", "{{.Names}}"]
        try:
            result = self.runner.run(args, timeout=10)
            state = bool(result.out.strip()) if result.ok else None
        except Exception:  # noqa: BLE001
            self.logger.exception("查询 %s 容器状态失败", service)
            state = None
        self._probe_cache[service] = (stamp, state)
        return state

    def _invalidate_probe(self, service):
        """刚 docker stop 过：别拿停之前的缓存判断"还在跑"。"""
        self._probe_cache.pop(service, None)

    def _container_id(self, service):
        """同一项目里某个服务的容器 ID（docker stop 用）；没有或查询失败返回 None。"""
        args = [self.cfg.docker_bin(), "ps",
                "--filter", "label=com.docker.compose.project=nasbackup",
                "--filter", "label=com.docker.compose.service=%s" % service,
                "--format", "{{.ID}}"]
        try:
            result = self.runner.run(args, timeout=10)
        except Exception:  # noqa: BLE001
            self.logger.exception("查询 %s 容器 ID 失败", service)
            return None
        if not result.ok:
            return None
        for line in result.out.splitlines():
            if line.strip():
                return line.strip()
        return None

    def _probe_alert(self, service):
        """docker 查询失败要告警（同一服务 30 分钟最多一次，避免刷屏）。"""
        stamp = time.monotonic()
        last = self._probe_alert_at.get(service)
        if last is not None and stamp - last < 1800:
            return
        self._probe_alert_at[service] = stamp
        self.logger.error("docker ps 查询 %s 失败：无法确认容器状态，暂不启动任务", service)
        try:
            self.notifier.send("网盘备份调度器",
                               "docker ps 查询失败，无法确认 %s 容器状态，本次不启动" % service)
        except Exception:  # noqa: BLE001 - 通知失败不影响主循环
            self.logger.exception("发送 docker 查询失败通知出错")

    def _job_busy(self, kinds):
        """这些任务里有没有在跑的：任务锁被占或同类容器在跑。

        容器查询失败（None）按"不确定"处理：不启动并告警。
        """
        service_of = {"pack": "packer", "upload": "uploader", "spotcheck": "spotcheck"}
        for kind in kinds:
            service = service_of.get(kind, kind)
            state = self._probe_service(service)
            if state is None:
                self._probe_alert(service)
                return True
            if state:
                return True
            if kind in ("pack", "upload") and self.lock_probe.busy(kind):
                return True
        return False

    def _mark_attempt(self, kind, key, reason, now):
        self.jobs.mark_attempt(kind, key, reason, now)
        self.jobs.save()

    def _pack_started_today(self, now):
        """今天是否已经有打包任务（DSM 任务 / 手动 / 调度器），避免重复打包。"""
        today = now.astimezone(TZ).date()
        segment = self.m.get("open_pack")
        if segment is not None and segment.started.astimezone(TZ).date() == today:
            return True
        for run in reversed(self.m.get("runs") or []):
            if run.get("kind") != "pack":
                continue
            started = parse_iso(run.get("started_at"))
            if started is None:
                continue
            if started < now - timedelta(days=2):
                break
            if started.astimezone(TZ).date() == today:
                return True
        return False

    def _upload_seen_in_window(self, window, now):
        """这个上传窗口里是否已经有上传任务（含正在跑的段和已解析的 run）。"""
        segment = self.m.get("open_upload")
        if segment is not None and window["start"] <= segment.started <= now:
            return True
        for run in reversed(self.m.get("runs") or []):
            if run.get("kind") != "upload":
                continue
            started = parse_iso(run.get("started_at"))
            if started is None:
                continue
            if started < window["start"] - timedelta(days=1):
                break
            if window["start"] <= started <= now:
                return True
        return False

    def _maybe_start_pack(self, now, schedule):
        plan = schedule.get("pack") or {}
        if plan.get("enabled") is not True:
            return False
        if (now.astimezone(TZ).weekday() + 1) not in (plan.get("days") or []):
            return False
        parsed = parse_hhmm(plan.get("start"))
        if parsed is None:
            return False
        start = at_time(now, parsed[0], parsed[1])
        if now < start:
            return False
        key = now.astimezone(TZ).strftime("%Y-%m-%d")
        if self.jobs.attempt("pack").get("date") == key:
            return False
        if self.jobs.backoff_blocked("pack", now, key):
            return False        # 没启动成功后先退避，退避期内不再撞（只看同一个窗口）
        if now > start + PACK_LATE_LIMIT:
            self._mark_attempt(
                "pack", key,
                "已过 %02d:%02d 的打包时间超过 2 小时，今晚不补" % (parsed[0], parsed[1]),
                now)
            return False
        if bc_schedule.window_for(now, schedule.get("upload") or {}):
            self._mark_attempt("pack", key, "已进入上传窗口，今晚不再打包", now)
            return False
        # 互斥：任务锁（job_wrapper.sh 持有）或 packer 容器在跑就不启动；查询失败按
        # "不确定"处理（_job_busy 里会告警）。pick_pack.sh 不拿锁，靠容器检查和
        # README 11.4 的切换步骤（先核实 DSM 任务 15 已停用且无在途实例）。
        packer = self._probe_service("packer")
        if self._job_busy(("pack", "upload", "spotcheck")):
            if packer:
                # DSM 任务 15（pick_pack.sh）没停干净时最可能走到这里；只记录，不启动。
                self.logger.info(
                    "按计划不打包：packer 容器已在运行（可能是 DSM 任务 15 或手动启动），本次跳过")
            return False
        if self._pack_started_today(now):
            self._mark_attempt("pack", key, "今天已有打包任务（不是调度器启动的），不重复", now)
            return False
        self._collect("packages", self.refresh_packages)
        packages = self.m.get("packages") or []
        outbox_pending = len(self.m.get("outbox") or {})
        auto_skip = bool(self.cfg.get("auto_skip_bad_package", True))
        name, skipped, reason = bc_batches.pack_candidate(
            packages, auto_skip, outbox_pending, plan.get("max_pending", 2))
        if name is None:
            self._mark_attempt("pack", key, reason or "没有待打包的包", now)
            self.logger.info("按计划不打包：%s", reason)
            return False
        if skipped:
            self.logger.info("按计划挑包时跳过：%s", "、".join(skipped))
        result = self.jobs_ops.launch_pack(name, source="agent", now=now, commit={
            "key": key,
            "attempt": {"key": key, "reason": "已启动 %s" % name},
            "audit": {"action": "run_pack", "message": "按计划开始打包 %s" % name},
        })
        if not result["ok"]:
            self._mark_attempt("pack", key, "启动失败：%s" % result["error"], now)
            self.logger.error("按计划启动打包失败：%s", result["error"])
            return False
        # attempt/来源/audit 等确认启动后由 _commit_confirm 提交（wrapper 可能让位退 200）
        return True

    def _maybe_start_upload(self, now, schedule):
        plan = schedule.get("upload") or {}
        if plan.get("enabled") is not True:
            return False
        window = bc_schedule.window_for(now, plan)
        if window is None:
            return False
        key = window["date"]
        if self.jobs.attempt("upload").get("date") == key:
            return False
        if self.jobs.backoff_blocked("upload", now, key):
            return False        # 没启动成功后先退避，退避期内不再撞（只看本窗口）
        if self._job_busy(("upload", "pack", "spotcheck")):
            return False
        if self._upload_seen_in_window(window, now):
            self._mark_attempt("upload", key,
                               "本窗口已有上传任务（DSM 任务或手动）", now)
            return False
        remaining = (window["end"] - now).total_seconds()
        if remaining < 30 * 60:
            self._mark_attempt("upload", key, "上传窗口剩余不足 30 分钟", now)
            return False
        self._collect("packages", self.refresh_packages)
        if not (self.m.get("outbox") or {}):
            self._mark_attempt("upload", key, "outbox 没有待传包", now)
            return False
        max_hours = float(plan.get("max_hours") or 7)
        hours = min(max_hours, max(0.5, round(remaining / 3600.0, 1)))
        result = self.jobs_ops.launch_upload(
            source="agent", max_hours=hours, bwlimit=plan.get("bwlimit") or "",
            max_packages=int(plan.get("max_packages", 2)), now=now,
            commit={
                "key": key,
                "attempt": {"key": key,
                            "reason": "已启动（--max-hours %s）"
                                      % bc_jobs.format_hours(hours)},
                "audit": {"action": "run_upload",
                          "message": "按计划开始上传（--max-hours %s）"
                                     % bc_jobs.format_hours(hours)},
            })
        if not result["ok"]:
            self._mark_attempt("upload", key, "启动失败：%s" % result["error"], now)
            self.logger.error("按计划启动上传失败：%s", result["error"])
            return False
        # attempt/来源/audit 等确认启动后由 _commit_confirm 提交（wrapper 可能让位退 200）
        return True

    def _maybe_catchup_upload(self, now, schedule):
        """NAS 在上传窗口内重启、窗口还剩 ≥30 分钟：补启动一次（每个窗口只一次）。"""
        plan = schedule.get("upload") or {}
        if plan.get("enabled") is not True:
            return False
        window = bc_schedule.window_for(now, plan)
        if window is None:
            return False
        if self.jobs.catchup_date() == window["date"]:
            return False
        if self.jobs.backoff_blocked("upload", now, window["date"]):
            return False        # 没启动成功后先退避（只看本窗口）
        if self.boot_at is None or not (window["start"] <= self.boot_at <= now):
            return False
        remaining = (window["end"] - now).total_seconds()
        if remaining < 30 * 60:
            self.jobs.mark_catchup(window["date"], "窗口剩余不足 30 分钟，不补启动", now)
            self.jobs.save()
            return False
        if self._job_busy(("upload", "pack", "spotcheck")):
            return False
        self._collect("packages", self.refresh_packages)
        if not (self.m.get("outbox") or {}):
            self.jobs.mark_catchup(window["date"], "没有待传包", now)
            self.jobs.save()
            return False
        max_hours = float(plan.get("max_hours") or 7)
        hours = min(max_hours, max(0.5, round(remaining / 3600.0, 1)))
        result = self.jobs_ops.launch_upload(
            source="agent", max_hours=hours, bwlimit=plan.get("bwlimit") or "",
            max_packages=int(plan.get("max_packages", 2)), now=now,
            commit={
                "key": window["date"],
                "attempt": {"key": window["date"], "reason": "窗口内重启补启动"},
                "catchup": {"key": window["date"], "reason": "已补启动"},
                "audit": {"action": "run_upload",
                          "message": "NAS 在上传窗口内重启，补启动上传（--max-hours %s）"
                                     % bc_jobs.format_hours(hours)},
            })
        if not result["ok"]:
            self.jobs.mark_catchup(window["date"],
                                   "启动失败：%s" % result["error"], now)
            self.jobs.save()
            self.logger.error("窗口内重启补启动失败：%s", result["error"])
            return False
        # attempts/catchup/来源/audit 等确认启动后由 _commit_confirm 提交
        return True

    def _stuck_context(self, now, schedule):
        """当前上传是否卡住；返回 {started_at, key, window} 或 None。"""
        running = self.m.get("running") or {}
        started_at = None
        stuck = False
        if running.get("kind") == "upload":
            started_at = running.get("started_at")
            stuck = bool(running.get("stuck"))
        if not stuck:
            segment = self.m.get("open_upload")
            if segment is not None and bc_overview.upload_stuck(self.cfg, segment, now):
                stuck = True
                started_at = iso(segment.started)
        if not stuck or not started_at:
            return None
        window = bc_schedule.window_for(now, schedule.get("upload") or {})
        return {"started_at": started_at,
                "key": window["date"] if window else started_at,
                "window": window}

    def _stuck_wait_minutes(self):
        try:
            return max(1, int(self.cfg.get("stuck_retry_wait_minutes", 10) or 10))
        except (TypeError, ValueError):
            return 10

    def _handle_stuck(self, now, schedule):
        """上传卡住：按容器 ID 停掉 uploader，登记"待重试"，等旧任务交锁后再启动。

        不在这里直接重启（旧 wrapper/兜底可能还持有任务锁，直接启动会 busy 并丢掉这次
        重试）；计数也放到真正启动成功时（`_handle_pending_retry`）。等超时只告警。
        截止时间从 `docker stop` **返回后**开始算（stop 最多阻塞 3 分钟，别把等待时间吃掉）。
        """
        context = self._stuck_context(now, schedule)
        if context is None:
            return False
        retry_limit = int(self.cfg.get("stuck_auto_retry", 1) or 0)
        if self.jobs.stuck_count(context["key"]) >= retry_limit:
            return False
        state = self._probe_service("uploader")
        if state is not True:
            return False        # 没在跑，或查询失败（下一轮再看）
        container_id = self._container_id("uploader")
        if container_id is None:
            return False
        result = self.runner.run(
            [self.cfg.docker_bin(), "stop", container_id], timeout=180)
        if not result.ok and "No such container" not in result.text():
            self.logger.warning("卡住后停止 uploader 失败：%s",
                                result.text().strip()[-300:])
            return False
        self._invalidate_probe("uploader")
        stopped_at = self.now_fn()      # 计时从 docker stop 返回后开始
        # 是我们自己停的：**停的当下**就登记结果覆盖，别等重试确认之后才标。
        # 否则日志会先解析出 exit 137 → run_interrupted 误报"上次上传被中断"（11-26）。
        self.jobs.add_override(
            "upload", context["started_at"], "stuck_retry",
            "上传卡住，调度器已自动停止并重试一次", stopped_at)
        wait = self._stuck_wait_minutes()
        self.jobs.set_pending_retry({
            "kind": "upload",
            "key": context["key"],
            "started_at": context["started_at"],
            "container": container_id,
            "stopped_at": iso(stopped_at),
            "deadline": iso(stopped_at + timedelta(minutes=wait)),
        }, stopped_at)
        self.jobs.save()
        self._audit("stuck_stop", "done",
                    "上传卡住，已停止 uploader 容器 %s，等它退出后重试" % container_id)
        self.logger.warning(
            "上传卡住，已停止容器 %s；等锁释放且容器消失后重试（最多 %d 分钟）",
            container_id, wait)
        return True

    def _handle_pending_retry(self, now, schedule):
        """处理"已停容器、等重试"的待办：锁释放且容器消失才启动，确认启动才计次。

        第四轮：Popen 成功只算"已发起"（`pending_confirm`），清待办、计次、结果覆盖
        都等**启动标记确认**；没启动（标记不匹配）不清待办、不计次，退避到截止前再试。
        待办带自己的窗口 key：旧窗口的待办不会把 attempt/补启动记到当前窗口。
        """
        pending = self.jobs.pending_retry()
        if not pending:
            return False
        key = pending.get("key")
        if self.jobs.backoff_blocked("upload", now, key):
            return False        # 没启动成功后先退避，别每 tick 撞一次（只看本窗口）
        deadline = parse_iso(pending.get("deadline"))
        plan = schedule.get("upload") or {}
        window = bc_schedule.window_for(now, plan)
        # 只按待办自己的窗口结算：窗口换了的待办由 _settle_stale_state 处理，这里不再料
        attempt_key = key or (window["date"] if window else None)
        current_key = window["date"] if window else attempt_key

        def give_up(reason, note):
            """放弃这次自动重试：记原因、记尝试、作废补启动、告警（结果对所有路径生效）。"""
            self._audit("stuck_retry_skipped", "failed", reason)
            self.logger.warning(reason)
            self._record_attempt("upload", attempt_key, reason, now, current_key)
            if window is not None and attempt_key == window["date"]:
                # 同一 tick 也不能再走补启动：放弃结果对所有路径生效（只封它自己的窗口）
                self.jobs.mark_catchup(window["date"],
                                       "卡住重试已放弃，本窗口不再补启动", now)
            self.jobs.clear_pending_retry()
            self.jobs.clear_backoff("upload")
            self.jobs.save()
            if note:
                try:
                    self.notifier.send("网盘备份调度器", note)
                except Exception:  # noqa: BLE001
                    self.logger.exception("发送重试相关通知出错")
            return False

        if deadline is not None and now > deadline:
            return give_up("上传卡住后等待旧任务退出超时，本次不自动重试",
                           "上传卡住后等待旧任务退出超时，本次没有自动重试")
        state = self._probe_service("uploader")
        if state is None:
            self._probe_alert("uploader")
            return False
        if state:
            return False        # 容器还没停
        if self.lock_probe.busy("upload"):
            return False        # 旧的 wrapper / 兜底还持有任务锁
        if window is None or (window["end"] - now).total_seconds() < 30 * 60:
            return give_up("等待期间上传窗口剩余不足 30 分钟，不再重试", None)
        self._collect("packages", self.refresh_packages)
        if not (self.m.get("outbox") or {}):
            return give_up("outbox 没有待传包，不再重试", None)
        remaining = (window["end"] - now).total_seconds()
        max_hours = float(plan.get("max_hours") or 7)
        hours = min(max_hours, max(0.5, round(remaining / 3600.0, 1)))
        count = self.jobs.stuck_count(key) + 1
        retry = self.jobs_ops.launch_upload(
            source="agent", max_hours=hours, bwlimit=plan.get("bwlimit") or "",
            max_packages=int(plan.get("max_packages", 2)), now=now,
            commit={
                "key": attempt_key,
                "attempt": {"key": attempt_key, "reason": "卡住后自动重试"},
                "stuck": {"key": key, "started_at": pending.get("started_at"),
                          "detail": "上传卡住，调度器已自动停止并重试一次"},
                "audit": {"action": "run_upload",
                          "message": "卡住后自动重试上传（第 %d 次，--max-hours %s）"
                                     % (count, bc_jobs.format_hours(hours))},
            })
        if not retry["ok"]:
            # Popen 都失败：不清待办、不计次，退避到截止前再试
            tries = int(pending.get("tries") or 0) + 1
            self.logger.error("卡住重试启动失败：%s", retry["error"])
            if tries >= bc_jobs.LAUNCH_MAX_RETRIES:
                return give_up("卡住重试连续 %d 次启动失败，不再重试" % tries, None)
            pending["tries"] = tries
            self.jobs.set_pending_retry(pending, now)
            self.jobs.set_backoff(
                "upload", attempt_key,
                now + timedelta(seconds=bc_jobs.LAUNCH_RETRY_SECONDS), tries,
                "启动失败：%s" % retry["error"], now)
            self.jobs.save()
            return False
        # 已发起：计数/清待办/结果覆盖都等确认启动（_commit_confirm）
        self.jobs.save()
        return True

    # --- 主循环 -------------------------------------------------------
    def _collect(self, name, fn):
        """跑一个采集器；失败记日志并在健康项里降级，绝不让主循环退出。"""
        try:
            fn()
            self.m.setdefault("collect_errors", {}).pop(name, None)
            return True
        except Exception as exc:  # noqa: BLE001
            self.m.setdefault("collect_errors", {})[name] = str(exc)[:200]
            self.logger.error("采集 %s 失败：%s\n%s", name, exc, traceback.format_exc())
            return False

    def tick(self):
        with self.data_lock:
            self.m["now"] = self.now_fn()
            now = self.m["now"]
            if self._due("requests", REQUEST_INTERVAL, now):
                self._collect("requests", self.request_processor.scan_once)
            if self._due("docker", self._docker_interval(), now):
                self._collect("docker", self.refresh_docker)
            if self._due("logs", LOG_INTERVAL, now):
                self._collect("logs", self.refresh_runs)
            if self._due("packages", 60, now):
                self._collect("packages", self.refresh_packages)
            if self._due("storage", STORAGE_INTERVAL, now):
                self._collect("storage", self.refresh_storage)
            if self._due("health", HEALTH_INTERVAL, now):
                self._collect("health", self.refresh_health)
            if self._due("copies", 60, now):
                self._collect("copies", self.refresh_copies)
            if self._due("log_tail", LOG_TAIL_INTERVAL, now):
                self._collect("log_tail", self.refresh_log_tail)
            self.timed_actions(now)
            overview_due = time.monotonic() >= self._next.get("overview", 0)
            if overview_due:
                if not self._collect("overview", lambda: self.refresh_overview(notify=True)):
                    self._next["overview"] = time.monotonic() + 30
            # 同一分钟内的通知压在队列里，冷却结束后补触发一次
            try:
                self.notifier.flush_due(now)
            except Exception:  # noqa: BLE001 - 通知失败不能影响主循环
                self.logger.exception("补触发 DSM 通知失败")
            # 三期调度：每 10 秒按计划看一眼（别每个 tick 都 docker ps）
            if self.cfg.phase >= 3 and self._due("jobs", 10, now):
                self.maybe_start_jobs(now)

    def _docker_interval(self):
        """docker 采集周期：空闲 60 秒、有任务 20 秒；上次采集失败就放慢到 120 秒。

        采集超时通常是因为 NAS 忙（上传/打包），连着重试只会雪上加霜。
        """
        interval = 20 if self.m.get("running") else 60
        if (self.m.get("docker") or {}).get("error"):
            interval = max(interval, 120)
        return interval

    def _due(self, key, interval, now):
        stamp = self._next.get(key)
        if stamp is None or time.monotonic() >= stamp:
            self._next[key] = time.monotonic() + interval
            return True
        return False

    def run_forever(self):
        self.logger.info("backupctl %s 启动（phase=%s, scheduling_enabled=%s）",
                         self.version, self.cfg.phase, self.cfg.scheduling_enabled)
        self._bootstrap()
        while not self.stop_event.is_set():
            try:
                self.tick()
            except Exception:  # noqa: BLE001 - 主循环绝不退出
                self.logger.error("主循环出错：\n%s", traceback.format_exc())
            self.stop_event.wait(1.0)
        self.logger.info("backupctl 退出")

    def _ensure_schedule(self):
        """三期：第一次启动时把默认上传/打包计划写出来（phase<3 不写）。"""
        if self.cfg.phase < 3:
            return
        try:
            self.schedule_store.ensure()
        except OSError:
            self.logger.exception("创建默认 schedule.json 失败")

    def _bootstrap(self):
        with self.data_lock:
            self.m["now"] = self.now_fn()
            self._ensure_inputs()
            self._ensure_schedule()
            self._collect("docker", self.refresh_docker)
            self._collect("logs", self.refresh_runs)
            self._collect("packages", self.refresh_packages)
            self._collect("storage", self.refresh_storage)
            self._collect("health", lambda: self.refresh_health(force_smart=True))
            self._collect("versions", self.ensure_batches_versions)
            self._collect("copies", self.refresh_copies)
            self._collect("log_tail", self.refresh_log_tail)
            self._collect("overview", lambda: self.refresh_overview(notify=True))
        self._maybe_initial_tree_scan()

    def _maybe_initial_tree_scan(self):
        """刚部署/停机很久时没有树数据：启动后补扫一次（19:30 的那次照旧）。"""
        path = os.path.join(self.paths.status_dir, "tree.json")
        try:
            age = self.now_fn().timestamp() - os.path.getmtime(path)
        except OSError:
            age = None
        if age is None or age > 24 * 3600:
            self.logger.info("没有可用的 tree.json（或缺了超过 24 小时），启动后补一次目录树扫描")
            self.start_tree_scan(None)

    # --- --once -------------------------------------------------------
    def run_once(self, skip_tree=False, notify=True):
        """跑一轮全部采集后退出；返回错误列表。--once 只采集，**不启动任何任务**。"""
        errors = []
        self.m["now"] = self.now_fn()
        self._ensure_inputs()
        self._ensure_schedule()
        steps = [
            ("docker", self.refresh_docker),
            ("runs", self.refresh_runs),
            ("packages", self.refresh_packages),
            ("storage", self.refresh_storage),
            ("health", lambda: self.refresh_health(force_smart=True)),
            ("versions", self.ensure_batches_versions),
            ("copies", self.refresh_copies),
            ("log_tail", self.refresh_log_tail),
        ]
        for name, step in steps:
            try:
                step()
                self.m.setdefault("collect_errors", {}).pop(name, None)
                self.logger.info("--once: %s 完成", name)
            except Exception as exc:  # noqa: BLE001
                errors.append((name, str(exc)))
                self.m.setdefault("collect_errors", {})[name] = str(exc)[:200]
                self.logger.error("--once: %s 失败：%s\n%s", name, exc,
                                  traceback.format_exc())
        if not skip_tree:
            try:
                payload, stats = self._perform_tree_scan()
                self.m["tree"] = payload
                self.m["tree_stats"] = stats
                self.m["tree_timeout_at"] = None
                self.m.setdefault("collect_errors", {}).pop("tree", None)
                self.logger.info("--once: tree 完成（%d 个共享，%d 秒）",
                                 len(payload.get("shares") or []),
                                 payload.get("scan_seconds") or 0)
                # 用树数据重算包大小估算和空间判断
                self.refresh_packages()
                self.refresh_storage()
            except bc_tree.TreeScanTimeout as exc:
                errors.append(("tree", str(exc)))
                self.m.setdefault("collect_errors", {})["tree"] = str(exc)[:200]
                self._record_tree_timeout()
                self.logger.error("--once: tree 超时：%s", exc)
            except Exception as exc:  # noqa: BLE001
                errors.append(("tree", str(exc)))
                self.m.setdefault("collect_errors", {})["tree"] = str(exc)[:200]
                self.logger.error("--once: tree 失败：%s\n%s", exc, traceback.format_exc())
        try:
            self.refresh_overview(notify=notify)
            self.logger.info("--once: overview 完成")
        except Exception as exc:  # noqa: BLE001
            errors.append(("overview", str(exc)))
            self.logger.error("--once: overview 失败：%s\n%s", exc, traceback.format_exc())
        try:
            self.notifier.flush_due(self.now_fn())
        except Exception:  # noqa: BLE001
            self.logger.exception("--once: 补触发 DSM 通知失败")
        return errors


def _safe_detail(text):
    """进状态文件/网页的文字先去敏感内容。"""
    text = str(text or "").strip()
    if not text:
        return ""
    cleaned = redact_lines([text])
    return cleaned[0][:400] if cleaned else "（内容含敏感字段，已隐藏）"


def _render_alerts(engine, defs, now):
    """不通知地渲染当前告警（--no-notify 用）。"""
    active = []
    now_iso = iso(now)
    for definition in defs:
        previous = engine.state["alerts"].get(definition["id"]) or {}
        active.append({
            "id": definition["id"],
            "code": definition["code"],
            "level": definition["level"],
            "title": definition["title"],
            "detail": definition["detail"],
            "advice": definition["advice"],
            "link_tab": definition["link_tab"],
            "first_seen": previous.get("first_seen") or now_iso,
            "last_seen": now_iso,
            "muted_until": previous.get("muted_until"),
        })
    return active


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="网盘备份调度器 backupctl")
    parser.add_argument("--config", help="config.json 路径（默认 <root>/config.json）")
    parser.add_argument("--root", help="backupctl 根目录（默认取 config.paths.backupctl 或脚本上级）")
    parser.add_argument("--once", action="store_true", help="跑一轮全部采集后退出")
    parser.add_argument("--skip-tree", action="store_true", help="--once 时跳过目录树扫描")
    parser.add_argument("--no-notify", action="store_true", help="不发 DSM 通知（验证用）")
    parser.add_argument("--version", action="store_true", help="打印版本")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    if args.version:
        print(VERSION)
        return 0
    root = args.root
    if not root:
        if args.config:
            raw = read_json(args.config, {}) or {}
            root = ((raw.get("paths") or {}).get("backupctl")
                    or os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        else:
            root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    paths = AgentPaths(root)
    paths.ensure()
    logger = setup_logging(paths)
    config_path = args.config or os.path.join(paths.root, "config.json")
    if os.path.exists(config_path) and read_json(config_path, None) is None:
        logger.warning("配置文件读不了或不是合法 JSON，先用默认值：%s", config_path)
    try:
        cfg = Config.load(config_path)
    except ConfigError as exc:
        logger.error("配置错误：%s", exc)
        return 2
    cfg.raw["paths"]["backupctl"] = paths.root
    runner = CommandRunner(default_timeout=60, logger=logger)
    agent = Agent(cfg, runner, paths, logger, notify=not args.no_notify)
    if args.once:
        errors = agent.run_once(skip_tree=args.skip_tree, notify=not args.no_notify)
        for name, message in errors:
            print("FAILED %s: %s" % (name, message))
        print("done: %d step(s) failed" % len(errors))
        return 0 if not errors else 1

    def _stop(signum, frame):  # noqa: ARG001
        agent.stop_event.set()

    for name in ("SIGTERM", "SIGINT"):
        if hasattr(signal, name):
            try:
                signal.signal(getattr(signal, name), _stop)
            except (ValueError, OSError):
                pass
    agent.run_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
