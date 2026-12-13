"""网页请求处理（接口约定 §3）：白名单、期号、校验、回执、done 目录保留 500。"""
from __future__ import annotations

import json
import os
import re
from types import SimpleNamespace

from bc_batches import (VERSION_RE as BATCH_VERSION_RE, package_problem,
                        path_problem, share_problem)
from bc_util import (ensure_dir, iso, now as util_now, write_json_if_changed)
import bc_schedule

MAX_REQUEST_BYTES = 256 * 1024
DONE_KEEP = 500
REQUEST_ID_RE = re.compile(r"^[0-9]{8}-[0-9]{6}-[0-9a-f]{8}$")

# action -> 首次可用的期
ACTION_PHASES = {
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

# 本版本（三期）真正实现了的动作；其余即使期号够也回 rejected
IMPLEMENTED = {
    "ack_alert", "run_path_check", "test_notify", "run_cookie_check",
    # 二期：打包规则
    "validate_batches", "apply_batches", "rollback_batches",
    "set_share_mounted", "set_excluded", "skip_package",
    # 三期：计划与启动任务
    "set_schedule", "pause", "resume", "run_upload_now", "stop_upload", "run_pack_now",
}

# 二期动作的参数白名单（全都必须出现）
PARAM_KEYS = {
    "validate_batches": {"batches"},
    "apply_batches": {"batches", "base_version"},
    "rollback_batches": {"version"},
    "set_share_mounted": {"share", "mounted"},
    "set_excluded": {"path", "excluded"},
    "skip_package": {"package", "skip"},
}

# 三期动作：参数白名单（可以都不出现，除 REQUIRED 里的）与必填项
JOBS_ACTIONS = {"set_schedule", "pause", "resume", "run_upload_now",
                "stop_upload", "run_pack_now"}
JOBS_PARAM_KEYS = {
    "set_schedule": {"schedule"},
    "pause": {"until"},
    "resume": set(),
    "stop_upload": set(),
    "run_upload_now": {"max_hours", "bwlimit"},
    "run_pack_now": {"package"},
}
JOBS_REQUIRED = {"set_schedule": {"schedule"}, "pause": {"until"}}

# 会写文件的动作：执行后写一行 audit.jsonl（at 与回执 finished_at 相同，
# log_tail 的 audit 靠这组字段去重）。
AUDITED_ACTIONS = {
    "apply_batches", "rollback_batches", "set_share_mounted",
    "set_excluded", "skip_package",
    "set_schedule", "pause", "resume", "run_upload_now", "stop_upload", "run_pack_now",
}


class RequestRejected(Exception):
    pass


class Receipt:
    """一个请求的回执；长任务先 accepted，完成后覆盖为最终状态。"""

    def __init__(self, path, request_id, action, now_fn):
        self.path = path
        self.id = request_id
        self.action = action
        self.now_fn = now_fn
        # 来自请求文件，供 audit.jsonl 写「谁发起的」。
        self.from_ip = None
        self.finished_at = None
        self.last_status = None
        self.last_message = None

    def write(self, status, message, **extra):
        payload = {
            "schema": 1,
            "id": self.id,
            "action": self.action,
            "status": status,
            "message": (message or "")[:800],
            "finished_at": iso(self.now_fn()),
        }
        payload.update(extra)
        self.finished_at = payload["finished_at"]
        self.last_status = status
        self.last_message = payload["message"]
        write_json_if_changed(self.path, payload)
        return payload

    def accepted(self, message):
        self.write("accepted", message)

    def done(self, message, **extra):
        self.write("done", message, **extra)

    def rejected(self, message):
        self.write("rejected", message)

    def failed(self, message):
        self.write("failed", message)


class RequestProcessor:
    def __init__(self, cfg, paths, logger, hooks, now_fn=util_now):
        self.cfg = cfg
        self.paths = paths
        self.logger = logger
        # 兼容两种写法：Agent 传 dict，测试里传带方法的对象。
        self.hooks = SimpleNamespace(**hooks) if isinstance(hooks, dict) else hooks
        self.now_fn = now_fn

    # --- 扫描 ---------------------------------------------------------
    def scan_once(self):
        requests_dir = self.paths.requests_dir
        ensure_dir(requests_dir)
        try:
            names = sorted(os.listdir(requests_dir))
        except OSError:
            return 0
        processed = 0
        for name in names:
            if not name.endswith(".json") or name.startswith("."):
                continue
            path = os.path.join(requests_dir, name)
            if not os.path.isfile(path):
                continue
            try:
                self._process_file(path)
            except Exception as exc:  # noqa: BLE001 - 单条坏请求不能让主循环退出
                if self.logger is not None:
                    self.logger.exception("处理请求 %s 出错：%s", name, exc)
            processed += 1
        self._prune_done()
        return processed

    # --- 单个请求 -----------------------------------------------------
    def _process_file(self, path):
        stem = os.path.splitext(os.path.basename(path))[0]
        try:
            size = os.path.getsize(path)
        except OSError:
            return
        if size > MAX_REQUEST_BYTES:
            receipt = self._receipt(stem, None, stem)
            self._finish_rejected(path, receipt, "请求文件超过 256 KiB")
            return
        try:
            with open(path, "r", encoding="utf-8") as fh:
                body = json.load(fh)
        except (OSError, ValueError) as exc:
            receipt = self._receipt(stem, None, stem)
            self._finish_rejected(path, receipt, "请求 JSON 不合法：%s" % exc)
            return
        if not isinstance(body, dict):
            receipt = self._receipt(stem, None, stem)
            self._finish_rejected(path, receipt, "请求必须是 JSON 对象")
            return
        request_id = body.get("id")
        action = body.get("action")
        if not isinstance(request_id, str) or not REQUEST_ID_RE.match(request_id):
            request_id = stem
        receipt = self._receipt(request_id, action, stem)
        request_ip = body.get("from_ip")
        receipt.from_ip = request_ip if isinstance(request_ip, str) else None
        try:
            self._validate(body, stem)
        except RequestRejected as exc:
            self._finish_rejected(path, receipt, str(exc))
            return
        # 校验通过：先挪走文件，再按动作处理
        self._move_to_done(path, stem)
        action = body["action"]
        params = body.get("params") or {}
        try:
            self._dispatch(action, params, receipt)
        except Exception as exc:  # noqa: BLE001 - 执行出错也要给网页一个回执
            if self.logger is not None:
                self.logger.exception("请求 %s 执行出错：%s", request_id, exc)
            receipt.failed("执行出错：%s" % exc)

    def _dispatch(self, action, params, receipt):
        if action == "ack_alert":
            muted = self.hooks.ack_alert(params["alert_id"], params["hours"])
            receipt.done("已静音到 %s" % muted)
        elif action == "test_notify":
            ok, message = self.hooks.test_notify()
            if ok:
                receipt.done("测试通知已发送")
            else:
                receipt.failed("通知发送失败：%s" % (message or "未知错误"))
        elif action == "run_path_check":
            receipt.accepted("已开始扫描目录树")
            self.hooks.submit_tree_scan(
                lambda ok, message: self._async_finish(receipt, ok, message))
        elif action == "run_cookie_check":
            services = self.hooks.running_services() or {}
            busy = [name for name in ("uploader", "packer", "spotcheck") if services.get(name)]
            if busy:
                receipt.rejected("有 %s 正在运行，稍后再试" % "、".join(busy))
                return
            receipt.accepted("已开始夸克登录预检（只读 --dry-run）")
            self.hooks.submit_cookie_check(
                lambda ok, message: self._async_finish(receipt, ok, message))
        elif action in PARAM_KEYS:
            self._dispatch_batches(action, params, receipt)
        elif action in JOBS_ACTIONS:
            self._dispatch_jobs(action, params, receipt)
        else:
            receipt.rejected("该功能未启用")

    def _dispatch_batches(self, action, params, receipt):
        """二期：打包规则相关动作统一交给 bc_batches.BatchesOps。"""
        ops = getattr(self.hooks, "batches_ops", None)
        if ops is None:
            receipt.rejected("该功能不可用（当前会话没有加载打包规则处理器）")
            return
        try:
            if action == "validate_batches":
                result = ops.validate_batches(params["batches"])
            elif action == "apply_batches":
                result = ops.apply_batches(params["batches"], params["base_version"])
            elif action == "rollback_batches":
                result = ops.rollback_batches(params["version"])
            elif action == "set_share_mounted":
                result = ops.set_share_mounted(params["share"], params["mounted"])
            elif action == "set_excluded":
                result = ops.set_excluded(params["path"], params["excluded"])
            else:
                result = ops.skip_package(params["package"], params["skip"])
        except Exception as exc:  # noqa: BLE001 - 执行出错也要给网页回执
            if self.logger is not None:
                self.logger.exception("请求 %s 执行出错：%s", receipt.id, exc)
            receipt.failed("执行出错：%s" % exc)
            if action in AUDITED_ACTIONS:
                self._write_audit(action, receipt)
            return
        self._finish_ops_result(action, result, receipt)

    def _dispatch_jobs(self, action, params, receipt):
        """三期：计划与启动任务交给 bc_jobs.JobsOps（它自带 phase/开关硬闸）。"""
        ops = getattr(self.hooks, "schedule_ops", None)
        if ops is None:
            receipt.rejected("该功能不可用（当前会话没有加载调度处理器）")
            return
        try:
            result = getattr(ops, action)(params)
        except Exception as exc:  # noqa: BLE001 - 执行出错也要给网页回执
            if self.logger is not None:
                self.logger.exception("请求 %s 执行出错：%s", receipt.id, exc)
            receipt.failed("执行出错：%s" % exc)
            self._write_audit(action, receipt)
            return
        self._finish_ops_result(action, result, receipt)

    def _finish_ops_result(self, action, result, receipt):
        """统一把处理器返回的 dict 写成回执（并写 audit）。"""
        if not isinstance(result, dict):
            receipt.failed("执行出错：处理器返回了无效结果")
            if action in AUDITED_ACTIONS:
                self._write_audit(action, receipt)
            return
        status = result.get("status")
        if status not in ("done", "rejected", "failed"):
            status = "failed"
        extra = result.get("extra") if isinstance(result.get("extra"), dict) else {}
        receipt.write(status, result.get("message") or "", **extra)
        if action in AUDITED_ACTIONS:
            self._write_audit(action, receipt)

    def _write_audit(self, action, receipt):
        """写一行 audit.jsonl；字段与回执一致，方便 log_tail 的 audit 去重。"""
        payload = {
            "at": receipt.finished_at,
            "action": action,
            "from_ip": receipt.from_ip,
            "status": receipt.last_status,
            "message": receipt.last_message,
        }
        try:
            ensure_dir(os.path.dirname(self.paths.audit_log))
            with open(self.paths.audit_log, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(payload, ensure_ascii=False) + "\n")
        except Exception:  # noqa: BLE001 - 审计写失败不能翻掉已经完成的回执
            if self.logger is not None:
                self.logger.exception("写 audit.jsonl 失败：%s", action)

    def _async_finish(self, receipt, ok, message):
        try:
            if ok:
                receipt.done(message or "完成")
            else:
                receipt.failed(message or "执行失败")
        except OSError:
            if self.logger is not None:
                self.logger.exception("写回执失败：%s", receipt.id)

    # --- 校验 ---------------------------------------------------------
    def _validate(self, body, stem):
        schema = body.get("schema")
        if schema is not None and schema != 1:
            raise RequestRejected("不支持的 schema：%r" % (schema,))
        request_id = body.get("id")
        if not isinstance(request_id, str) or not REQUEST_ID_RE.match(request_id):
            raise RequestRejected("请求 id 不合法")
        if request_id != stem:
            raise RequestRejected("请求 id 与文件名不一致")
        action = body.get("action")
        if not isinstance(action, str) or action not in ACTION_PHASES:
            raise RequestRejected("未知操作")
        required_phase = ACTION_PHASES[action]
        if required_phase > self.cfg.phase:
            raise RequestRejected("该功能未启用")
        if action not in IMPLEMENTED:
            raise RequestRejected("该功能尚未实现（当前版本只有一期功能）")
        params = body.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            raise RequestRejected("params 必须是对象")
        if action == "ack_alert":
            allowed = {"alert_id", "hours"}
            extra = set(params) - allowed
            if extra:
                raise RequestRejected("ack_alert 不接受参数：%s" % "、".join(sorted(extra)))
            alert_id = params.get("alert_id")
            if not isinstance(alert_id, str) or not alert_id or len(alert_id) > 128:
                raise RequestRejected("alert_id 不合法")
            hours = params.get("hours")
            if isinstance(hours, bool) or not isinstance(hours, int) or not (1 <= hours <= 168):
                raise RequestRejected("hours 必须是 1..168 的整数")
        elif action in PARAM_KEYS:
            allowed = PARAM_KEYS[action]
            extra = set(params) - allowed
            if extra:
                raise RequestRejected("%s 不接受参数：%s" % (action, "、".join(sorted(extra))))
            missing = allowed - set(params)
            if missing:
                raise RequestRejected("缺少参数：%s" % "、".join(sorted(missing)))
            if action in ("validate_batches", "apply_batches"):
                if not isinstance(params.get("batches"), dict):
                    raise RequestRejected("batches 必须是对象")
                if action == "apply_batches":
                    base = params.get("base_version")
                    if not isinstance(base, str) or not BATCH_VERSION_RE.match(base):
                        raise RequestRejected("base_version 格式应为 YYYYMMDD-HHMMSS")
            elif action == "rollback_batches":
                version = params.get("version")
                if not isinstance(version, str) or not BATCH_VERSION_RE.match(version):
                    raise RequestRejected("version 格式应为 YYYYMMDD-HHMMSS")
            elif action == "set_share_mounted":
                problem = share_problem(params.get("share"), "share")
                if problem:
                    raise RequestRejected(problem)
                if not isinstance(params.get("mounted"), bool):
                    raise RequestRejected("mounted 必须是 true 或 false")
            elif action == "set_excluded":
                problem = path_problem(params.get("path"), "path")
                if problem:
                    raise RequestRejected(problem)
                if not isinstance(params.get("excluded"), bool):
                    raise RequestRejected("excluded 必须是 true 或 false")
            elif action == "skip_package":
                problem = package_problem(params.get("package"), "package")
                if problem:
                    raise RequestRejected(problem)
                if not isinstance(params.get("skip"), bool):
                    raise RequestRejected("skip 必须是 true 或 false")
        elif action in JOBS_ACTIONS:
            self._validate_jobs(action, params)
        else:
            if params:
                raise RequestRejected("%s 不接受参数" % action)

    def _validate_jobs(self, action, params):
        """三期动作的轻校验（语义校验在 bc_jobs，失败也回 rejected）。"""
        allowed = JOBS_PARAM_KEYS[action]
        extra = set(params) - allowed
        if extra:
            raise RequestRejected("%s 不接受参数：%s"
                                  % (action, "、".join(sorted(extra))))
        missing = JOBS_REQUIRED.get(action, set()) - set(params)
        if missing:
            raise RequestRejected("缺少参数：%s" % "、".join(sorted(missing)))
        if action == "set_schedule":
            if not isinstance(params.get("schedule"), dict):
                raise RequestRejected("schedule 必须是对象")
        elif action == "pause":
            until = params.get("until")
            if until is not None and not isinstance(until, str):
                raise RequestRejected("until 必须是 ISO8601 时间字符串或 null")
        elif action == "run_upload_now":
            if "max_hours" in params:
                max_hours = params["max_hours"]
                if (isinstance(max_hours, bool)
                        or not isinstance(max_hours, (int, float))
                        or not 0.5 <= float(max_hours) <= 12):
                    raise RequestRejected("max_hours 必须在 0.5–12 之间")
            if "bwlimit" in params:
                bwlimit = params["bwlimit"]
                if not isinstance(bwlimit, str) or not bc_schedule.BW_LIMIT_RE.match(bwlimit):
                    raise RequestRejected(
                        "bwlimit 不符合 rclone 限速语法（示例：5M、01:00,off 06:00,3M）")
        elif action == "run_pack_now":
            if "package" in params:
                problem = package_problem(params["package"], "package")
                if problem:
                    raise RequestRejected(problem)

    # --- 文件 ---------------------------------------------------------
    def _receipt(self, request_id, action, stem):
        ensure_dir(self.paths.done_dir)
        name = "%s.result.json" % (request_id if request_id else stem)
        return Receipt(os.path.join(self.paths.done_dir, name), request_id, action, self.now_fn)

    def _finish_rejected(self, path, receipt, message):
        receipt.rejected(message)
        stem = os.path.splitext(os.path.basename(path))[0]
        self._move_to_done(path, stem)
        if self.logger is not None:
            self.logger.warning("拒绝请求 %s：%s", stem, message)

    def _move_to_done(self, path, stem):
        ensure_dir(self.paths.done_dir)
        target = os.path.join(self.paths.done_dir, stem + ".json")
        try:
            os.replace(path, target)
        except OSError:
            try:
                os.remove(path)
            except OSError:
                pass

    def _prune_done(self):
        done_dir = self.paths.done_dir
        try:
            names = os.listdir(done_dir)
        except OSError:
            return
        requests = []
        for name in names:
            if not name.endswith(".json") or name.endswith(".result.json"):
                continue
            path = os.path.join(done_dir, name)
            try:
                requests.append((os.path.getmtime(path), name, path))
            except OSError:
                continue
        if len(requests) <= DONE_KEEP:
            return
        requests.sort()
        for _mtime, name, path in requests[:len(requests) - DONE_KEEP]:
            stem = os.path.splitext(name)[0]
            for candidate in (path, os.path.join(done_dir, stem + ".result.json")):
                try:
                    os.remove(candidate)
                except OSError:
                    pass
