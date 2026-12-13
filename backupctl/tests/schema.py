"""状态文件 schema 校验（按接口约定 §2 手写，标准库即可）。"""
from __future__ import annotations

import helpers  # noqa: F401 - 把 agent 目录加进 sys.path

from bc_util import parse_iso

LEVELS = {"green", "yellow", "red", "grey"}
PACKAGE_STATES = {"to_pack", "packing", "in_outbox", "uploading", "uploaded",
                  "path_missing", "skipped", "failed"}
RUN_RESULTS = {"completed", "time_limit", "failed", "interrupted", "stopped",
               "stuck_retry", "nothing"}
RUN_SOURCES = {"dsm_task", "agent", "user"}
VERIFY_VALUES = {None, "ok", "mismatch", "error"}
COVERAGE = {"covered", "partial", "uncovered", "excluded"}


def _iso(value, where):
    assert isinstance(value, str) and parse_iso(value) is not None, "%s 不是 ISO 时间：%r" % (where, value)
    assert value.endswith("+08:00"), "%s 时区应为 +08:00：%r" % (where, value)


def _int_or_none(value, where):
    assert value is None or isinstance(value, int), "%s 应为整数或 null：%r" % (where, value)


def _keys(obj, keys, where):
    assert isinstance(obj, dict), "%s 应为对象" % where
    missing = [key for key in keys if key not in obj]
    assert not missing, "%s 缺少字段：%s" % (where, missing)


def common(obj, where):
    _keys(obj, ["schema", "generated_at"], where)
    assert obj["schema"] == 1
    _iso(obj["generated_at"], where + ".generated_at")


def inc_block(inc):
    """`overview.inc`（四期附加字段）：下次增量、预估大小、卡在哪。"""
    assert isinstance(inc, dict), "overview.inc 应为对象"
    for key in ("enabled", "schedule_enabled", "active", "due_now", "first",
                "full_queue_clear", "day_of_month", "start", "next_run_at",
                "estimate", "estimate_fresh", "last", "days_since_last",
                "blocking_packages", "pending_packages", "blocked_reason"):
        assert key in inc, "overview.inc 缺少字段：%s" % key
    if inc["next_run_at"] is not None:
        _iso(inc["next_run_at"], "inc.next_run_at")
    if inc["estimate"] is not None:
        estimate = inc["estimate"]
        assert isinstance(estimate, dict), "inc.estimate 应为对象"
        _int_or_none(estimate.get("bytes"), "inc.estimate.bytes")
        _int_or_none(estimate.get("files"), "inc.estimate.files")
        assert isinstance(estimate.get("fresh"), bool)
    if inc["last"] is not None:
        _iso(inc["last"]["at"], "inc.last.at")
    _int_or_none(inc["days_since_last"], "inc.days_since_last")


def overview(obj):
    common(obj, "overview")
    _keys(obj, ["agent", "health", "alerts", "tonight", "running", "totals", "ratio"],
          "overview")
    if "inc" in obj and obj["inc"] is not None:
        inc_block(obj["inc"])
    agent = obj["agent"]
    _keys(agent, ["version", "started_at", "heartbeat_at", "scheduling_enabled", "phase"],
          "overview.agent")
    _iso(agent["started_at"], "overview.agent.started_at")
    _iso(agent["heartbeat_at"], "overview.agent.heartbeat_at")
    assert isinstance(agent["scheduling_enabled"], bool)
    assert isinstance(agent["phase"], int)
    health = obj["health"]
    assert health["overall"] in LEVELS
    assert isinstance(health["items"], list) and health["items"]
    for item in health["items"]:
        _keys(item, ["key", "label", "level", "text"], "health.item")
        assert item["level"] in LEVELS
        assert isinstance(item["text"], str)
    for alert in obj["alerts"]:
        _keys(alert, ["id", "code", "level", "title", "detail", "advice", "link_tab",
                      "first_seen", "last_seen", "muted_until"], "overview.alert")
        assert alert["level"] in ("red", "yellow")
        _iso(alert["first_seen"], "alert.first_seen")
        _iso(alert["last_seen"], "alert.last_seen")
        if alert["muted_until"] is not None:
            _iso(alert["muted_until"], "alert.muted_until")
    tonight = obj["tonight"]
    _keys(tonight, ["pack", "upload"], "tonight")
    _keys(tonight["pack"], ["at", "package", "est_bytes", "skipped", "reason"],
          "tonight.pack")
    assert isinstance(tonight["upload"].get("active"), bool),         "tonight.upload.active 应为布尔值"
    _keys(tonight["upload"], ["at", "max_hours", "bwlimit", "packages", "est_bytes",
                              "est_bytes_per_s", "paused", "reason"], "tonight.upload")
    if tonight["pack"]["at"]:
        _iso(tonight["pack"]["at"], "tonight.pack.at")
    if tonight["upload"]["at"]:
        _iso(tonight["upload"]["at"], "tonight.upload.at")
    assert isinstance(tonight["upload"]["paused"], bool)
    if obj["running"] is not None:
        running = obj["running"]
        _keys(running, ["kind", "package", "started_at", "done_bytes", "total_bytes",
                        "percent", "bytes_per_s", "eta_seconds", "files_done",
                        "files_total", "last_progress_at", "stuck"], "running")
        assert running["kind"] in ("upload", "pack", "spotcheck", "remote_list", "path_check")
        assert isinstance(running["stuck"], bool)
        if running["started_at"]:
            _iso(running["started_at"], "running.started_at")
        if running["last_progress_at"]:
            _iso(running["last_progress_at"], "running.last_progress_at")
    totals = obj["totals"]
    for key in ("packages_total", "uploaded", "in_outbox", "to_pack", "skipped",
                "uploaded_bytes"):
        assert isinstance(totals[key], int), "totals.%s" % key
    assert obj["ratio"] is None


def packages(obj):
    common(obj, "packages")
    assert isinstance(obj["packages"], list)
    for item in obj["packages"]:
        name = item.get("name")
        _keys(item, ["name", "kind", "order", "state", "entries", "missing_entries",
                     "bytes", "files", "volumes", "packed_at", "upload_first_at",
                     "uploaded_at", "verify", "last_error"], "packages[%s]" % name)
        assert item["kind"] in ("full", "inc")
        assert item["state"] in PACKAGE_STATES
        assert isinstance(item["entries"], list)
        assert isinstance(item["missing_entries"], list)
        _int_or_none(item["bytes"], "packages.bytes")
        _int_or_none(item["files"], "packages.files")
        _int_or_none(item["volumes"], "packages.volumes")
        for key in ("packed_at", "upload_first_at", "uploaded_at"):
            if item[key] is not None:
                _iso(item[key], "packages.%s" % key)
        verify = item["verify"]
        _keys(verify, ["size", "size_at", "remote_list", "remote_list_at", "spot", "spot_at"],
              "verify")
        assert verify["size"] in VERIFY_VALUES
        assert verify["remote_list"] in VERIFY_VALUES
        assert verify["spot"] in VERIFY_VALUES


def runs(rows):
    assert isinstance(rows, list)
    ids = set()
    for row in rows:
        _keys(row, ["id", "kind", "started_at", "ended_at", "packages", "bytes",
                    "avg_bytes_per_s", "peak_bytes_per_s", "exit_code", "result",
                    "detail", "source", "ended_at_estimated"], "run")
        assert row["kind"] in ("upload", "pack", "spotcheck", "inc")
        _iso(row["started_at"], "run.started_at")
        _iso(row["ended_at"], "run.ended_at")
        assert isinstance(row["ended_at_estimated"], bool)
        assert row["result"] in RUN_RESULTS, row["result"]
        assert row["source"] in RUN_SOURCES
        assert isinstance(row["bytes"], int)
        assert row["id"] not in ids, "run id 重复：%s" % row["id"]
        ids.add(row["id"])


def speed(obj):
    common(obj, "speed")
    assert isinstance(obj["date"], str) and len(obj["date"]) == 10
    assert isinstance(obj["points"], list)
    for point in obj["points"]:
        assert isinstance(point, list) and len(point) == 2
        assert len(point[0]) == 5 and point[0][2] == ":"
        assert isinstance(point[1], int) and point[1] >= 0


def tree(obj):
    common(obj, "tree")
    assert isinstance(obj["scan_seconds"], int)
    assert isinstance(obj["shares"], list)

    def walk(node, is_share):
        if is_share:
            _keys(node, ["name", "mounted_in_packer", "excluded_by_user", "bytes",
                         "files", "coverage", "children"], "share")
            assert isinstance(node["mounted_in_packer"], bool)
            assert isinstance(node["excluded_by_user"], bool)
        else:
            _keys(node, ["path", "bytes", "files", "coverage", "packages", "children"],
                  "tree.node")
            assert isinstance(node["packages"], list)
        assert node["coverage"] in COVERAGE
        assert isinstance(node["bytes"], int) and node["bytes"] >= 0
        assert isinstance(node["files"], int) and node["files"] >= 0
        if node["children"] is not None:
            assert isinstance(node["children"], list)
            for child in node["children"]:
                walk(child, False)
        if node["coverage"] != "partial" and not is_share:
            assert node["children"] is None, "只有 partial 节点才展开子节点"

    for share in obj["shares"]:
        walk(share, True)
    for item in obj["missing_entries"]:
        _keys(item, ["package", "entry", "candidates"], "tree.missing_entries")
        assert isinstance(item["candidates"], list)
    for item in obj["uncovered"]:
        _keys(item, ["path", "bytes", "files", "kind"], "tree.uncovered")
        assert item["kind"] in ("share", "dir")


def storage(obj):
    common(obj, "storage")
    volume = obj["volume"]
    _keys(volume, ["path", "total", "used", "avail"], "storage.volume")
    for key in ("total", "used", "avail"):
        assert isinstance(volume[key], int)
    staging = obj["staging"]
    _keys(staging, ["outbox_total", "outbox_packages", "index_bytes", "state_bytes",
                    "tmp_bytes", "openlist_temp_bytes"], "storage.staging")
    assert isinstance(staging["outbox_packages"], list)
    assert obj["next_pack"] is None or set(obj["next_pack"]) >= {
        "package", "est_bytes", "need_bytes", "enough"}
    remote = obj["remote"]
    _keys(remote, ["listed_at", "root", "packages", "total_bytes", "quota", "compare"],
          "storage.remote")
    _keys(remote["compare"], ["ok", "missing", "extra", "size_mismatch"], "remote.compare")


def health(obj):
    common(obj, "health")
    _keys(obj, ["uptime_seconds", "boot_at", "last_boot_interrupted_run", "smart",
                "tailscale", "containers", "dsm_notify", "cookie_check"], "health")
    _int_or_none(obj["uptime_seconds"], "health.uptime_seconds")
    if obj["boot_at"]:
        _iso(obj["boot_at"], "health.boot_at")
    for item in obj["smart"]:
        _keys(item, ["dev", "serial", "ok", "attrs", "baseline", "increased",
                     "checked_at", "error"], "health.smart")
        _iso(item["checked_at"], "health.smart.checked_at")
        assert isinstance(item["attrs"], dict)
        assert isinstance(item["increased"], list)
    _keys(obj["tailscale"], ["iface_up", "backend_state", "error"], "health.tailscale")
    for item in obj["containers"]:
        _keys(item, ["name", "running", "mem_bytes"], "health.containers")
        assert isinstance(item["mem_bytes"], int)
    _keys(obj["dsm_notify"], ["last_sent_at", "last_error"], "health.dsm_notify")
    _keys(obj["cookie_check"], ["at", "ok", "detail"], "health.cookie_check")


def schedule(obj):
    common(obj, "schedule")
    _keys(obj, ["upload", "pack", "inc", "remote_list", "spotcheck", "pause_until",
                "paused_forever"], "schedule")
    _keys(obj["upload"], ["enabled", "start", "max_hours", "bwlimit", "days",
                          "max_packages"], "schedule.upload")
    _keys(obj["pack"], ["enabled", "start", "days", "max_pending"], "schedule.pack")
    assert 0.5 <= obj["upload"]["max_hours"] <= 12
    assert 0 <= obj["upload"]["max_packages"] <= 10
    assert 1 <= obj["pack"]["max_pending"] <= 5


def batches_versions(obj):
    common(obj, "batches_versions")
    for item in obj["versions"]:
        _keys(item, ["id", "at", "by", "summary", "bytes"], "versions")
        assert item["by"] in ("agent", "manual")


def log_tail(obj):
    common(obj, "log_tail")
    for key in ("upload", "pack", "agent"):
        assert isinstance(obj[key], list)
        for line in obj[key]:
            assert isinstance(line, str)
            low = line.lower()
            for word in ("cookie", "token", "authorization", "password", "passwd", "secret"):
                assert word not in low, "日志尾巴泄露敏感字段 %s：%s" % (word, line[:80])
    assert isinstance(obj["audit"], list)
    for item in obj["audit"]:
        _keys(item, ["at", "action", "from_ip", "status", "message"], "log_tail.audit")
        if item["at"] is not None:
            _iso(item["at"], "log_tail.audit.at")
        text = str(item.get("message") or "").lower()
        for word in ("cookie", "token", "authorization", "password", "passwd", "secret"):
            assert word not in text, "审计泄露敏感字段 %s" % word
