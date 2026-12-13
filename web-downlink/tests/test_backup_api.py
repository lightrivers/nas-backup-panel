"""网盘备份网页后端（app/backup.py）的行为测试。

覆盖：每个 GET 的正常 / 缺失 / 损坏 / 超大、离线判定、比例注入、
缓存失效、runs 时间过滤、POST 的同源检查 / 限流 / 503 / 参数校验 /
请求文件内容，以及“备份模块异常不影响刷下行原有 API”。
"""

import copy
import datetime as dt
import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "app"
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "backup"
sys.path.insert(0, str(APP_DIR))

import backup  # noqa: E402
import traffic  # noqa: E402

FIXED_NOW = dt.datetime(2026, 11, 23, 12, 0, 0, tzinfo=backup.LOCAL_TZ)


def refresh_overview_times(data, now):
    stamp = now.isoformat(timespec="seconds")
    data["generated_at"] = stamp
    data["agent"]["heartbeat_at"] = stamp
    data["agent"]["started_at"] = (now - dt.timedelta(days=3)).isoformat(
        timespec="seconds"
    )
    if isinstance(data.get("running"), dict):
        data["running"]["last_progress_at"] = stamp
    for alert in data.get("alerts", []):
        alert["last_seen"] = stamp


def copy_status(dst):
    """把 fixtures 的状态目录复制到 dst，并把时间平移到“现在”。"""
    shutil.copytree(FIXTURES / "status", dst)
    now = dt.datetime.now(backup.LOCAL_TZ).replace(microsecond=0)
    overview_path = dst / "overview.json"
    data = json.loads(overview_path.read_text(encoding="utf-8"))
    refresh_overview_times(data, now)
    overview_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    runs_path = dst / "runs.jsonl"
    runs = [
        json.loads(line)
        for line in runs_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    lines = []
    for index, run in enumerate(runs):
        started = now - dt.timedelta(days=index, hours=2)
        run["started_at"] = started.isoformat(timespec="seconds")
        run["ended_at"] = (started + dt.timedelta(hours=1)).isoformat(
            timespec="seconds"
        )
        lines.append(json.dumps(run, ensure_ascii=False))
    runs_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return dst


def set_overview_times(status_dir, *, generated=None, heartbeat=None):
    path = Path(status_dir) / "overview.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if generated is not None:
        data["generated_at"] = generated.isoformat(timespec="seconds")
    if heartbeat is not None:
        data["agent"]["heartbeat_at"] = heartbeat.isoformat(timespec="seconds")
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


class StateServiceTests(unittest.TestCase):
    """直接调用 BackupService.handle_get，不经过 HTTP。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.status = copy_status(root / "status")
        self.requests = root / "requests"
        self.requests.mkdir()
        self.service = backup.BackupService(str(self.status), str(self.requests))

    def get(self, path, query=None):
        return self.service.handle_get(path, query or {})

    # -- 正常读取 -----------------------------------------------------------

    def test_every_get_returns_fixture_data(self):
        status, payload = self.get("/api/backup/overview")
        self.assertEqual(status, 200)
        self.assertEqual(payload["schema"], 1)
        self.assertFalse(payload.get("missing"))
        self.assertIsNone(payload["ratio"])  # 没有注入 ratio_provider
        agent = [i for i in payload["health"]["items"] if i["key"] == "agent"][0]
        self.assertEqual(agent["level"], "green")

        expected = {
            "/api/backup/packages": "packages",
            "/api/backup/tree": "shares",
            "/api/backup/storage": "volume",
            "/api/backup/health": "smart",
            "/api/backup/schedule": "upload",
            "/api/backup/log": "upload",
        }
        for path, key in expected.items():
            status, payload = self.get(path)
            self.assertEqual(status, 200, path)
            self.assertEqual(payload["schema"], 1, path)
            self.assertIn(key, payload, path)

        status, payload = self.get("/api/backup/batches")
        self.assertEqual(status, 200)
        self.assertEqual(payload["version"], "20261120-221000")
        self.assertEqual(len(payload["versions"]), 2)
        self.assertEqual(payload["batches"]["shares"][0], "photo")
        # v1.1：status/batches.json 是正式文件的逐字节副本，不带 schema 字段
        self.assertNotIn("schema", payload["batches"])

        status, payload = self.get("/api/backup/tree")
        self.assertEqual(status, 200)
        self.assertIn("missing_entries", payload)
        self.assertNotIn("missing", payload)

        status, payload = self.get("/api/backup/log")
        self.assertEqual(status, 200)
        self.assertEqual(len(payload["audit"]), 2)

        status, payload = self.get("/api/backup/runs", {"days": ["30"]})
        self.assertEqual(status, 200)
        self.assertEqual(len(payload["runs"]), 4)
        ends = [run["ended_at"] for run in payload["runs"]]
        self.assertEqual(ends, sorted(ends, reverse=True))

        status, payload = self.get("/api/backup/speed/dates")
        self.assertEqual(status, 200)
        self.assertEqual(payload["dates"], ["2026-11-22", "2026-11-23"])

        status, payload = self.get(
            "/api/backup/speed", {"date": ["2026-11-23"]}
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["date"], "2026-11-23")
        self.assertEqual(len(payload["points"]), 10)

    def test_unknown_paths(self):
        self.assertEqual(self.get("/api/backup/nope")[0], 404)
        self.assertEqual(self.get("/api/status")[0], 404)
        self.assertEqual(self.get("/api/backup/overview/")[0], 404)

    # -- 缺失 / 损坏 / 超大 -------------------------------------------------

    def test_status_directory_missing(self):
        root = Path(self.tmp.name)
        service = backup.BackupService(
            str(root / "no-status"), str(root / "no-requests")
        )
        paths = [
            "/api/backup/overview",
            "/api/backup/packages",
            "/api/backup/runs",
            "/api/backup/tree",
            "/api/backup/storage",
            "/api/backup/health",
            "/api/backup/schedule",
            "/api/backup/batches",
            "/api/backup/log",
        ]
        for path in paths:
            status, payload = service.handle_get(path, {})
            self.assertEqual(status, 200, path)
            self.assertTrue(payload.get("missing"), path)
            self.assertEqual(payload.get("reason"), "未连接调度器", path)
        status, payload = service.handle_get("/api/backup/speed", {"date": ["2026-11-23"]})
        self.assertEqual(status, 200)
        self.assertTrue(payload.get("missing"))
        status, payload = service.handle_get("/api/backup/speed/dates", {})
        self.assertEqual(status, 200)
        self.assertEqual(payload.get("dates"), [])
        status, payload = service.handle_get("/api/backup/request/20261123-120000-a1b2c3d4", {})
        self.assertEqual(status, 404)
        self.assertEqual(payload.get("status"), "unknown")

    def test_missing_state_files(self):
        empty = Path(self.tmp.name) / "empty-status"
        empty.mkdir()
        service = backup.BackupService(str(empty), str(self.requests))
        for path in (
            "/api/backup/packages",
            "/api/backup/tree",
            "/api/backup/storage",
            "/api/backup/health",
            "/api/backup/schedule",
            "/api/backup/batches",
            "/api/backup/log",
        ):
            status, payload = service.handle_get(path, {})
            self.assertEqual(status, 200, path)
            self.assertTrue(payload.get("missing"), path)
            self.assertNotIn("reason", payload, path)
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        self.assertTrue(payload.get("missing"))
        status, payload = service.handle_get("/api/backup/runs", {})
        self.assertEqual(status, 200)
        self.assertEqual(payload.get("runs"), [])
        status, payload = service.handle_get("/api/backup/speed/dates", {})
        self.assertEqual(status, 200)
        self.assertEqual(payload.get("dates"), [])
        status, payload = service.handle_get(
            "/api/backup/speed", {"date": ["2026-11-23"]}
        )
        self.assertEqual(status, 404)

    def test_content_missing_field_is_not_mistaken_for_missing_file(self):
        """内容里本来就有 missing 字段（如 storage.remote.compare.missing）时照原样返回。"""
        path = self.status / "storage.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data["remote"]["compare"]["missing"] = ["full-photo-09"]
        path.write_text(json.dumps(data), encoding="utf-8")
        status, payload = self.get("/api/backup/storage")
        self.assertEqual(status, 200)
        self.assertNotIn("missing", payload)
        self.assertEqual(payload["remote"]["compare"]["missing"], ["full-photo-09"])

    def test_corrupt_files(self):
        json_paths = {
            "/api/backup/overview": self.status / "overview.json",
            "/api/backup/packages": self.status / "packages.json",
            "/api/backup/tree": self.status / "tree.json",
            "/api/backup/storage": self.status / "storage.json",
            "/api/backup/health": self.status / "health.json",
            "/api/backup/schedule": self.status / "schedule.json",
            "/api/backup/log": self.status / "log_tail.json",
            "/api/backup/batches": self.status / "batches.json",
        }
        for path, file_path in json_paths.items():
            file_path.write_bytes(b"{not valid json")
            status, payload = self.service.handle_get(path, {})
            self.assertEqual(status, 200, path)
            self.assertEqual(payload.get("error"), "状态文件损坏", path)

        (self.status / "runs.jsonl").write_bytes(b"\xff\xfe\x00broken")
        status, payload = self.service.handle_get("/api/backup/runs", {})
        self.assertEqual(status, 200)
        self.assertEqual(payload.get("error"), "状态文件损坏")

        (self.status / "speed" / "2026-11-21.json").write_bytes(b"[[[")
        status, payload = self.service.handle_get(
            "/api/backup/speed", {"date": ["2026-11-21"]}
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload.get("error"), "状态文件损坏")

    def test_oversized_files(self):
        big = b"{" + b" " * (backup.MAX_STATE_BYTES + 1)
        cases = [
            ("/api/backup/overview", self.status / "overview.json", {}),
            ("/api/backup/packages", self.status / "packages.json", {}),
            ("/api/backup/runs", self.status / "runs.jsonl", {}),
            (
                "/api/backup/speed",
                self.status / "speed" / "2026-11-24.json",
                {"date": ["2026-11-24"]},
            ),
        ]
        for path, file_path, query in cases:
            file_path.write_bytes(big)
            status, payload = self.service.handle_get(path, query)
            self.assertEqual(status, 500, path)
            self.assertIn("过大", payload.get("error", ""), path)
            file_path.unlink()

    def test_batches_versions_missing_is_ok(self):
        (self.status / "batches_versions.json").unlink()
        status, payload = self.get("/api/backup/batches")
        self.assertEqual(status, 200)
        self.assertEqual(payload["versions"], [])
        self.assertIsNone(payload["version"])

    def test_batches_versions_newest_id_wins(self):
        # 版本列表顺序反了也取最大 id 当当前版本
        path = self.status / "batches_versions.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["versions"].reverse()
        path.write_text(json.dumps(payload), encoding="utf-8")
        status, data = self.get("/api/backup/batches")
        self.assertEqual(status, 200)
        self.assertEqual(data["version"], "20261120-221000")

    # -- runs ----------------------------------------------------------------

    def make_runs_service(self, lines, now=FIXED_NOW):
        root = Path(self.tmp.name) / "runs"
        root.mkdir(exist_ok=True)
        (root / "runs.jsonl").write_text(
            "\n".join(json.dumps(item) for item in lines) + "\n", encoding="utf-8"
        )
        return backup.BackupService(
            str(root), str(self.requests), now_provider=lambda: now
        )

    def test_runs_days_filter_and_order(self):
        def run(run_id, ended):
            return {
                "id": run_id,
                "kind": "upload",
                "started_at": (ended - dt.timedelta(hours=1)).isoformat(),
                "ended_at": ended.isoformat(),
            }

        lines = [
            run("recent", FIXED_NOW - dt.timedelta(hours=1)),
            run("ten-days", FIXED_NOW - dt.timedelta(days=10)),
            run("forty-days", FIXED_NOW - dt.timedelta(days=40)),
        ]
        service = self.make_runs_service(lines)
        status, payload = service.handle_get("/api/backup/runs", {"days": ["30"]})
        self.assertEqual(status, 200)
        self.assertEqual([r["id"] for r in payload["runs"]], ["recent", "ten-days"])

        status, payload = service.handle_get("/api/backup/runs", {"days": ["1"]})
        self.assertEqual([r["id"] for r in payload["runs"]], ["recent"])

        # 非法/越界值：默认 30，越界夹到 400
        status, payload = service.handle_get("/api/backup/runs", {"days": ["abc"]})
        self.assertEqual(len(payload["runs"]), 2)
        status, payload = service.handle_get("/api/backup/runs", {"days": ["999"]})
        self.assertEqual(len(payload["runs"]), 3)
        status, payload = service.handle_get("/api/backup/runs", {"days": ["0"]})
        self.assertEqual(len(payload["runs"]), 1)

    def test_runs_skips_broken_lines(self):
        root = Path(self.tmp.name) / "runs-bad"
        root.mkdir()
        now = FIXED_NOW
        good = {
            "id": "ok",
            "started_at": now.isoformat(),
            "ended_at": now.isoformat(),
        }
        (root / "runs.jsonl").write_bytes(
            (
                "\n"
                + json.dumps(good)
                + "\n{broken json\n[]\n\n"
                + json.dumps({"id": "older", "ended_at": (now - dt.timedelta(days=2)).isoformat()})
                + "\n"
            ).encode("utf-8")
        )
        service = backup.BackupService(
            str(root), str(self.requests), now_provider=lambda: now
        )
        status, payload = service.handle_get("/api/backup/runs", {"days": ["30"]})
        self.assertEqual(status, 200)
        self.assertEqual([r["id"] for r in payload["runs"]], ["ok", "older"])

    def test_speed_date_validation(self):
        for value in ("", "2026-1-1", "../x", "2026-02-30", "20261123"):
            status, payload = self.get("/api/backup/speed", {"date": [value]})
            self.assertEqual(status, 400, value)
            self.assertIn("error", payload)
        status, payload = self.get("/api/backup/speed", {})
        self.assertEqual(status, 400)
        status, payload = self.get("/api/backup/speed", {"date": ["2026-11-20"]})
        self.assertEqual(status, 404)

    # -- overview 离线 / 比例 ------------------------------------------------

    def offline_service(self, generated, heartbeat, *, ratio=None):
        set_overview_times(self.status, generated=generated, heartbeat=heartbeat)
        return backup.BackupService(
            str(self.status),
            str(self.requests),
            ratio_provider=ratio,
            now_provider=lambda: FIXED_NOW,
        )

    def test_overview_offline_by_heartbeat(self):
        service = self.offline_service(
            FIXED_NOW - dt.timedelta(seconds=10),
            FIXED_NOW - dt.timedelta(seconds=3600),
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        agent = [i for i in payload["health"]["items"] if i["key"] == "agent"][0]
        self.assertEqual(agent["level"], "red")
        self.assertIn("调度器离线", agent["text"])
        self.assertIn("最后心跳", agent["text"])
        self.assertEqual(payload["health"]["overall"], "red")

    def test_overview_offline_by_generated_at_even_if_heartbeat_fresh(self):
        service = self.offline_service(
            FIXED_NOW - dt.timedelta(seconds=300),
            FIXED_NOW - dt.timedelta(seconds=10),
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        agent = [i for i in payload["health"]["items"] if i["key"] == "agent"][0]
        self.assertEqual(agent["level"], "red")

    def test_overview_online_within_180_seconds(self):
        service = self.offline_service(
            FIXED_NOW - dt.timedelta(seconds=170),
            FIXED_NOW - dt.timedelta(seconds=169),
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        agent = [i for i in payload["health"]["items"] if i["key"] == "agent"][0]
        self.assertEqual(agent["level"], "green")
        # 原文件 overall 是 red（batches 项），不因为在线就改
        self.assertEqual(payload["health"]["overall"], "red")

    def test_overview_offline_without_any_timestamps(self):
        path = self.status / "overview.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data["generated_at"] = None
        data["agent"]["heartbeat_at"] = None
        path.write_text(json.dumps(data), encoding="utf-8")
        service = backup.BackupService(
            str(self.status),
            str(self.requests),
            now_provider=lambda: FIXED_NOW,
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        agent = [i for i in payload["health"]["items"] if i["key"] == "agent"][0]
        self.assertEqual(agent["level"], "red")
        self.assertIn("未知", agent["text"])

    def test_overview_offline_adds_agent_item_when_missing(self):
        path = self.status / "overview.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data["health"]["items"] = [
            item for item in data["health"]["items"] if item["key"] != "agent"
        ]
        path.write_text(json.dumps(data), encoding="utf-8")
        set_overview_times(
            self.status,
            generated=FIXED_NOW - dt.timedelta(hours=1),
            heartbeat=FIXED_NOW - dt.timedelta(hours=1),
        )
        service = backup.BackupService(
            str(self.status), str(self.requests), now_provider=lambda: FIXED_NOW
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        agent = [i for i in payload["health"]["items"] if i["key"] == "agent"]
        self.assertEqual(len(agent), 1)
        self.assertEqual(agent[0]["level"], "red")
        self.assertIn("red", payload["health"]["overall"])

    def test_overview_ratio_injection(self):
        ratio = {"today": 4.1, "month": 6.2, "target": 4}
        service = backup.BackupService(
            str(self.status),
            str(self.requests),
            ratio_provider=lambda: ratio,
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        self.assertEqual(payload["ratio"], ratio)

    def test_overview_ratio_provider_error_is_swallowed(self):
        def boom():
            raise RuntimeError("统计模块炸了")

        service = backup.BackupService(
            str(self.status), str(self.requests), ratio_provider=boom
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        self.assertIsNone(payload["ratio"])

    def test_overview_missing_still_has_ratio(self):
        root = Path(self.tmp.name) / "empty2"
        root.mkdir()
        service = backup.BackupService(
            str(root),
            str(self.requests),
            ratio_provider=lambda: {"today": 1.0, "month": 2.0, "target": 3},
        )
        status, payload = service.handle_get("/api/backup/overview", {})
        self.assertEqual(status, 200)
        self.assertTrue(payload["missing"])
        self.assertEqual(payload["ratio"]["target"], 3)

    # -- 缓存 ----------------------------------------------------------------

    def test_cache_invalidates_by_mtime_and_ttl(self):
        clock = [1000.0]
        service = backup.BackupService(
            str(self.status),
            str(self.requests),
            monotonic=lambda: clock[0],
        )
        path = self.status / "packages.json"
        path.write_text(json.dumps({"schema": 1, "tag": 1}), encoding="utf-8")
        status, payload = service.handle_get("/api/backup/packages", {})
        self.assertEqual(payload["tag"], 1)

        # 内容变了但 mtime 不变：缓存期内仍返回旧值
        stat = os.stat(path)
        path.write_text(json.dumps({"schema": 1, "tag": 2}), encoding="utf-8")
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        status, payload = service.handle_get("/api/backup/packages", {})
        self.assertEqual(payload["tag"], 1)

        # 过了 5 秒 TTL 重新读取
        clock[0] += backup.CACHE_TTL + 0.1
        status, payload = service.handle_get("/api/backup/packages", {})
        self.assertEqual(payload["tag"], 2)

        # mtime 变化立即失效，即使还在 TTL 内
        clock[0] += 0.1
        path.write_text(json.dumps({"schema": 1, "tag": 3}), encoding="utf-8")
        status, payload = service.handle_get("/api/backup/packages", {})
        self.assertEqual(payload["tag"], 3)

    # -- 请求回执 ------------------------------------------------------------

    def test_request_status_pending_done_unknown(self):
        request_id = "20261123-120000-a1b2c3d4"
        status, payload = self.get("/api/backup/request/" + request_id)
        self.assertEqual(status, 404)
        self.assertEqual(payload["status"], "unknown")

        (self.requests / (request_id + ".json")).write_text("{}", encoding="utf-8")
        status, payload = self.get("/api/backup/request/" + request_id)
        self.assertEqual(status, 200)
        self.assertEqual(payload, {"status": "pending"})

        done = self.requests / "done"
        done.mkdir()
        (done / (request_id + ".json")).write_text("{}", encoding="utf-8")
        status, payload = self.get("/api/backup/request/" + request_id)
        self.assertEqual(payload, {"status": "pending"})

        receipt = {"schema": 1, "id": request_id, "status": "done", "message": "已执行"}
        (done / (request_id + ".result.json")).write_text(
            json.dumps(receipt, ensure_ascii=False), encoding="utf-8"
        )
        status, payload = self.get("/api/backup/request/" + request_id)
        self.assertEqual(status, 200)
        self.assertEqual(payload["status"], "done")
        self.assertEqual(payload["message"], "已执行")

        # 损坏的回执给可读错误，而不是 500
        (done / (request_id + ".result.json")).write_bytes(b"{")
        status, payload = self.get("/api/backup/request/" + request_id)
        self.assertEqual(status, 200)
        self.assertEqual(payload["status"], "error")

    def test_request_id_validation(self):
        for value in (
            "abc",
            "20261123-120000-A1B2C3D4",
            "20261123-120000-a1b2c3d",
            "20261332-120000-a1b2c3d4",
            "../20261123-120000-a1b2c3d4",
        ):
            status, payload = self.get("/api/backup/request/" + value)
            self.assertEqual(status, 400, value)


class FakeHandler:
    """给 handle_post 用的最小 handler 替身。"""

    def __init__(self, headers, body=b"", client_ip="192.168.2.50"):
        self.headers = headers
        self.client_address = (client_ip, 12345)
        self.rfile = _BytesReader(body)


class _BytesReader:
    def __init__(self, data):
        self._data = data

    def read(self, length=-1):
        if length < 0:
            length = len(self._data)
        chunk = self._data[:length]
        self._data = self._data[length:]
        return chunk


class PostServiceTests(unittest.TestCase):
    """直接调用 handle_post，覆盖与 HTTP 无关的逻辑。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.requests = root / "requests"
        self.requests.mkdir()
        self.service = backup.BackupService(str(root / "status"), str(self.requests))

    def handler(self, payload, *, origin="http://nas:8686", content_type="application/json",
                client_ip="192.168.2.50", referer=None):
        body = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        headers = {
            "Host": "nas:8686",
            "Content-Type": content_type,
            "Content-Length": str(len(body)),
        }
        if origin is not None:
            headers["Origin"] = origin
        if referer is not None:
            headers["Referer"] = referer
        return FakeHandler(headers, body, client_ip)

    def post(self, payload, **kwargs):
        return self.service.handle_post(self.handler(payload, **kwargs), "/api/backup/request")

    def request_files(self):
        return sorted(self.requests.glob("*.json"))

    def test_success_writes_request_file(self):
        status, payload = self.post(
            {"action": "ack_alert", "params": {"alert_id": "x:y", "hours": 2}}
        )
        self.assertEqual(status, 202, payload)
        request_id = payload["id"]
        self.assertRegex(request_id, r"^\d{8}-\d{6}-[0-9a-f]{8}$")
        self.assertEqual(payload["status"], "pending")
        files = self.request_files()
        self.assertEqual(len(files), 1)
        self.assertEqual(files[0].name, request_id + ".json")
        data = json.loads(files[0].read_text(encoding="utf-8"))
        self.assertEqual(data["schema"], 1)
        self.assertEqual(data["id"], request_id)
        self.assertEqual(data["action"], "ack_alert")
        self.assertEqual(data["params"], {"alert_id": "x:y", "hours": 2})
        self.assertEqual(data["from_ip"], "192.168.2.50")
        self.assertLessEqual(len(data["ua"]), 120)
        self.assertIsNotNone(backup.parse_iso(data["at"]))
        # 原子写：不残留 .tmp
        self.assertEqual(list(self.requests.glob("*.tmp")), [])
        self.assertFalse(list(self.requests.glob("*.json.tmp")))

    def test_referer_only_allowed(self):
        status, payload = self.post(
            {"action": "run_path_check", "params": {}}, origin=None,
            referer="http://nas:8686/index.html",
        )
        self.assertEqual(status, 202, payload)

    def test_cross_site_rejected_and_nothing_written(self):
        status, payload = self.post(
            {"action": "run_path_check", "params": {}}, origin="http://evil.example"
        )
        self.assertEqual(status, 403)
        self.assertIn("跨站", payload["error"])
        self.assertEqual(self.request_files(), [])

    def test_missing_origin_and_referer_rejected(self):
        status, payload = self.post(
            {"action": "run_path_check", "params": {}}, origin=None
        )
        self.assertEqual(status, 403)
        self.assertIn("Origin", payload["error"])

    def test_origin_null_rejected(self):
        status, _payload = self.post(
            {"action": "run_path_check", "params": {}}, origin="null"
        )
        self.assertEqual(status, 403)

    def test_wrong_content_type_rejected(self):
        status, payload = self.post(
            {"action": "run_path_check", "params": {}}, content_type="text/plain"
        )
        self.assertEqual(status, 415)

    def test_invalid_json_rejected(self):
        status, payload = self.post(b"{oops")
        self.assertEqual(status, 400)
        self.assertIn("JSON", payload["error"])

    def test_non_object_body_rejected(self):
        status, payload = self.post(b"[]")
        self.assertEqual(status, 400)

    def test_unknown_action_rejected(self):
        status, payload = self.post({"action": "rm_rf", "params": {}})
        self.assertEqual(status, 400)
        self.assertIn("未知操作", payload["error"])

    def test_invalid_params_rejected_with_chinese_reason(self):
        status, payload = self.post(
            {"action": "ack_alert", "params": {"alert_id": "x:y", "hours": 0}}
        )
        self.assertEqual(status, 400)
        self.assertIn("hours", payload["error"])

    def test_missing_request_dir_returns_503(self):
        service = backup.BackupService(
            str(self.tmp.name), str(Path(self.tmp.name) / "requests-missing")
        )
        status, payload = service.handle_post(
            self.handler({"action": "run_path_check", "params": {}}),
            "/api/backup/request",
        )
        self.assertEqual(status, 503)
        self.assertIn("未连接", payload["error"])

    def test_pending_backlog_returns_503(self):
        for index in range(backup.PENDING_LIMIT + 1):
            name = "20261123-1200%02d-%08x.json" % (index % 60, index)
            (self.requests / name).write_text("{}", encoding="utf-8")
        status, payload = self.post({"action": "run_path_check", "params": {}})
        self.assertEqual(status, 503)
        self.assertIn("还没处理完", payload["error"])

    def test_pending_exactly_limit_is_allowed(self):
        for index in range(backup.PENDING_LIMIT):
            name = "20261123-1200%02d-%08x.json" % (index % 60, index)
            (self.requests / name).write_text("{}", encoding="utf-8")
        status, payload = self.post({"action": "run_path_check", "params": {}})
        self.assertEqual(status, 202, payload)

    def test_rate_limit_per_ip(self):
        for _ in range(backup.POST_RATE_LIMIT):
            status, payload = self.post(
                {"action": "run_path_check", "params": {}},
                client_ip="192.168.2.60",
            )
            self.assertEqual(status, 202, payload)
        status, payload = self.post(
            {"action": "run_path_check", "params": {}}, client_ip="192.168.2.60"
        )
        self.assertEqual(status, 429)
        # 另一个 IP 不受影响
        status, payload = self.post(
            {"action": "run_path_check", "params": {}}, client_ip="192.168.2.61"
        )
        self.assertEqual(status, 202, payload)

    def test_body_too_large(self):
        body = b"x" * (backup.MAX_REQUEST_BYTES + 1)
        status, payload = self.post(body)
        self.assertEqual(status, 413)

    def test_ua_truncated_to_120(self):
        handler = self.handler({"action": "run_path_check", "params": {}})
        handler.headers["User-Agent"] = "A" * 500
        status, payload = self.service.handle_post(handler, "/api/backup/request")
        self.assertEqual(status, 202)
        data = json.loads(self.request_files()[0].read_text(encoding="utf-8"))
        self.assertEqual(len(data["ua"]), 120)

    def test_set_schedule_written_through(self):
        schedule = self.service_sample_schedule()
        status, payload = self.post({"action": "set_schedule", "params": {"schedule": schedule}})
        self.assertEqual(status, 202, payload)
        data = json.loads(self.request_files()[0].read_text(encoding="utf-8"))
        self.assertEqual(data["action"], "set_schedule")
        self.assertEqual(data["params"]["schedule"]["upload"]["start"], "01:00")

    def service_sample_schedule(self):
        return {
            "upload": {"enabled": True, "start": "01:00", "max_hours": 7,
                       "bwlimit": "", "days": [1, 2, 3, 4, 5, 6, 7], "max_packages": 2},
            "pack": {"enabled": True, "start": "20:00", "days": [1, 2, 3, 4, 5, 6, 7],
                     "max_pending": 2},
            "inc": {"enabled": False, "day_of_month": 1, "start": "20:00"},
            "remote_list": {"enabled": False, "weekday": 7, "start": "12:00"},
            "spotcheck": {"enabled": False, "weekday": 7, "nth": 1, "start": "10:00"},
            "pause_until": None,
            "paused_forever": False,
        }

    def test_apply_batches_written_through(self):
        batches = {"shares": ["photo"], "full": {"full-photo-01": ["photo/album_a"]}}
        status, payload = self.post(
            {
                "action": "apply_batches",
                "params": {"batches": batches, "base_version": "20261123-045700"},
            }
        )
        self.assertEqual(status, 202, payload)
        data = json.loads(self.request_files()[0].read_text(encoding="utf-8"))
        self.assertEqual(data["params"]["base_version"], "20261123-045700")

    def test_batches_overlap_rejected(self):
        batches = {"shares": ["photo"], "full": {"full-photo-01": ["photo", "photo/album_a"]}}
        status, payload = self.post({"action": "validate_batches", "params": {"batches": batches}})
        self.assertEqual(status, 400)
        self.assertIn("重叠", payload["error"])

    def test_unknown_path_404(self):
        handler = self.handler({"action": "run_path_check", "params": {}})
        status, payload = self.service.handle_post(handler, "/api/backup/other")
        self.assertEqual(status, 404)


class HttpBackupTests(unittest.TestCase):
    """通过真实 HTTP 服务验证鉴权、路由和原有 API 不受影响。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.status_dir = copy_status(root / "status")
        self.request_dir = root / "requests"
        self.request_dir.mkdir()
        self.data_dir = str(root / "data")
        os.makedirs(self.data_dir)
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["running"] = False
        config["sources"] = [
            {"url": "http://127.0.0.1:9/never", "enabled": False, "max_rate_mbps": 0}
        ]
        with open(
            os.path.join(self.data_dir, "config.json"), "w", encoding="utf-8"
        ) as fh:
            json.dump(config, fh)
        self.app = traffic.TrafficApp(
            self.data_dir,
            str(APP_DIR / "index.html"),
            port=0,
            bind_host="127.0.0.1",
        )
        self.app.backup = backup.BackupService(
            str(self.status_dir),
            str(self.request_dir),
            ratio_provider=self.app.backup_ratio,
        )
        self.httpd = self.app.create_http_server()
        self.thread = threading.Thread(
            target=self.httpd.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self.app.start()
        self.thread.start()
        self.base = "http://127.0.0.1:%d" % self.app.port

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)
        self.app.stop()

    def request(self, method, path, payload=None, headers=None, raw_body=None):
        data = None
        request_headers = dict(headers or {})
        if raw_body is not None:
            data = raw_body
        elif payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            request_headers.setdefault("Content-Type", "application/json")
        request = urllib.request.Request(
            self.base + path, data=data, method=method, headers=request_headers
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return response.status, response.read(), dict(response.headers)
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read(), dict(exc.headers)

    def post(self, payload, headers=None, raw_body=None):
        merged = {"Origin": self.base}
        merged.update(headers or {})
        return self.request(
            "POST", "/api/backup/request", payload=payload,
            headers=merged, raw_body=raw_body,
        )

    def test_overview_over_http(self):
        status, body, headers = self.request("GET", "/api/backup/overview")
        self.assertEqual(status, 200)
        self.assertIn("application/json", headers.get("Content-Type", ""))
        data = json.loads(body)
        self.assertEqual(data["schema"], 1)
        self.assertIn("ratio", data)
        self.assertEqual(data["ratio"]["target"], 3.0)
        self.assertIsNone(data["ratio"]["today"])

    def test_all_get_routes_over_http(self):
        paths = [
            "/api/backup/packages",
            "/api/backup/runs?days=30",
            "/api/backup/speed?date=2026-11-23",
            "/api/backup/speed/dates",
            "/api/backup/tree",
            "/api/backup/storage",
            "/api/backup/health",
            "/api/backup/schedule",
            "/api/backup/batches",
            "/api/backup/log",
        ]
        for path in paths:
            status, body, _headers = self.request("GET", path)
            self.assertEqual(status, 200, path)
            self.assertIsInstance(json.loads(body), dict, path)

    def test_post_then_poll_receipt_over_http(self):
        status, body, _headers = self.post(
            {"action": "test_notify", "params": {}}
        )
        self.assertEqual(status, 202, body)
        data = json.loads(body)
        request_id = data["id"]

        status, body, _headers = self.request(
            "GET", "/api/backup/request/" + request_id
        )
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "pending")

        done = self.request_dir / "done"
        done.mkdir()
        (done / (request_id + ".result.json")).write_text(
            json.dumps({"schema": 1, "id": request_id, "status": "done",
                        "message": "已发送测试通知", "finished_at": "2026-11-23T12:00:05+08:00"},
                       ensure_ascii=False),
            encoding="utf-8",
        )
        status, body, _headers = self.request(
            "GET", "/api/backup/request/" + request_id
        )
        self.assertEqual(json.loads(body)["status"], "done")

    def test_post_without_origin_gets_403(self):
        status, body, _headers = self.request(
            "POST",
            "/api/backup/request",
            payload={"action": "test_notify", "params": {}},
        )
        self.assertEqual(status, 403)

    def test_post_wrong_content_type_gets_415(self):
        status, _body, _headers = self.request(
            "POST",
            "/api/backup/request",
            raw_body=b'{"action":"test_notify","params":{}}',
            headers={"Origin": self.base, "Content-Type": "text/plain"},
        )
        self.assertEqual(status, 415)

    def test_post_requires_login(self):
        """开了网页登录：网盘备份接口未登录 401；登录后（有效 cookie）能提交请求。"""

        class StubAuth:
            def current_user(self, handler):
                if "dl_sid=good" in (handler.headers.get("Cookie") or ""):
                    return "admin", "local"
                return None, ""

        self.app.auth = StubAuth()
        status, _body, _headers = self.request("GET", "/api/backup/overview")
        self.assertEqual(status, 401)
        status, _body, _headers = self.request(
            "POST",
            "/api/backup/request",
            payload={"action": "test_notify", "params": {}},
            headers={"Origin": self.base},
        )
        self.assertEqual(status, 401)
        status, body, _headers = self.request(
            "POST",
            "/api/backup/request",
            payload={"action": "test_notify", "params": {}},
            headers={"Origin": self.base, "Cookie": "dl_sid=good"},
        )
        self.assertEqual(status, 202, body)

    def test_backup_unavailable_returns_503(self):
        self.app.backup = None
        status, _body, _headers = self.request("GET", "/api/backup/overview")
        self.assertEqual(status, 503)
        status, body, _headers = self.request("GET", "/api/status")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["state"], "stopped")

    def test_backup_exception_does_not_break_other_apis(self):
        class Boom:
            def handle_get(self, path, query):
                raise RuntimeError("boom")

            def handle_post(self, handler, path):
                raise RuntimeError("boom")

        self.app.backup = Boom()
        status, _body, _headers = self.request("GET", "/api/backup/overview")
        self.assertEqual(status, 500)
        status, _body, _headers = self.request("GET", "/api/config")
        self.assertEqual(status, 200)
        status, _body, _headers = self.request("GET", "/api/status")
        self.assertEqual(status, 200)

    def test_missing_scheduler_over_http(self):
        self.app.backup = backup.BackupService(
            str(Path(self.tmp.name) / "none-status"),
            str(Path(self.tmp.name) / "none-requests"),
        )
        status, body, _headers = self.request("GET", "/api/backup/overview")
        self.assertEqual(status, 200)
        data = json.loads(body)
        self.assertTrue(data["missing"])
        self.assertEqual(data["reason"], "未连接调度器")
        status, _body, _headers = self.request("GET", "/api/status")
        self.assertEqual(status, 200)


class RatioTests(unittest.TestCase):
    """刷下行自己的比例读数（给网盘备份页签顶部用）。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.data_dir = str(Path(self.tmp.name) / "data")
        os.makedirs(self.data_dir)
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["running"] = False
        config["sources"] = []
        with open(
            os.path.join(self.data_dir, "config.json"), "w", encoding="utf-8"
        ) as fh:
            json.dump(config, fh)
        # 不调用 start()：不要线程，只测读数。
        self.app = traffic.TrafficApp(
            self.data_dir, str(APP_DIR / "index.html"), port=0
        )

    def test_ratio_math(self):
        today = traffic.history_day(traffic.now_local())
        with self.app.stats._lock:
            self.app.stats._rx_bytes = 300
            self.app.stats._tx_bytes = 100
            self.app.stats._daily.clear()
            previous = today - dt.timedelta(days=1)
            self.app.stats._daily[previous.isoformat()] = {
                "rx_bytes": 300,
                "tx_bytes": 100,
                "prog_bytes": 0,
            }
        self.app._network_available = True
        ratio = self.app.backup_ratio()
        self.assertEqual(ratio["today"], 3.0)
        self.assertEqual(ratio["month"], 3.0)
        self.assertEqual(ratio["target"], 3.0)

    def test_ratio_without_network_data(self):
        self.app._network_available = False
        ratio = self.app.backup_ratio()
        self.assertIsNone(ratio["today"])
        self.assertIsNone(ratio["month"])
        self.assertEqual(ratio["target"], 3.0)


if __name__ == "__main__":
    unittest.main()
