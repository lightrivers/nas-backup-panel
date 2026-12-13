"""直播源本地集成测试（v1.2）：完整程序 + 假 B 站（含按码率推送的 FLV）。

场景：3 个直播间 + 1 个录播视频，总限速 3 MB/s 跑 20 秒；然后让 1 个直播间
“下播”、地址“临近过期”，最后停止/恢复，检查连接开关。全程 127.0.0.1，不联外网。
"""

import copy
import datetime as dt
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "app"
sys.path.insert(0, str(APP_DIR))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import traffic  # noqa: E402
from bili_fake import FakeBili  # noqa: E402

BV = "BV1GJ411x7h7"
ENV_KEYS = (
    "BILI_API_BASE",
    "BILI_PASSPORT_BASE",
    "BILI_WEB_BASE",
    "BILI_LIVE_BASE",
    "BILI_LIVE_WEB_BASE",
)
PATCHED = {
    "BILI_API_MIN_INTERVAL": 0.05,
    "BILI_PLAYURL_RETRY_INTERVAL": 0.5,
    "BILI_READ_WINDOW": 8 * traffic.MIB,
    "LIVE_REFRESH_MARGIN": 5,          # 5 秒内到期就换流（默认 180 秒）
    "LIVE_RECONNECT_DELAY": 1.0,
    "LIVE_CANDIDATE_TTL": 1.0,
    "LIVE_SWAP_RETRY": 0.5,
}


class LiveIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = self.tmp.name
        self.fake_ctx = FakeBili()
        self.fake = self.fake_ctx.__enter__()
        self.base_api = self.fake_ctx.base
        self._old_env = {key: os.environ.get(key) for key in ENV_KEYS}
        os.environ.update(self.fake_ctx.env())
        self._saved = {key: getattr(traffic, key) for key in PATCHED}
        for key, value in PATCHED.items():
            setattr(traffic, key, value)
        self.bodies = []
        self.app = None
        self.httpd = None
        self.thread = None
        self.base_url = ""

    def tearDown(self):
        if self.httpd is not None:
            self.httpd.shutdown()
            self.httpd.server_close()
        if self.thread is not None:
            self.thread.join(timeout=3)
        if self.app is not None:
            self.app.stop()
        for key, value in self._saved.items():
            setattr(traffic, key, value)
        for key, value in self._old_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        self.fake_ctx.__exit__(None, None, None)
        self.tmp.cleanup()

    # -- 辅助 -------------------------------------------------------------
    def request(self, method, path, payload=None):
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base_url + path, data=data, method=method, headers=headers
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as response:
                body = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8")
        self.bodies.append(body)
        return body

    def status(self):
        return json.loads(self.request("GET", "/api/status"))

    def wait_for(self, predicate, timeout=30.0, interval=0.2):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(interval)
        return None

    def start_app(self):
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config.update(
            {
                "running": True,
                "max_rate_mbps": 3,
                "connections": 4,
                "daily_cap_gb": 0,
                "windows": [{"start": "00:00", "end": "24:00"}],
                "cycle": {"enabled": False, "run_hours": 5.5, "pause_hours": 0.5},
                "sources": [],
                "bilibili": {"enabled": True, "heartbeat": False, "videos": []},
                "live": {
                    "enabled": True,
                    "max_rooms": 3,
                    "prefer_codec": "hevc",
                    "min_qn": 250,
                    "rooms": [
                        {"room_id": 5001, "enabled": True, "note": "一号"},
                        {"room_id": 5002, "enabled": True, "note": "二号"},
                        {"room_id": 5003, "enabled": True, "note": "三号"},
                    ],
                    "autofill": {
                        "enabled": True,
                        "parent_area_ids": [2],
                        "exclude_room_ids": [],
                    },
                },
            }
        )
        config["ratio_mode"]["enabled"] = False
        with open(os.path.join(self.data_dir, "config.json"), "w", encoding="utf-8") as fh:
            json.dump(config, fh, ensure_ascii=False)
        self.app = traffic.TrafficApp(
            self.data_dir, str(APP_DIR / "index.html"), bind_host="127.0.0.1", port=0
        )
        self.httpd = self.app.create_http_server()
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.app.start()
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.app.port}"

    def login(self):
        start = json.loads(self.request("POST", "/api/bili/login/start"))
        self.assertTrue(start["qr_url"], start)
        for _ in range(6):
            poll = json.loads(
                self.request("GET", f"/api/bili/login/poll?key={start['key']}")
            )
            if poll["state"] == "success":
                return
            time.sleep(0.05)
        self.fail("扫码登录没有成功")

    @staticmethod
    def live_bytes(status):
        return sum(item["total_bytes"] for item in status["live"]["active"])

    @staticmethod
    def rec_bytes(status):
        return sum(
            item["total_bytes"]
            for item in status["sources"]
            if item.get("type") == "bilibili"
        )

    def active_rooms(self):
        return {item["room_id"] for item in self.status()["live"]["active"]}

    # -- 主流程 -----------------------------------------------------------
    def test_live_api_contract(self):
        self.start_app()
        areas = json.loads(self.request("GET", "/api/live/areas"))
        self.assertIsNone(areas["error"])
        self.assertEqual(
            {item["id"]: item["name"] for item in areas["areas"]},
            {2: "网游", 3: "手游", 1: "娱乐"},
        )

        all_rooms = json.loads(self.request("GET", "/api/live/candidates?page=1"))
        self.assertIsNone(all_rooms["error"])
        self.assertEqual(len(all_rooms["rooms"]), 5)
        self.assertEqual(
            sorted(all_rooms["rooms"], key=lambda item: -item["online"])[0]["room_id"],
            5001,
        )
        for item in all_rooms["rooms"]:
            self.assertEqual(
                sorted(item), ["area", "online", "room_id", "title", "uname"]
            )

        parent = json.loads(
            self.request("GET", "/api/live/candidates?parent_area_id=3&page=1")
        )
        self.assertIsNone(parent["error"])
        self.assertEqual([item["room_id"] for item in parent["rooms"]], [5002])

        probe = json.loads(
            self.request("POST", "/api/live/probe", {"room": "https://live.bilibili.com/5001"})
        )
        self.assertIsNone(probe["error"], probe)
        self.assertEqual(probe["room_id"], 5001)
        self.assertEqual(probe["title"], "直播一号")
        self.assertEqual(probe["uname"], "主播甲")
        self.assertEqual(probe["area"], "网游")
        self.assertEqual(probe["live_status"], 1)
        self.assertEqual(probe["max_qn"], 10000)
        self.assertEqual(probe["max_qn_desc"], "原画")
        self.assertEqual(probe["current_qn"], 10000)
        self.assertEqual(probe["codecs"], ["hevc", "avc"])

        bad = json.loads(
            self.request("POST", "/api/live/probe", {"room": "https://example.com/1"})
        )
        self.assertIn("B 站", bad["error"] or "")

        status = self.status()
        for key in ("rate_mbps", "active", "rooms", "last_error"):
            self.assertIn(key, status["live"])
        self.assertEqual(len(status["live"]["rooms"]), 3)
        for item in status["live"]["rooms"]:
            self.assertEqual(sorted(item), ["last_error", "note", "room_id", "state"])

    def test_live_shares_bandwidth_with_recording(self):
        self.start_app()
        self.login()
        config = json.loads(self.request("GET", "/api/config"))
        config["bilibili"]["videos"] = [{"bvid": BV, "enabled": True, "note": ""}]
        self.request("POST", "/api/config", config)

        ready = self.wait_for(
            lambda: (
                len(self.status()["live"]["active"]) >= 3
                and any(
                    item.get("cid") and item.get("qn_label")
                    for item in self.status()["sources"]
                )
            ),
            timeout=40.0,
        )
        self.assertTrue(ready, "直播 3 路或录播源没有就绪")
        print("\n[直播集成] 3 路直播 + 1 路录播已就绪，开始计时 20 秒")
        time.sleep(8.0)  # 等令牌桶按直播速率扣减稳定（每 5 秒采样一次）

        start = self.status()
        live0, rec0 = self.live_bytes(start), self.rec_bytes(start)
        prog0 = start["today"]["prog_bytes"]
        started = time.monotonic()
        time.sleep(20.0)
        end = self.status()
        elapsed = time.monotonic() - started
        live_rate = (self.live_bytes(end) - live0) / traffic.MIB / elapsed
        rec_rate = (self.rec_bytes(end) - rec0) / traffic.MIB / elapsed
        total_rate = (end["today"]["prog_bytes"] - prog0) / traffic.MIB / elapsed
        print(
            f"[直播集成] 直播 {live_rate:.3f} MB/s，录播 {rec_rate:.3f} MB/s，"
            f"合计 {total_rate:.3f} MB/s（{elapsed:.2f}s，目标总限速 3 MB/s）"
        )
        self.assertGreaterEqual(live_rate, 1.5 * 0.9, live_rate)
        self.assertLessEqual(live_rate, 1.5 * 1.1, live_rate)
        self.assertGreaterEqual(rec_rate, 1.5 * 0.9, rec_rate)
        self.assertLessEqual(rec_rate, 1.5 * 1.1, rec_rate)
        self.assertLessEqual(total_rate, 3.3, total_rate)
        self.assertEqual(len(end["live"]["active"]), 3)
        self.assertEqual(
            {item["origin"] for item in end["live"]["active"]}, {"manual"}
        )
        for item in end["live"]["active"]:
            self.assertTrue(item["qn_desc"])
            self.assertTrue(item["url_expires"])
        codecs = {item["room_id"]: item["codec"] for item in end["live"]["active"]}
        # 5001 同时有 hevc/avc → 按偏好选 hevc；5002/5003 只有 avc
        self.assertEqual(codecs[5001], "hevc")
        self.assertEqual(codecs[5002], "avc")
        self.assertEqual(codecs[5003], "avc")

        # 1) 中途让 5002 下播：10–20 秒内自动补位到候选房间
        # 1) 中途让 5002 下播：10–20 秒内自动补位到候选房间
        offline_at = time.monotonic()
        self.fake.set_live_status(5002, 0)
        replaced = self.wait_for(
            lambda: 5002 not in self.active_rooms()
            and bool(self.active_rooms() - {5001, 5002, 5003}),
            timeout=20.0,
            interval=0.2,
        )
        filler = self.active_rooms() - {5001, 5002, 5003}
        print(
            f"[直播集成] 5002 下播后 {time.monotonic() - offline_at:.1f}s "
            f"补位到 {sorted(filler)}"
        )
        self.assertTrue(replaced, "下播后没有自动补位")
        snapshot = self.status()["live"]
        manual_states = {
            item["room_id"]: item["state"] for item in snapshot["rooms"]
        }
        self.assertEqual(manual_states[5002], "offline")
        added = self.app.live._rooms[sorted(filler)[0]]
        self.assertEqual(added.origin, "auto")

        # 2) 地址临近过期：无缝换流，期间该房间累计字节持续增长
        target_room = 5003
        self.fake.live_url_ttl = 8
        # 把当前地址的过期时间改到 2 秒后（模拟“临近过期”），管理器应主动换流
        room = self.app.live._rooms[target_room]
        room.stream.expires = traffic.now_local() + dt.timedelta(seconds=2)
        conns_before = self.fake.live_room_conns.get(target_room, 0)
        samples = []
        swap_deadline = time.monotonic() + 10.0
        while time.monotonic() < swap_deadline:
            item = next(
                (
                    entry
                    for entry in self.status()["live"]["active"]
                    if entry["room_id"] == target_room
                ),
                None,
            )
            if item is not None:
                samples.append(item["total_bytes"])
            time.sleep(0.3)
        self.assertGreater(len(samples), 20)
        self.assertEqual(samples, sorted(samples), "换流期间累计字节出现回退")
        self.assertGreater(samples[-1] - samples[0], 2 * traffic.MIB)
        conns_after = self.fake.live_room_conns.get(target_room, 0)
        print(
            f"[直播集成] 临近过期 10s 内 5003 连接数 {conns_before} → {conns_after}，"
            f"累计字节 {samples[0]} → {samples[-1]}"
        )
        self.assertGreater(conns_after, conns_before, "没有发生换流")

        # 3) 停止：直播连接全部关闭；恢复：重新挂上
        self.request("POST", "/api/control", {"running": False})
        closed = self.wait_for(lambda: self.fake.live_streams == 0, timeout=8.0)
        stopped = self.status()
        print(
            f"[直播集成] 停止后服务端打开的 FLV 连接数 = {self.fake.live_streams}，"
            f"active = {len(stopped['live']['active'])}"
        )
        self.assertTrue(closed, f"停止后仍有 {self.fake.live_streams} 条直播连接")
        self.assertEqual(stopped["state"], "stopped")
        self.assertEqual(stopped["live"]["active"], [])

        self.request("POST", "/api/control", {"running": True})
        resumed = self.wait_for(
            lambda: len(self.status()["live"]["active"]) >= 3, timeout=30.0
        )
        print(
            f"[直播集成] 恢复后 FLV 连接数 = {self.fake.live_streams}，"
            f"active = {sorted(self.active_rooms())}"
        )
        if not resumed:
            state = self.status()
            print(
                "[直播集成] 诊断：state=%s reason=%s live=%s last_error=%s rooms=%s"
                % (
                    state["state"],
                    state["reason"],
                    state["live"]["active"],
                    state["live"]["last_error"],
                    state["live"]["rooms"],
                )
            )
            print(
                "[直播集成] 诊断：can_transfer=%s gate=%s calls=%s"
                % (
                    self.app.can_transfer(),
                    self.app.live.gate_open(),
                    len(self.fake.live_playinfo_calls),
                )
            )
        self.assertTrue(resumed, "恢复运行后直播没有重挂")

        # 4) 凭据不外泄：所有接口响应里都没有 cookie 值
        for secret in (
            self.fake.session_cookie,
            self.fake.csrf_cookie,
            self.fake.refresh_token,
        ):
            for body in self.bodies:
                self.assertNotIn(secret, body)
        live_headers = self.fake.live_headers
        self.assertTrue(live_headers)
        for headers in live_headers:
            self.assertNotIn("cookie", headers, "直播 CDN 请求带了 cookie")
            self.assertEqual(headers.get("referer"), "https://live.bilibili.com/")


if __name__ == "__main__":
    unittest.main()
