"""B 站源本地集成测试：假 B 站服务器 + 完整程序（含 HTTP API）。"""

import copy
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


class BiliIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = self.tmp.name
        self.fake_ctx = FakeBili()
        self.fake = self.fake_ctx.__enter__()
        self.base = f"http://127.0.0.1:{self.fake.server_address[1]}"
        self._old_env = {
            key: os.environ.get(key)
            for key in ("BILI_API_BASE", "BILI_PASSPORT_BASE", "BILI_WEB_BASE")
        }
        os.environ.update(
            {
                "BILI_API_BASE": self.base,
                "BILI_PASSPORT_BASE": self.base,
                "BILI_WEB_BASE": self.base,
            }
        )
        self._patched = {
            "BILI_API_MIN_INTERVAL": 0.1,
            "BILI_PLAYURL_RETRY_INTERVAL": 0.5,
            "BILI_HEARTBEAT_INTERVAL": 2.0,
            "BILI_READ_WINDOW": 8 * traffic.MIB,
        }
        self._saved = {key: getattr(traffic, key) for key in self._patched}
        for key, value in self._patched.items():
            setattr(traffic, key, value)
        self.bodies = []
        self.app = None
        self.httpd = None
        self.thread = None

    def tearDown(self):
        if self.httpd is not None:
            self.httpd.shutdown()
            self.httpd.server_close()
        if self.thread is not None:
            self.thread.join(timeout=2)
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

    def wait_for(self, predicate, timeout=25.0, interval=0.2):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(interval)
        return None

    def start_app(self):
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["running"] = True
        config["max_rate_mbps"] = 5
        config["connections"] = 4
        config["daily_cap_gb"] = 0
        config["ratio_mode"]["enabled"] = False
        config["windows"] = [{"start": "00:00", "end": "24:00"}]
        config["cycle"] = {"enabled": False, "run_hours": 5.5, "pause_hours": 0.5}
        config["sources"] = []
        config["bilibili"] = {"enabled": True, "heartbeat": True, "videos": []}
        with open(os.path.join(self.data_dir, "config.json"), "w", encoding="utf-8") as fh:
            json.dump(config, fh, ensure_ascii=False)
        self.app = traffic.TrafficApp(
            self.data_dir,
            str(APP_DIR / "index.html"),
            bind_host="127.0.0.1",
            port=0,
        )
        self.httpd = self.app.create_http_server()
        self.thread = threading.Thread(
            target=self.httpd.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self.app.start()
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.app.port}"

    def login(self):
        start = json.loads(self.request("POST", "/api/bili/login/start"))
        self.assertTrue(start["qr_url"], start)
        self.assertTrue(start["key"])
        states = []
        for _ in range(6):
            poll = json.loads(
                self.request("GET", f"/api/bili/login/poll?key={start['key']}")
            )
            states.append(poll["state"])
            if poll["state"] == "success":
                break
            time.sleep(0.05)
        self.assertEqual(states, ["waiting", "scanned", "success"])

    # -- 主流程 -----------------------------------------------------------
    def test_login_download_refresh_and_backoff(self):
        self.start_app()
        self.login()

        auth_path = os.path.join(self.data_dir, "bili_auth.json")
        self.assertTrue(os.path.exists(auth_path))
        status = self.status()
        self.assertTrue(status["bilibili"]["logged_in"])
        self.assertEqual(status["bilibili"]["uname"], "测试账号")
        self.assertEqual(status["bilibili"]["vip"], "年度大会员")
        self.assertFalse(status["bilibili"]["need_relogin"])

        # 加一个 bvid：等解析 + 首个 playurl，然后状态里应出现 B 站源
        config = json.loads(self.request("GET", "/api/config"))
        config["bilibili"]["videos"] = [
            {"bvid": BV, "enabled": True, "note": ""}
        ]
        saved = json.loads(self.request("POST", "/api/config", config))
        self.assertEqual(saved["bilibili"]["videos"][0]["bvid"], BV)

        def bili_sources():
            items = [
                item
                for item in self.status()["sources"]
                if item.get("type") == "bilibili"
                and item.get("cid")
                and item.get("qn_label")
            ]
            return items or None

        items = self.wait_for(bili_sources)
        self.assertIsNotNone(items, "B 站源没有出现")
        first = items[0]
        self.assertEqual(first["cid"], 111)
        self.assertEqual(first["bvid"], BV)
        self.assertEqual(first["label"], "测试用 B 站视频 P1")
        self.assertEqual(first["qn_label"], "8K")
        self.assertEqual(first["bitrate_mbps"], 40.0)
        self.assertTrue(first["url_expires"])

        running = self.wait_for(
            lambda: self.status()["state"] == "running" and self.status() or None
        )
        self.assertIsNotNone(running, "状态没有进入 running")

        # 1) 限速 5 MB/s 实测 15 秒（先让连接池跑起来再计时）
        time.sleep(3.0)
        _since, start_bytes, _rx, _tx = self.app.stats.status_values()
        started = time.monotonic()
        time.sleep(15.0)
        _since, end_bytes, _rx, _tx = self.app.stats.status_values()
        elapsed = time.monotonic() - started
        mbps = (end_bytes - start_bytes) / traffic.MIB / elapsed
        print(f"\n[integration] B 站源目标 5 MB/s，实测 {mbps:.3f} MB/s，{elapsed:.2f}s")
        self.assertGreaterEqual(mbps, 4.5)
        self.assertLessEqual(mbps, 5.5)
        self.assertTrue(self.fake.bytes_served > 0)
        self.assertTrue(self.fake.heartbeats, "开启心跳后应有上报")

        # 2) CDN 地址失效（403）后自动刷新地址
        before_calls = self.fake.playurl_calls
        before_bytes = self.app.stats.status_values()[1]
        self.fake.cdn_generation += 1
        refreshed = self.wait_for(
            lambda: self.fake.playurl_calls > before_calls, timeout=25.0
        )
        self.assertTrue(refreshed, "403 后没有重新取播放地址")
        self.assertGreater(self.fake.cdn_403, 0)
        resumed = self.wait_for(
            lambda: self.app.stats.status_values()[1] > before_bytes + 4 * traffic.MIB,
            timeout=20.0,
        )
        self.assertTrue(resumed, "刷新地址后没有继续下载")

        # 3) -352 风控：进入退避，状态里有 backoff_until
        self.fake.risk_code = -352
        probe = json.loads(self.request("POST", "/api/bili/probe", {"bvid": BV}))
        self.assertIsNotNone(probe["error"], probe)
        self.assertIn("风控", probe["error"])
        status = self.status()
        self.assertIsNotNone(status["bilibili"]["backoff_until"])
        self.assertIn("风控", status["bilibili"]["last_error"])
        search = json.loads(self.request("GET", "/api/bili/search?keyword=test"))
        self.assertEqual(search["results"], [])
        self.assertIsNotNone(search["error"])

        # 4) 凭据不外泄 + 数据目录只有三个文件
        secrets = (
            self.fake.session_cookie,
            self.fake.csrf_cookie,
            self.fake.refresh_token,
        )
        for secret in secrets:
            for body in self.bodies:
                self.assertNotIn(secret, body)
        self.assertEqual(
            set(os.listdir(self.data_dir)),
            {"config.json", "stats.json", "bili_auth.json"},
        )


if __name__ == "__main__":
    unittest.main()
