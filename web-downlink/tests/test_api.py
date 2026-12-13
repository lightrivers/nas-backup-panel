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
from helpers import LocalServer  # noqa: E402


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = self.tmp.name
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["running"] = False
        config["sources"] = [
            {"url": "http://127.0.0.1:9/never", "enabled": True, "max_rate_mbps": 0}
        ]
        with open(os.path.join(self.data_dir, "config.json"), "w", encoding="utf-8") as fh:
            json.dump(config, fh)
        self.app = traffic.TrafficApp(
            self.data_dir, str(APP_DIR / "index.html"), port=0
        )
        self.httpd = self.app.create_http_server()
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.app.start()
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.app.port}"

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)
        self.app.stop()
        self.tmp.cleanup()

    def request(self, method, path, payload=None, headers=None):
        data = None
        request_headers = dict(headers or {})
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            request_headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            self.base + path, data=data, method=method, headers=request_headers
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return response.status, response.read(), dict(response.headers)
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read(), dict(exc.headers)

    def test_get_config_status_and_unknown(self):
        status, body, _headers = self.request("GET", "/api/config")
        self.assertEqual(status, 200)
        config = json.loads(body)
        self.assertFalse(config["running"])
        self.assertEqual(config["connections"], 4)
        self.assertEqual(config["sources"][0]["url"], "http://127.0.0.1:9/never")

        status, body, _headers = self.request("GET", "/api/status")
        self.assertEqual(status, 200)
        data = json.loads(body)
        for key in (
            "state",
            "reason",
            "rate_mbps",
            "today",
            "ratio_available",
            "ifaces",
            "iface_in_use",
            "sources",
            "hourly",
            "version",
        ):
            self.assertIn(key, data)
        self.assertEqual(data["state"], "stopped")
        self.assertEqual(len(data["hourly"]), 24)
        self.assertEqual(data["sources"][0]["url"], "http://127.0.0.1:9/never")
        self.assertEqual(data["today"]["target_ratio"], 3.0)

        status, _body, _headers = self.request("GET", "/api/nope")
        self.assertEqual(status, 404)

    def test_save_config_and_validation_error(self):
        config = self.app.get_config()
        config["max_rate_mbps"] = 7.25
        config["connections"] = 2
        config["daily_cap_gb"] = 88
        config["reset_time"] = "06:30"
        config["ratio_mode"] = {
            "enabled": True,
            "target_ratio": 2.5,
            "floor_rate_mbps": 0.2,
            "iface": "auto",
        }
        config["windows"] = [{"start": "00:00", "end": "12:00"}]
        config["cycle"] = {"enabled": True, "run_hours": 4, "pause_hours": 1}
        config["sources"] = [
            {
                "url": "http://127.0.0.1:9/changed",
                "enabled": False,
                "max_rate_mbps": 1.5,
            }
        ]
        status, body, _headers = self.request("POST", "/api/config", config)
        self.assertEqual(status, 200, body)
        saved = json.loads(body)
        self.assertEqual(saved["max_rate_mbps"], 7.25)
        self.assertEqual(saved["connections"], 2)
        self.assertEqual(saved["daily_cap_gb"], 88.0)
        self.assertEqual(saved["reset_time"], "06:30")
        self.assertEqual(saved["ratio_mode"]["target_ratio"], 2.5)
        # 旧配置（ratio_mode 里没有 planned_upload）读出时自动补默认值
        self.assertFalse(saved["ratio_mode"]["planned_upload"]["enabled"])

        status, body, _headers = self.request("GET", "/api/config")
        self.assertEqual(status, 200)
        reloaded = json.loads(body)
        self.assertEqual(reloaded["windows"][0]["end"], "12:00")
        self.assertTrue(reloaded["ratio_mode"]["enabled"])
        self.assertEqual(reloaded["ratio_mode"]["iface"], "auto")
        self.assertTrue(reloaded["cycle"]["enabled"])
        self.assertEqual(reloaded["sources"][0]["url"], "http://127.0.0.1:9/changed")
        self.assertFalse(reloaded["sources"][0]["enabled"])
        self.assertEqual(reloaded["sources"][0]["max_rate_mbps"], 1.5)

        bad = copy.deepcopy(saved)
        bad["connections"] = 0
        status, body, _headers = self.request("POST", "/api/config", bad)
        self.assertEqual(status, 400)
        self.assertIn("error", json.loads(body))
        self.assertIn("connections", json.loads(body)["error"])

        status, body, _headers = self.request("POST", "/api/control", {"running": "yes"})
        self.assertEqual(status, 400)

    def test_save_planned_upload_roundtrip(self):
        config = self.app.get_config()
        config["ratio_mode"]["planned_upload"] = {
            "enabled": True,
            "start": "23:30",
            "end": "07:15",
            "mb_s": 1.5,
            "lead_hours": 6,
            "days": [1, 2, 3, 4, 5],
        }
        status, body, _headers = self.request("POST", "/api/config", config)
        self.assertEqual(status, 200, body)
        saved = json.loads(body)["ratio_mode"]["planned_upload"]
        self.assertTrue(saved["enabled"])
        self.assertEqual(saved["start"], "23:30")
        self.assertEqual(saved["end"], "07:15")
        self.assertEqual(saved["mb_s"], 1.5)
        self.assertEqual(saved["lead_hours"], 6)
        self.assertEqual(saved["days"], [1, 2, 3, 4, 5])

        status, body, _headers = self.request("GET", "/api/config")
        self.assertEqual(status, 200)
        reloaded = json.loads(body)["ratio_mode"]["planned_upload"]
        self.assertEqual(reloaded, saved)

        bad = self.app.get_config()
        bad["ratio_mode"]["planned_upload"] = {
            "enabled": True,
            "start": "09:00",
            "end": "09:00",
            "mb_s": 1.0,
            "lead_hours": 8,
        }
        status, body, _headers = self.request("POST", "/api/config", bad)
        self.assertEqual(status, 400)
        self.assertIn("预估上行", json.loads(body)["error"])

        bad["ratio_mode"]["planned_upload"] = {
            "enabled": True,
            "start": "01:00",
            "end": "08:00",
            "mb_s": 0.05,
            "lead_hours": 8,
        }
        status, body, _headers = self.request("POST", "/api/config", bad)
        self.assertEqual(status, 400)
        self.assertIn("mb_s", json.loads(body)["error"])

    def test_control_toggle(self):
        status, body, _headers = self.request("POST", "/api/control", {"running": True})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"running": True})
        status, body, _headers = self.request("GET", "/api/config")
        self.assertTrue(json.loads(body)["running"])
        time.sleep(0.2)
        status, body, _headers = self.request("POST", "/api/control", {"running": False})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"running": False})
        status, body, _headers = self.request("GET", "/api/config")
        self.assertFalse(json.loads(body)["running"])

    def test_index_exists_and_missing(self):
        status, body, _headers = self.request("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn(b"<", body)

        original = self.app.index_path
        self.app.index_path = os.path.join(self.data_dir, "missing.html")
        try:
            status, _body, _headers = self.request("GET", "/")
            self.assertEqual(status, 404)
        finally:
            self.app.index_path = original
        status, _body, _headers = self.request("GET", "/api/status")
        self.assertEqual(status, 200)

    def test_login_required_when_auth_enabled(self):
        """开了网页登录：未登录接口 401(login)、页面 302 /login；带有效 cookie 正常。"""

        class StubAuth:
            def current_user(self, handler):
                if "dl_sid=good" in (handler.headers.get("Cookie") or ""):
                    return "admin", "local"
                return None, ""

        self.app.auth = StubAuth()
        status, body, headers = self.request("GET", "/api/status")
        self.assertEqual(status, 401)
        self.assertTrue(json.loads(body)["login"])
        self.assertNotIn("WWW-Authenticate", headers)
        status, body, _headers = self.request(
            "GET", "/api/status", headers={"Cookie": "dl_sid=good"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["state"], "stopped")

    def test_test_source_api(self):
        with LocalServer() as source:
            status, body, _headers = self.request(
                "POST", "/api/test-source", {"url": source.url}
            )
        self.assertEqual(status, 200)
        result = json.loads(body)
        self.assertTrue(result["ok"], result)
        self.assertGreater(result["mbps"], 0)
        self.assertIsNone(result["error"])

    def test_non_private_is_rejected_by_policy(self):
        self.assertFalse(traffic.is_private_ip("203.0.113.10"))
        self.assertTrue(traffic.is_private_ip("192.168.5.20"))


if __name__ == "__main__":
    unittest.main()
