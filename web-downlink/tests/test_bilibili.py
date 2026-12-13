"""B 站源单元测试（全部离线：本地假服务器 + 假时钟）。"""

import copy
import datetime as dt
import json
import logging
import os
import stat
import sys
import tempfile
import threading
import time
import unittest
from io import StringIO
from pathlib import Path
from unittest import mock

sys.dont_write_bytecode = True
APP_DIR = Path(__file__).resolve().parents[1] / "app"
sys.path.insert(0, str(APP_DIR))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import traffic  # noqa: E402
from bili_fake import FakeBili  # noqa: E402

IMG_KEY = "7cd084941338484aae1ad9425b84077c"
SUB_KEY = "4932caff0ff746eab6f01bf08b70ac45"
# 下面两个值是用 PowerShell 的 .NET MD5 独立算出来的（见交付说明）：
EXPECTED_MIXIN = "ea1db124af3c7062474693fa704f4ff8"
EXPECTED_WRID = "8ae2d96aa0a4f8c5afa194a6ecca1bf9"


class FakeClock:
    """单调时钟替身：sleep 直接推进时间，测试不真的等待。"""

    def __init__(self, start=1000.0):
        self.value = float(start)

    def now(self):
        return self.value

    def sleep(self, delay):
        self.value += max(0.0, float(delay))


class FakeDate:
    """墙上时钟替身。"""

    def __init__(self, start=None):
        self.value = start or dt.datetime.now().astimezone()

    def now(self):
        return self.value

    def advance(self, seconds):
        self.value += dt.timedelta(seconds=seconds)


def bili_config(videos=None, enabled=True, heartbeat=False):
    return traffic.validate_bilibili(
        {
            "enabled": enabled,
            "heartbeat": heartbeat,
            "videos": videos if videos is not None else [],
        }
    )


class WbiTests(unittest.TestCase):
    def test_mixin_key_matches_independent_calculation(self):
        self.assertEqual(traffic.mixin_key(IMG_KEY, SUB_KEY), EXPECTED_MIXIN)

    def test_wbi_sign_matches_independent_calculation(self):
        signed = traffic.wbi_sign(
            {"foo": "114", "bar": "514", "zab": "1919810"},
            IMG_KEY,
            SUB_KEY,
            wts=1700000000,
        )
        self.assertEqual(signed["wts"], "1700000000")
        self.assertEqual(signed["w_rid"], EXPECTED_WRID)
        # 排序 + 原样值
        self.assertEqual(signed["bar"], "514")
        self.assertEqual(signed["foo"], "114")

    def test_wbi_strips_forbidden_characters(self):
        signed = traffic.wbi_sign(
            {"keyword": "a!b'c(d)e*f", "page": 1}, IMG_KEY, SUB_KEY, wts=1700000000
        )
        self.assertEqual(signed["keyword"], "abcdef")
        self.assertEqual(signed["page"], "1")
        self.assertEqual(len(signed["w_rid"]), 32)

    def test_wbi_key_from_url(self):
        self.assertEqual(
            traffic.wbi_key_from_url(
                "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png"
            ),
            IMG_KEY,
        )
        self.assertEqual(traffic.wbi_key_from_url(None), "")


class ConfigTests(unittest.TestCase):
    def test_old_config_without_bilibili_gets_defaults(self):
        raw = copy.deepcopy(traffic.DEFAULT_CONFIG)
        del raw["bilibili"]
        config = traffic.validate_config(raw)
        self.assertEqual(config["bilibili"], traffic.DEFAULT_BILIBILI)
        self.assertFalse(config["bilibili"]["enabled"])
        self.assertEqual(config["bilibili"]["videos"], [])

    def test_bvid_validation_and_duplicates(self):
        traffic.validate_bilibili({"videos": [{"bvid": "BV1GJ411x7h7"}]})
        for bad in ("BV1GJ411x7h", "bv1GJ411x7h7", "BV1GJ411x7h77", "", None, 123):
            with self.assertRaises(traffic.ConfigError):
                traffic.validate_bilibili({"videos": [{"bvid": bad}]})
        with self.assertRaises(traffic.ConfigError) as ctx:
            traffic.validate_bilibili(
                {"videos": [{"bvid": "BV1GJ411x7h7"}, {"bvid": "BV1GJ411x7h7"}]}
            )
        self.assertIn("不能重复", str(ctx.exception))

    def test_version_and_iface_exclusions(self):
        # v1.2 加入直播源，版本号按任务书改为 1.2.0（原断言 1.1.0）。
        self.assertEqual(traffic.VERSION, "1.3.0")
        names = [
            "lo",
            "eth0",
            "eth1",
            "sit0",
            "ip6tnl0",
            "tun0",
            "gre0",
            "ipip0",
            "docker0",
        ]
        self.assertEqual(traffic.select_ifaces(names, "auto"), ["eth0", "eth1"])


class BiliTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = self.tmp.name
        self.fake = FakeBili()
        self.server = self.fake.__enter__()
        self.clock = FakeClock()
        self.date = FakeDate()
        self.manager = traffic.BiliSourceManager(
            self.data_dir,
            bili_config([{"bvid": "BV1GJ411x7h7"}, {"bvid": "BV1GJ411x7h8"}]),
            endpoints=traffic.BiliEndpoints(self.fake.base, self.fake.base, self.fake.base),
            clock=self.clock.now,
            now=self.date.now,
            stop_event=threading.Event(),
        )
        self.client = traffic.BiliClient(
            self.manager.auth,
            traffic.BiliEndpoints(self.fake.base, self.fake.base, self.fake.base),
            api_min_interval=0.0,
            clock=self.clock.now,
            sleeper=self.clock.sleep,
            now=self.date.now,
        )
        self.manager.client = self.client

    def tearDown(self):
        self.fake.__exit__(None, None, None)
        self.tmp.cleanup()

    def login(self):
        client = self.client
        client.prepare()
        info = client.qrcode_generate()
        self.assertTrue(info["qr_url"])
        states = []
        for _ in range(5):
            result = client.qrcode_poll(info["key"])
            states.append(result["state"])
            if result["state"] == "success":
                break
        return states


class PlayurlTests(BiliTestBase):
    def test_pick_highest_bandwidth_and_parse_deadline(self):
        manager = self.manager
        manager.resolve_video("BV1GJ411x7h7")
        meta = manager.ensure_stream("bili://BV1GJ411x7h7/111")
        self.assertEqual(meta.qn, 127)
        self.assertEqual(meta.bandwidth, 40_000_000)
        self.assertEqual(traffic.qn_label(meta.qn), "8K")
        self.assertEqual(meta.codecs, "av01.0.16M.08")
        self.assertEqual((meta.width, meta.height), (7680, 4320))
        self.assertIsNotNone(meta.deadline)
        remaining = (meta.deadline - dt.datetime.now().astimezone()).total_seconds()
        self.assertGreater(remaining, 600)
        self.assertLess(remaining, 1200)
        # 音频不参与选择
        self.assertNotIn("30280", meta.codecs)
        self.assertEqual(self.server.playurl_calls, 1)
        self.assertEqual(self.server.signed_playurl, 1)

    def test_details_and_labels(self):
        manager = self.manager
        manager.resolve_video("BV1GJ411x7h7")
        manager.ensure_stream("bili://BV1GJ411x7h7/222")
        items = manager.registry_items()
        keys = [item["url"] for item in items if item["ready"]]
        self.assertEqual(
            keys, ["bili://BV1GJ411x7h7/111", "bili://BV1GJ411x7h7/222"]
        )
        pending = [item for item in items if not item["ready"]]
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["url"], "bili://BV1GJ411x7h8/pending")
        self.assertFalse(pending[0]["enabled"])
        self.assertEqual(items[0]["label"], "测试用 B 站视频 P1")
        self.assertEqual(items[1]["label"], "测试用 B 站视频 P2")
        details = manager.details("bili://BV1GJ411x7h7/222")
        self.assertEqual(details["bvid"], "BV1GJ411x7h7")
        self.assertEqual(details["cid"], 222)
        self.assertEqual(details["qn_label"], "8K")
        self.assertEqual(details["bitrate_mbps"], 40.0)
        self.assertTrue(details["url_expires"])
        self.assertIsNone(manager.details("bili://BV1GJ411x7h7/999")["cid"])


class RefreshTimingTests(BiliTestBase):
    def test_same_cid_30_minute_interval(self):
        manager = self.manager
        manager.resolve_video("BV1GJ411x7h7")
        first = manager.ensure_stream("bili://BV1GJ411x7h7/111")
        self.assertEqual(self.server.playurl_calls, 1)
        # 地址还没接近过期：直接用缓存，不再调用 playurl
        again = manager.ensure_stream("bili://BV1GJ411x7h7/111")
        self.assertEqual(again.url, first.url)
        self.assertEqual(self.server.playurl_calls, 1)
        # 地址失效（如 403）但距上次 playurl 不足 2 分钟：拒绝刷新
        manager.invalidate("bili://BV1GJ411x7h7/111", "模拟 403")
        with self.assertRaises(traffic.BiliUnavailable):
            manager.ensure_stream("bili://BV1GJ411x7h7/111")
        self.assertEqual(self.server.playurl_calls, 1)
        # 403 触发后满 2 分钟即可重取
        self.date.advance(121)
        manager.ensure_stream("bili://BV1GJ411x7h7/111")
        self.assertEqual(self.server.playurl_calls, 2)
        # 未失效时即使过了 2 分钟也要等满 30 分钟
        manager._sources["bili://BV1GJ411x7h7/111"].last_playurl_at = (
            self.date.now() - dt.timedelta(minutes=29)
        )
        manager._sources["bili://BV1GJ411x7h7/111"].deadline = None
        self.assertFalse(
            manager._needs_refresh(
                manager._sources["bili://BV1GJ411x7h7/111"], self.date.now()
            )
        )

    def test_refresh_five_minutes_before_deadline(self):
        manager = self.manager
        now = self.date.now()
        meta = traffic.BiliSourceMeta(
            key="k",
            bvid="BV1GJ411x7h7",
            cid=1,
            url="http://127.0.0.1:1/x",
            last_playurl_at=now,
            deadline=now + dt.timedelta(minutes=20),
        )
        self.assertFalse(manager._needs_refresh(meta, now + dt.timedelta(minutes=14)))
        self.assertTrue(manager._needs_refresh(meta, now + dt.timedelta(minutes=16)))
        meta.deadline = None
        self.assertFalse(manager._needs_refresh(meta, now + dt.timedelta(minutes=29)))
        self.assertTrue(manager._needs_refresh(meta, now + dt.timedelta(minutes=31)))
        meta.expired = True
        self.assertTrue(manager._needs_refresh(meta, now))


class NavCodeTests(BiliTestBase):
    """实测：未登录时 nav 返回 code -101，但 data 里仍有 isLogin 和 wbi_img。"""

    def test_nav_minus_101_means_not_logged_in(self):
        self.server.nav_code = -101
        data = self.client.refresh_nav()
        self.assertFalse(data.get("isLogin"))
        self.assertFalse(self.client.logged_in)
        self.assertFalse(self.client.need_relogin)
        self.assertEqual(self.client.img_key, IMG_KEY)
        self.assertEqual(self.client.sub_key, SUB_KEY)
        # 有 SESSDATA 但 nav 说没登录 → 需要重新扫码
        self.client.cookies["SESSDATA"] = "FAKE-OLD-SESSION"
        self.client.refresh_nav()
        self.assertTrue(self.client.need_relogin)
        self.assertFalse(self.client.logged_in)

    def test_login_success_survives_nav_lag(self):
        self.server.nav_code = -101
        self.server.poll_codes = [0]
        self.login()
        self.assertTrue(self.client.logged_in)
        self.assertFalse(self.client.need_relogin)

    def test_relogin_can_start_a_new_qr_login(self):
        self.client.cookies["SESSDATA"] = "FAKE-OLD-SESSION"
        self.server.nav_code = -101
        self.client.refresh_nav()
        self.assertTrue(self.client.need_relogin)
        # 需要重新扫码时，“登录”按钮必须还能拿到二维码
        self.server.poll_codes = [0]
        info = self.manager.login_start()
        self.assertTrue(info["qr_url"])
        result = self.manager.login_poll(info["key"])
        self.assertEqual(result["state"], "success")
        self.assertTrue(self.client.logged_in)
        self.assertFalse(self.client.need_relogin)


class GlobalRateLimitTests(BiliTestBase):
    def test_api_calls_are_at_least_ten_seconds_apart(self):
        client = traffic.BiliClient(
            self.manager.auth,
            traffic.BiliEndpoints(self.fake.base, self.fake.base, self.fake.base),
            api_min_interval=10.0,
            clock=self.clock.now,
            sleeper=self.clock.sleep,
            now=self.date.now,
        )
        started = self.clock.now()
        client.view("BV1GJ411x7h7")
        client.refresh_nav()
        client.view("BV1GJ411x7h7")
        self.assertGreaterEqual(self.clock.now() - started, 20.0)
        self.assertEqual(self.server.api_calls, 3)

    def test_default_interval_is_ten_seconds(self):
        self.assertEqual(traffic.BILI_API_MIN_INTERVAL, 10.0)
        client = traffic.BiliClient(self.manager.auth)
        self.assertEqual(client.api_min_interval, 10.0)


class BackoffTests(BiliTestBase):
    def test_risk_code_enters_thirty_minute_backoff(self):
        self.server.risk_code = -352
        with self.assertRaises(traffic.BiliUnavailable):
            self.client.view("BV1GJ411x7h7")
        remaining = self.client.backoff_remaining()
        self.assertGreater(remaining, 29 * 60)
        self.assertLessEqual(remaining, 30 * 60)
        self.assertIsNotNone(self.client.status()["backoff_until"])
        # 退避中不再发请求
        calls = self.server.api_calls
        with self.assertRaises(traffic.BiliUnavailable):
            self.client.view("BV1GJ411x7h7")
        self.assertEqual(self.server.api_calls, calls)

    def test_http_412_enters_backoff(self):
        self.server.risk_http = 412
        with self.assertRaises(traffic.BiliUnavailable):
            self.client.refresh_nav()
        self.assertGreater(self.client.backoff_remaining(), 29 * 60)

    def test_backoff_doubles_and_caps_at_six_hours(self):
        delays = []
        for _ in range(6):
            self.client._enter_backoff("测试")
            delays.append(round(self.client.backoff_remaining() / 60))
        self.assertEqual(delays, [30, 60, 120, 240, 360, 360])


class LoginAndSecretTests(BiliTestBase):
    def test_qr_flow_saves_credentials_with_0600_and_never_leaks(self):
        stream = StringIO()
        handler = logging.StreamHandler(stream)
        logger = logging.getLogger("traffic")
        old_level = logger.level
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG)
        opened = []
        real_open = os.open

        def spy(path, flags, mode=0o777, **kwargs):
            opened.append((str(path), mode))
            return real_open(path, flags, mode)

        try:
            states = self.login()
            self.assertEqual(states, ["waiting", "scanned", "success"])
            auth_path = os.path.join(self.data_dir, "bili_auth.json")
            self.assertTrue(os.path.exists(auth_path))
            with mock.patch.object(traffic.os, "open", side_effect=spy):
                self.client.qrcode_poll(self.server.qrcode_key)
            self.assertTrue(opened)
            self.assertEqual(opened[-1][1], 0o600)
            if os.name == "posix":
                mode = stat.S_IMODE(os.stat(auth_path).st_mode)
                self.assertEqual(mode, 0o600)

            status = json.dumps(self.manager.status(), ensure_ascii=False)
            search = json.dumps(self.manager.search("测试"), ensure_ascii=False)
            probe = json.dumps(self.manager.probe("BV1GJ411x7h7"), ensure_ascii=False)
            config = json.dumps(
                traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG)),
                ensure_ascii=False,
            )
            with open(auth_path, encoding="utf-8") as fh:
                stored = json.load(fh)
            self.assertIn("cookies", stored)
            self.assertTrue(stored["cookies"])
        finally:
            logger.removeHandler(handler)
            logger.setLevel(old_level)
        logs = stream.getvalue()
        secrets = (
            self.server.session_cookie,
            self.server.csrf_cookie,
            self.server.refresh_token,
        )
        for secret in secrets:
            for name, payload in (
                ("status", status),
                ("search", search),
                ("probe", probe),
                ("config", config),
                ("log", logs),
            ):
                self.assertNotIn(secret, payload, f"{name} 泄露了凭据")
        self.assertEqual(stored["refresh_token"], self.server.refresh_token)
    def test_logout_removes_file(self):
        self.login()
        path = os.path.join(self.data_dir, "bili_auth.json")
        self.assertTrue(os.path.exists(path))
        self.manager.logout()
        self.assertFalse(os.path.exists(path))
        self.assertFalse(self.manager.client.logged_in)

    def test_auth_file_reload(self):
        self.login()
        store = traffic.BiliAuthStore(self.data_dir)
        self.assertTrue(store.cookies.get("SESSDATA"))
        self.assertEqual(store.refresh_token, self.server.refresh_token)
        self.assertEqual(store.uname, "测试账号")


class SearchProbeTests(BiliTestBase):
    def test_search_requires_login(self):
        result = self.manager.search("测试")
        self.assertEqual(result["results"], [])
        self.assertIn("登录", result["error"])

    def test_search_parses_results(self):
        self.login()
        result = self.manager.search("测试")
        self.assertIsNone(result["error"])
        self.assertEqual(len(result["results"]), 1)
        item = result["results"][0]
        self.assertEqual(item["bvid"], "BV1GJ411x7h7")
        self.assertEqual(item["title"], "测试视频一")
        self.assertEqual(item["duration_s"], 12 * 60 + 34)
        self.assertEqual(item["author"], "作者甲")
        self.assertEqual(item["play"], 12345)

    def test_probe_returns_best_stream(self):
        self.login()
        result = self.manager.probe("BV1GJ411x7h7")
        self.assertIsNone(result["error"])
        self.assertEqual(result["title"], "测试用 B 站视频")
        self.assertEqual(result["duration_s"], 900)
        self.assertEqual(result["pages"], 2)
        self.assertEqual(result["best"]["qn"], 127)
        self.assertEqual(result["best"]["qn_label"], "8K")
        self.assertEqual(result["best"]["bandwidth_bps"], 40_000_000)
        self.assertEqual(result["best"]["height"], 4320)

    def test_probe_rejects_bad_bvid(self):
        result = self.manager.probe("BVbad")
        self.assertIsNotNone(result["error"])
        self.assertIsNone(result["best"])

    def test_duration_parser(self):
        self.assertEqual(traffic.parse_duration_s("12:34"), 754)
        self.assertEqual(traffic.parse_duration_s("1:02:03"), 3723)
        self.assertEqual(traffic.parse_duration_s("坏值"), 0)
        self.assertEqual(traffic.parse_duration_s(90), 90)


class HeartbeatTests(BiliTestBase):
    def test_heartbeat_sends_csrf_and_played_time(self):
        self.login()
        manager = self.manager
        manager.config["heartbeat"] = True
        manager.resolve_video("BV1GJ411x7h7")
        manager.ensure_stream("bili://BV1GJ411x7h7/111")
        manager.maybe_heartbeat("bili://BV1GJ411x7h7/111", 42)
        deadline = time.monotonic() + 3.0
        while not self.server.heartbeats and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(len(self.server.heartbeats), 1)
        form = self.server.heartbeats[0]
        self.assertEqual(form["csrf"], self.server.csrf_cookie)
        self.assertEqual(form["played_time"], "42")
        self.assertEqual(form["cid"], "111")
        # 60 秒内不重复上报
        manager.maybe_heartbeat("bili://BV1GJ411x7h7/111", 43)
        time.sleep(0.3)
        self.assertEqual(len(self.server.heartbeats), 1)

    def test_heartbeat_off_by_default(self):
        self.login()
        self.manager.resolve_video("BV1GJ411x7h7")
        self.manager.maybe_heartbeat("bili://BV1GJ411x7h7/111", 42)
        time.sleep(0.3)
        self.assertEqual(self.server.heartbeats, [])


class LegacyClientTests(unittest.TestCase):
    """v1.0 接口不受影响：源快照多了 type/label 字段。"""

    def test_http_source_snapshot_has_type_and_label(self):
        registry = traffic.SourceRegistry()
        url = "http://127.0.0.1:9/a"
        registry.update([{"url": url, "enabled": True, "max_rate_mbps": 0}], {})
        now = dt.datetime.now().astimezone()
        item = registry.snapshot(now)[0]
        self.assertEqual(item["type"], "http")
        self.assertEqual(item["label"], url)

    def test_kind_gate_pauses_bilibili_sources(self):
        registry = traffic.SourceRegistry()
        registry.update(
            [
                {
                    "url": "bili://BV1GJ411x7h7/111",
                    "enabled": True,
                    "max_rate_mbps": 0,
                    "type": "bilibili",
                    "label": "示例 P1",
                }
            ],
            {},
        )
        green = threading.Event()
        green.set()
        registry.set_kind_gate("bilibili", green.is_set)
        now = dt.datetime.now().astimezone()
        self.assertIsNotNone(registry.choose(now))
        green.clear()
        self.assertIsNone(registry.choose(now))
        self.assertFalse(registry.has_available(now))


if __name__ == "__main__":
    unittest.main()
