"""B 站直播源（v1.2）单元测试：全部离线，用本地假 B 站服务器 + 假时钟。

覆盖：选流（两次请求取最高 qn、hevc/avc 偏好、只选 flv）、expires 解析与提前
3 分钟换流、下播判定与自动补位（手动优先/按人气/排除列表/min_qn）、连续失败
冷却、直播速率从令牌桶里扣除、闸门（停止/暂停/已达目标）关断与重挂、比例滞回、
cookie 只发给 B 站自己的主机、旧配置补默认值、live 配置校验。
"""

import copy
import datetime as dt
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
APP_DIR = Path(__file__).resolve().parents[1] / "app"
sys.path.insert(0, str(APP_DIR))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import traffic  # noqa: E402
from bili_fake import FakeBili  # noqa: E402


class FakeClock:
    def __init__(self, start=1000.0):
        self.value = float(start)

    def now(self):
        return self.value

    def advance(self, seconds):
        self.value += max(0.0, float(seconds))

    def sleep(self, delay):
        self.advance(delay)


class FakeDate:
    def __init__(self, start=None):
        self.value = start or dt.datetime.now().astimezone()

    def now(self):
        return self.value

    def advance(self, seconds):
        self.value += dt.timedelta(seconds=seconds)


class StubWorker:
    """假拉流线程：只记录是否被 halt。"""

    def __init__(self):
        self.halted = 0

    def is_alive(self):
        return self.halted == 0

    def halt(self):
        self.halted += 1


def live_config(**kwargs):
    raw = {
        "enabled": True,
        "max_rooms": 6,
        "prefer_codec": "hevc",
        "min_qn": 10000,
        "rooms": [],
        "autofill": {"enabled": False, "parent_area_ids": [], "exclude_room_ids": []},
    }
    raw.update(kwargs)
    return traffic.validate_live(raw)


class LiveTestBase(unittest.TestCase):
    gate = True

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fake_ctx = FakeBili()
        self.server = self.fake_ctx.__enter__()
        self.clock = FakeClock()
        self.date = FakeDate()
        endpoints = traffic.BiliEndpoints(
            self.fake_ctx.base,
            self.fake_ctx.base,
            self.fake_ctx.base,
            live=self.fake_ctx.base,
            live_web=self.fake_ctx.base,
        )
        self.endpoints = endpoints
        self.auth = traffic.BiliAuthStore(self.tmp.name)
        self.client = traffic.BiliClient(
            self.auth,
            endpoints,
            api_min_interval=0.0,
            clock=self.clock.now,
            sleeper=self.clock.sleep,
            now=self.date.now,
        )
        self.bytes_seen = []
        self.manager = traffic.LiveManager(
            self.config(),
            client=self.client,
            clock=self.clock.now,
            now=self.date.now,
            on_bytes=self.bytes_seen.append,
        )
        self.manager.set_gate(lambda: self.gate)
        self.stub_workers = []
        self.manager._ensure_worker_locked = self._stub_ensure_worker
        self.addCleanup(self._teardown)

    def _teardown(self):
        self.manager.stop()
        self.fake_ctx.__exit__(None, None, None)
        self.tmp.cleanup()

    def _stub_ensure_worker(self, room):
        if room.worker is None or not room.worker.is_alive():
            worker = StubWorker()
            room.worker = worker
            self.stub_workers.append(worker)

    def config(self):
        return live_config(rooms=[{"room_id": 5001}])

    def tick(self, seconds=0.0):
        if seconds:
            self.clock.advance(seconds)
            self.date.advance(seconds)
        self.manager.tick(self.date.now())

    def room(self, room_id=5001):
        return self.manager._rooms[room_id]


class SelectStreamTests(unittest.TestCase):
    def playinfo(self, entries):
        streams = {}
        for entry in entries:
            streams.setdefault((entry["protocol"], entry["format"]), []).append(
                {
                    "codec_name": entry["codec"],
                    "current_qn": entry["qn"],
                    "accept_qn": entry.get("accept", [entry["qn"]]),
                    "base_url": entry.get("base", "/live/x.flv?"),
                    "url_info": [
                        {
                            "host": "https://cdn.example.com",
                            "extra": entry.get("extra", "expires=1900000000"),
                        }
                    ],
                }
            )
        stream_list = []
        for (protocol, fmt), codecs in streams.items():
            stream_list.append(
                {"protocol_name": protocol, "format": [{"format_name": fmt, "codec": codecs}]}
            )
        return traffic.parse_live_playinfo(
            {
                "room_id": 1,
                "live_status": 1,
                "playurl_info": {
                    "playurl": {
                        "g_qn_desc": [{"qn": 10000, "desc": "原画"}, {"qn": 250, "desc": "超清"}],
                        "stream": stream_list,
                    }
                },
            }
        )

    def test_only_http_stream_flv_is_used(self):
        parsed = self.playinfo(
            [
                {"protocol": "http_hls", "format": "ts", "codec": "avc", "qn": 10000},
                {"protocol": "http_hls", "format": "fmp4", "codec": "avc", "qn": 10000},
            ]
        )
        self.assertIsNone(traffic.pick_live_stream(parsed, "hevc"))
        parsed = self.playinfo(
            [
                {"protocol": "http_hls", "format": "ts", "codec": "avc", "qn": 10000},
                {"protocol": "http_stream", "format": "flv", "codec": "avc", "qn": 250},
            ]
        )
        picked = traffic.pick_live_stream(parsed, "hevc")
        self.assertIsNotNone(picked)
        self.assertEqual(picked.qn, 250)

    def test_codec_preference(self):
        entries = [
            {"protocol": "http_stream", "format": "flv", "codec": "avc", "qn": 10000},
            {"protocol": "http_stream", "format": "flv", "codec": "hevc", "qn": 10000},
        ]
        parsed = self.playinfo(entries)
        self.assertEqual(traffic.pick_live_stream(parsed, "hevc").codec, "hevc")
        self.assertEqual(traffic.pick_live_stream(parsed, "avc").codec, "avc")
        # 只有 avc 时，偏 hevc 也要退到 avc
        only_avc = self.playinfo([entries[0]])
        self.assertEqual(traffic.pick_live_stream(only_avc, "hevc").codec, "avc")

    def test_url_join_and_expires(self):
        parsed = self.playinfo(
            [
                {
                    "protocol": "http_stream",
                    "format": "flv",
                    "codec": "hevc",
                    "qn": 10000,
                    "base": "/live/1.flv?qn=10000&",
                    "extra": "expires=1900000000&pt=web",
                }
            ]
        )
        picked = traffic.pick_live_stream(parsed, "hevc")
        self.assertEqual(
            picked.url,
            "https://cdn.example.com/live/1.flv?qn=10000&expires=1900000000&pt=web",
        )
        self.assertEqual(
            picked.expires,
            dt.datetime.fromtimestamp(1900000000).astimezone(),
        )
        self.assertEqual(traffic.live_url_expires("https://x/y.flv?a=1"), None)
        self.assertEqual(traffic.live_url_expires("not a url"), None)


class RefreshTimingTests(unittest.TestCase):
    def test_three_minute_margin(self):
        self.assertEqual(traffic.LIVE_REFRESH_MARGIN, 180)
        now = dt.datetime(2026, 1, 1, 12, 0, tzinfo=dt.timezone.utc)
        expires = now + dt.timedelta(minutes=20)
        self.assertFalse(traffic.live_needs_refresh(expires, now + dt.timedelta(minutes=16)))
        self.assertTrue(
            traffic.live_needs_refresh(expires, now + dt.timedelta(minutes=17, seconds=1))
        )
        self.assertFalse(traffic.live_needs_refresh(None, now))


class FetchStreamTests(LiveTestBase):
    def config(self):
        return live_config(rooms=[{"room_id": 5001}, {"room_id": 5002}])

    def test_two_requests_take_highest_qn(self):
        room = self.room(5001)
        self.manager._fetch_stream(room, self.date.now())
        self.assertEqual(self.server.live_playinfo_calls, [(5001, 30000), (5001, 10000)])
        self.assertEqual(room.qn, 10000)
        self.assertEqual(room.stream.qn, 10000)
        self.assertEqual(room.state, "playing")
        self.assertIsNotNone(room.stream.expires)
        remaining = (room.stream.expires - self.date.now()).total_seconds()
        self.assertGreater(remaining, 800)

    def test_single_request_when_already_max(self):
        room = self.room(5002)
        self.manager._fetch_stream(room, self.date.now())
        # 5002 的 accept_qn 只有 [10000]：请求 30000 已经拿到 10000，不再第二次
        self.assertEqual(self.server.live_playinfo_calls, [(5002, 30000)])
        self.assertEqual(room.qn, 10000)

    def test_near_expiry_triggers_refresh(self):
        self.server.live_url_ttl = 120          # 地址只剩 2 分钟，已进入 3 分钟窗口
        room = self.room(5001)
        self.manager._fetch_stream(room, self.date.now())
        first_url = room.stream.url
        calls = len(self.server.live_playinfo_calls)
        self.tick(1.0)
        self.assertGreater(len(self.server.live_playinfo_calls), calls)
        self.assertNotEqual(room.stream.url, first_url)
        self.assertEqual(room.state, "playing")

    def test_meta_filled_once(self):
        room = self.room(5001)
        self.tick(0)                       # 取流
        self.assertEqual(room.state, "playing")
        self.assertEqual(room.title, "")   # 标题下一轮再取
        self.tick(1.0)                     # 取元信息
        self.assertEqual(room.title, "直播一号")
        self.assertEqual(room.uname, "主播甲")
        self.assertEqual(room.area, "网游")
        self.assertTrue(room.meta_fetched)
        calls = self.server.api_calls
        self.tick(2.0)
        self.assertEqual(self.server.api_calls, calls)


class OfflineTests(LiveTestBase):
    def config(self):
        return live_config(rooms=[{"room_id": 5001}])

    def test_offline_marks_manual_room_and_waits_ten_minutes(self):
        room = self.room(5001)
        self.manager._fetch_stream(room, self.date.now())
        self.manager.on_bytes(room, 4096)
        self.server.set_live_status(5001, 0)
        # 连接被服务端结束（下播），等 10 秒再查一次
        self.manager.on_stream_end(room, "连接结束（EOF）", None)
        self.assertEqual(room.state, "waiting")
        self.tick(5)
        self.assertEqual(room.state, "waiting")
        before = len(self.server.live_playinfo_calls)
        self.tick(6)
        self.assertEqual(room.state, "offline")
        self.assertEqual(room.last_error, "主播未开播")
        self.assertIsNotNone(room.offline_until)
        self.assertGreater(len(self.server.live_playinfo_calls), before)
        # 10 分钟内不再查这个房间
        before = len(self.server.live_playinfo_calls)
        self.tick(300)
        self.assertEqual(len(self.server.live_playinfo_calls), before)
        self.assertEqual(room.state, "offline")
        # 10 分钟后重新查一次（主播仍没开播 → 继续 offline）
        self.tick(400)
        self.assertGreater(len(self.server.live_playinfo_calls), before)
        snapshot = self.manager.snapshot(self.date.now())
        self.assertEqual(snapshot["rooms"][0]["state"], "offline")


class AutofillTests(LiveTestBase):
    def config(self):
        return live_config(
            max_rooms=4,
            min_qn=250,
            rooms=[{"room_id": 5001}, {"room_id": 5002, "enabled": False}],
            autofill={
                "enabled": True,
                "parent_area_ids": [2],
                "exclude_room_ids": [5004],
            },
        )

    def test_manual_first_then_popularity_with_exclusions(self):
        self.tick(0)
        ids = set(self.manager._rooms)
        # 手动启用的 5001 一定在；停用的 5002 留在列表里但不拉流
        self.assertIn(5001, ids)
        self.assertEqual(self.manager._rooms[5002].state, "disabled")
        # 排除列表里的 5004 不会被自动补位
        self.assertNotIn(5004, ids)
        # 父分区 2 里剩下的按人气：5003（7 万）
        self.assertIn(5003, ids)
        first_calls = [room_id for room_id, _qn in self.server.live_playinfo_calls]
        self.assertEqual(first_calls[0], 5001)
        # 自动补位房间带 origin=auto
        self.assertEqual(self.manager._rooms[5003].origin, "auto")
        snapshot = self.manager.snapshot(self.date.now())
        self.assertEqual({item["room_id"] for item in snapshot["rooms"]}, {5001, 5002})
        self.assertIn(
            "disabled", {item["state"] for item in snapshot["rooms"] if item["room_id"] == 5002}
        )

    def test_min_qn_filters_auto_rooms(self):
        self.manager.apply_config(
            live_config(
                max_rooms=4,
                min_qn=10000,
                rooms=[],
                autofill={
                    "enabled": True,
                    "parent_area_ids": [2],
                    "exclude_room_ids": [5001],
                },
            )
        )
        self.tick(0)
        ids = set(self.manager._rooms)
        # 人气最高的 5003 只有 400（蓝光）→ 被 min_qn 挡掉并拉黑
        self.assertNotIn(5003, ids)
        self.assertIn(5003, self.manager._auto_blocked)
        self.tick(1.0)
        # 下一个候选 5004（原画 10000）满足下限
        self.assertIn(5004, self.manager._rooms)
        self.assertEqual(self.manager._rooms[5004].qn, 10000)

    def test_candidates_respect_parent_and_exclude(self):
        self.tick(0)
        candidates = self.manager._candidates
        self.assertTrue(candidates)
        self.assertTrue(all(item["parent_area_id"] == 2 for item in candidates))
        self.assertNotIn(5004, {item["room_id"] for item in candidates})
        self.assertIn(0, self.server.live_area_queries)


class CooldownTests(LiveTestBase):
    def test_three_failures_then_fifteen_minute_cooldown(self):
        room = self.room(5001)
        for index in range(2):
            self.manager.on_connect_error(room, f"失败{index}")
        self.assertEqual(room.state, "waiting")
        self.manager.on_connect_error(room, "第三次")
        self.assertEqual(room.state, "cooldown")
        self.assertIsNotNone(room.cooldown_until)
        remaining = (room.cooldown_until - self.date.now()).total_seconds()
        self.assertGreater(remaining, 890)
        self.tick(60)
        self.assertEqual(room.state, "cooldown")
        self.tick(15 * 60)
        self.assertNotEqual(room.state, "cooldown")
        self.assertEqual(room.failures, 0)


class GateTests(LiveTestBase):
    def config(self):
        return live_config(rooms=[{"room_id": 5001}])

    def test_pause_closes_and_resume_remounts(self):
        self.tick(0)
        room = self.room(5001)
        self.assertEqual(room.state, "playing")
        worker = room.worker
        self.assertIsNotNone(worker)
        self.assertTrue(self.manager.has_active())
        calls = len(self.server.live_playinfo_calls)

        self.gate = False
        self.tick(1.0)
        self.assertEqual(worker.halted, 1)
        self.assertIsNone(room.worker)
        self.assertFalse(self.manager.has_active())
        self.assertEqual(room.state, "waiting")

        self.gate = True
        self.tick(1.0)
        self.assertEqual(room.state, "playing")
        self.assertIsNotNone(room.worker)
        self.assertTrue(self.manager.has_active())
        # 地址还有效：直接重挂，没有多打接口
        self.assertEqual(len(self.server.live_playinfo_calls), calls)

    def test_app_gate_follows_decision(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
            config["running"] = True
            config["max_rate_mbps"] = 3
            config["ratio_mode"]["enabled"] = True
            config["live"] = live_config(rooms=[{"room_id": 5001}])
            with open(f"{tmp}/config.json", "w", encoding="utf-8") as fh:
                json.dump(config, fh)
            app = traffic.TrafficApp(tmp, str(APP_DIR / "index.html"), port=0)
            try:
                app.live.set_gate(app.live_can_transfer)
                with app._cache_lock:
                    app._decision = traffic.Decision(
                        "running", "运行中", 3 * traffic.MIB, True, 0
                    )
                self.assertTrue(app.live.gate_open())
                for state in ("stopped", "outside_window", "cycle_pause", "daily_cap"):
                    with app._cache_lock:
                        app._decision = traffic.Decision(state, state, 0.0, True, 0)
                    self.assertFalse(app.live.gate_open(), state)
                # 已达目标且保底 0：默认 ignore_ratio=True 时直播照常；关掉后才关闸
                with app._cache_lock:
                    app._decision = traffic.Decision(
                        "ratio_reached", "已达目标", 0.0, True, 0
                    )
                self.assertTrue(app.live.gate_open())
                with app._cfg_lock:
                    app.config["live"]["ignore_ratio"] = False
                self.assertFalse(app.live.gate_open())
                with app._cfg_lock:
                    app.config["live"]["ignore_ratio"] = True
                with app._cache_lock:
                    app._decision = traffic.Decision(
                        "ratio_reached", "保底", 0.5 * traffic.MIB, True, 0
                    )
                self.assertTrue(app.live.gate_open())
            finally:
                app.stop()


class BucketTests(unittest.TestCase):
    def test_live_rate_is_subtracted_from_bucket(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
            config["running"] = True
            config["max_rate_mbps"] = 3
            config["ratio_mode"]["enabled"] = False
            config["live"] = live_config(enabled=True, rooms=[{"room_id": 5001}])
            with open(f"{tmp}/config.json", "w", encoding="utf-8") as fh:
                json.dump(config, fh)
            app = traffic.TrafficApp(tmp, str(APP_DIR / "index.html"), port=0)
            try:
                app.live.rate_bps = lambda: 1.5 * traffic.MIB
                app._live_rate_at = -1e18
                app.refresh()
                self.assertAlmostEqual(app.bucket.rate, 1.5 * traffic.MIB, delta=1)
                # 直播占满了：录播令牌桶归零
                app.live.rate_bps = lambda: 4 * traffic.MIB
                app._live_rate_at = -1e18
                app.refresh()
                self.assertEqual(app.bucket.rate, 0.0)
                # 直播关掉后令牌桶回到总限速
                app.live.rate_bps = lambda: 0.0
                app._live_rate_at = -1e18
                app.refresh()
                self.assertAlmostEqual(app.bucket.rate, 3 * traffic.MIB, delta=1)
            finally:
                app.stop()


class CookieHostTests(unittest.TestCase):
    def test_cookie_only_goes_to_bilibili_hosts(self):
        endpoints = traffic.BiliEndpoints()
        self.assertIn("api.live.bilibili.com", endpoints.hosts())
        self.assertIn("live.bilibili.com", endpoints.hosts())
        with tempfile.TemporaryDirectory() as tmp:
            auth = traffic.BiliAuthStore(tmp)
            client = traffic.BiliClient(auth, endpoints, api_min_interval=0.0)
            client.cookies = {"SESSDATA": "FAKE-SESSDATA-TEST"}
            self.assertIn(
                "SESSDATA=FAKE-SESSDATA-TEST",
                client._cookie_header(
                    "https://api.live.bilibili.com/xlive/web-room/v2/index/getRoomPlayInfo"
                ),
            )
            self.assertIn(
                "SESSDATA=FAKE-SESSDATA-TEST",
                client._cookie_header("https://live.bilibili.com/5050"),
            )
            for url in (
                "https://cn-zjhz-cm-02-08.bilivideo.com/live-bvc/1/live_x.flv?expires=1",
                "https://d1--cn-gotcha104.bilivideo.com/live-bvc/1/index.m3u8",
                "https://i0.hdslb.com/bfs/live/cover.jpg",
            ):
                self.assertEqual(client._cookie_header(url), "", url)


class ReenableTests(LiveTestBase):
    def test_disabled_then_enabled_room_comes_back(self):
        self.tick(0)
        room = self.room(5001)
        self.assertEqual(room.state, "playing")
        disabled = traffic.validate_live(
            {"enabled": True, "rooms": [{"room_id": 5001, "enabled": False}]}
        )
        self.manager.apply_config(disabled)
        self.assertEqual(room.state, "disabled")
        self.assertIsNone(room.worker)
        self.tick(1.0)
        self.assertEqual(room.state, "disabled")
        enabled = traffic.validate_live(
            {"enabled": True, "rooms": [{"room_id": 5001, "enabled": True}]}
        )
        self.manager.apply_config(enabled)
        self.tick(2.0)
        self.assertEqual(room.state, "playing")
        self.assertIsNotNone(room.worker)


class HasRoomsTests(LiveTestBase):
    def config(self):
        return live_config(
            rooms=[{"room_id": 5001, "enabled": False}],
            autofill={"enabled": True, "parent_area_ids": [], "exclude_room_ids": []},
        )

    def test_autofill_counts_as_source(self):
        # 手动房间停用 + 自动补位开着：仍算“有源”，否则会先被判成 no_source
        self.assertTrue(self.manager.has_rooms())
        self.manager.apply_config(
            live_config(
                rooms=[{"room_id": 5001, "enabled": False}],
                autofill={"enabled": False, "parent_area_ids": [], "exclude_room_ids": []},
            )
        )
        self.assertFalse(self.manager.has_rooms())
        self.manager.apply_config(live_config(enabled=False, rooms=[{"room_id": 5001}]))
        self.assertFalse(self.manager.has_rooms())


class LegacyConfigTests(unittest.TestCase):
    def test_old_config_without_live_gets_defaults(self):
        raw = copy.deepcopy(traffic.DEFAULT_CONFIG)
        del raw["live"]
        config = traffic.validate_config(raw)
        self.assertEqual(config["live"], traffic.DEFAULT_LIVE)
        self.assertFalse(config["live"]["enabled"])
        self.assertEqual(config["live"]["max_rooms"], 6)
        self.assertEqual(config["live"]["prefer_codec"], "hevc")
        self.assertEqual(config["live"]["min_qn"], 10000)
        self.assertTrue(config["live"]["autofill"]["enabled"])

    def test_live_validation(self):
        traffic.validate_live(
            {
                "enabled": True,
                "max_rooms": 3,
                "prefer_codec": "avc",
                "min_qn": 250,
                "rooms": [{"room_id": 5050, "enabled": True, "note": "备注"}],
                "autofill": {
                    "enabled": False,
                    "parent_area_ids": [2, 3, 2],
                    "exclude_room_ids": [1, 2, 1],
                },
            }
        )
        config = traffic.validate_live({"autofill": {"parent_area_ids": [2, 3, 2]}})
        self.assertEqual(config["autofill"]["parent_area_ids"], [2, 3])
        bad_values = (
            {"max_rooms": 0},
            {"max_rooms": 21},
            {"max_rooms": 3.5},
            {"prefer_codec": "av1"},
            {"min_qn": 123},
            {"rooms": [{"room_id": 0}]},
            {"rooms": [{"room_id": -5}]},
            {"rooms": [{"room_id": "abc"}]},
            {"rooms": [{"room_id": 5050}, {"room_id": 5050}]},
            {"rooms": "不是数组"},
            {"autofill": {"parent_area_ids": "不是数组"}},
            {"autofill": {"exclude_room_ids": [-1]}},
        )
        for bad in bad_values:
            with self.assertRaises(traffic.ConfigError, msg=str(bad)):
                traffic.validate_live(bad)

    def test_parse_room_inputs(self):
        self.assertEqual(traffic.parse_live_room(5050), 5050)
        self.assertEqual(traffic.parse_live_room("5050"), 5050)
        self.assertEqual(traffic.parse_live_room("live.bilibili.com/123"), 123)
        self.assertEqual(traffic.parse_live_room("https://live.bilibili.com/999?x=1"), 999)
        self.assertEqual(traffic.parse_live_room("https://live.bilibili.com/blanc/777"), 777)
        for bad in ("", "abc", "https://evil.example.com/123", None, True, []):
            with self.assertRaises(traffic.ConfigError, msg=repr(bad)):
                traffic.parse_live_room(bad)


class RatioHysteresisTests(unittest.TestCase):
    def setUp(self):
        self.config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        self.now = dt.datetime(2026, 1, 1, 12, 0)
        self.since = dt.datetime(2026, 1, 1, 0, 0)

    def decide(self, rx, tx=200, latched=False):
        return traffic.compute_decision(
            self.config, self.now, self.since, 0, rx, tx, True, True, latched
        )

    def test_reached_latches_until_97_percent(self):
        first = self.decide(600)
        self.assertEqual(first.state, "ratio_reached")
        self.assertTrue(first.ratio_latched)
        # 600 → 目标 600；掉到 590（98.3%）仍算“已达目标”，不重新开跑
        hold = self.decide(590, latched=True)
        self.assertEqual(hold.state, "ratio_reached")
        self.assertTrue(hold.ratio_latched)
        # 回到 97% 以下（600×0.97=582）才恢复
        resumed = self.decide(580, latched=True)
        self.assertEqual(resumed.state, "running")
        self.assertFalse(resumed.ratio_latched)
        # 未锁定状态下 590 直接算未达到
        self.assertEqual(self.decide(590, latched=False).state, "running")

    def test_hysteresis_constant(self):
        self.assertEqual(traffic.RATIO_HYSTERESIS, 0.97)


if __name__ == "__main__":
    unittest.main()
