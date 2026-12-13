"""本地假 B 站服务器：模拟 nav / view / playurl / 搜索 / 扫码 / CDN（支持 Range）。

所有测试都在 127.0.0.1 上跑，不访问公网、不使用真实账号。
"""

import json
import os
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MIB = 1024 * 1024
BLOCK = 256 * 1024
LIVE_CHUNK = 16 * 1024


class FakeBiliServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self):
        self.lock = threading.Lock()
        self.title = "测试用 B 站视频"
        self.aid = 170001
        self.pages = [
            {"cid": 111, "page": 1, "part": "第一段", "duration": 600},
            {"cid": 222, "page": 2, "part": "第二段", "duration": 300},
        ]
        # 真实凭据值都是假的，但测试会拿它们做“绝不泄露”的字符串搜索。
        self.session_cookie = "FAKE-SESSDATA-7c1d9e2b"
        self.csrf_cookie = "FAKE-BILI-JCT-4e8b6a10"
        self.refresh_token = "FAKE-REFRESH-TOKEN-9f3a2d55"
        self.dede_user = "90000001"
        self.qrcode_key = "0123456789abcdef0123456789abcdef"
        self.qr_url = "https://account.bilibili.com/h5/account-h5/auth/fake"
        self.poll_codes = [86101, 86090, 0]
        self.poll_index = 0
        self.logged_in = False
        self.nav_code = 0
        self.risk_code = None
        self.risk_http = None
        self.cdn_generation = 1
        self.cdn_size = 400 * MIB
        self.block = os.urandom(BLOCK)
        self.bytes_served = 0
        self.api_calls = 0
        self.playurl_calls = 0
        self.heartbeats = []
        self.signed_playurl = 0
        self.cdn_403 = 0
        self.last_query = {}
        # --- 直播（v1.2） -------------------------------------------------
        self.live_rate = 512 * 1024          # 每路 0.5 MiB/s
        self.live_url_ttl = 900              # 播放地址有效期（秒）
        self.live_streams = 0                # 当前打开的 FLV 连接数
        self.live_stream_peak = 0
        self.live_stop = threading.Event()   # 置位后所有 FLV 立刻结束
        self.live_playinfo_calls = []        # [(room_id, qn)]
        self.live_area_queries = []          # getListByAreaID 的 areaId
        self.live_headers = []               # 每个 FLV 请求的头
        self.live_room_bytes = {}            # room_id -> 已推送字节
        self.live_room_conns = {}            # room_id -> 打开次数
        self.live_end_rooms = set()          # 放进来的房间：服务端主动结束连接
        self.live_url_seq = 0                # 每次发地址自增，保证 URL 会变
        self.live_rooms = {
            5001: {
                "title": "直播一号",
                "uname": "主播甲",
                "area": "网游",
                "parent_area_id": 2,
                "legacy_area": 86,
                "live_status": 1,
                "online": 90000,
                "accept_qn": [10000, 400, 250],
                "codecs": ["hevc", "avc"],
            },
            5002: {
                "title": "直播二号",
                "uname": "主播乙",
                "area": "手游",
                "parent_area_id": 3,
                "legacy_area": 35,
                "live_status": 1,
                "online": 80000,
                "accept_qn": [10000],
                "codecs": ["avc"],
            },
            5003: {
                "title": "直播三号",
                "uname": "主播丙",
                "area": "网游",
                "parent_area_id": 2,
                "legacy_area": 86,
                "live_status": 1,
                "online": 70000,
                "accept_qn": [400, 250],
                "codecs": ["avc"],
            },
            5004: {
                "title": "候选四号",
                "uname": "主播丁",
                "area": "网游",
                "parent_area_id": 2,
                "legacy_area": 86,
                "live_status": 1,
                "online": 60000,
                "accept_qn": [10000],
                "codecs": ["hevc"],
            },
            5005: {
                "title": "候选五号",
                "uname": "主播戊",
                "area": "娱乐",
                "parent_area_id": 1,
                "legacy_area": 21,
                "live_status": 1,
                "online": 50000,
                "accept_qn": [250],
                "codecs": ["avc"],
            },
        }
        super().__init__(("127.0.0.1", 0), FakeBiliHandler)

    # -- 辅助 -------------------------------------------------------------
    @property
    def base(self):
        return f"http://127.0.0.1:{self.server_address[1]}"

    def add_bytes(self, count):
        with self.lock:
            self.bytes_served += count

    def counter(self, name):
        with self.lock:
            setattr(self, name, getattr(self, name) + 1)

    def play_url(self, cid, qn, bandwidth):
        return (
            f"{self.base}/video/{cid}.m4s?gen={self.cdn_generation}"
            f"&qn={qn}&bw={bandwidth}&deadline={int(time.time()) + 900}"
        )

    # -- 直播辅助 ---------------------------------------------------------
    def live_room(self, room_id):
        with self.lock:
            return dict(self.live_rooms.get(room_id) or {})

    def set_live_status(self, room_id, status):
        with self.lock:
            room = self.live_rooms.get(room_id)
            if room is not None:
                room["live_status"] = int(status)

    def live_url(self, room_id, codec, qn):
        """返回 (base_url, extra)：与真实接口一样，expires 放在 extra 里。"""
        expires = int(time.time()) + int(self.live_url_ttl)
        self.live_url_seq += 1
        base = f"/live/{room_id}.flv?qn={qn}&codec={codec}&"
        extra = f"expires={expires}&pt=web&room={room_id}&gen={self.live_url_seq}"
        return base, extra

    def add_live_bytes(self, room_id, count):
        with self.lock:
            self.live_room_bytes[room_id] = self.live_room_bytes.get(room_id, 0) + count


class FakeBiliHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: FakeBiliServer

    def log_message(self, _format, *args):
        return

    # -- 输出 -------------------------------------------------------------
    def _send(self, status, body=b"", content_type="application/json; charset=utf-8",
              headers=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        for key, value in (headers or []):
            self.send_header(key, value)
        self.end_headers()
        if body:
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
        self.close_connection = True

    def _json(self, payload, status=200, headers=None):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send(status, body, headers=headers)

    def _risk(self):
        """返回 True 表示已按风控拒绝。"""
        server = self.server
        if server.risk_http:
            self._json({"code": -352, "message": "请求被拦截"}, status=server.risk_http)
            return True
        if server.risk_code:
            self._json({"code": server.risk_code, "message": "请求被拦截"})
            return True
        return False

    # -- 路由 -------------------------------------------------------------
    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        query = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}
        self.server.counter("api_calls") if path.startswith("/x/") else None
        if path == "/":
            self._send(
                200,
                b"<html>fake bilibili</html>",
                "text/html; charset=utf-8",
                [("Set-Cookie", "buvid3=FAKE-BUVID3-0001; Path=/")],
            )
            return
        if path.startswith("/video/"):
            self._serve_cdn(path, query)
            return
        if path.startswith("/live/"):
            self._serve_live(path, query)
            return
        if path == "/room/v1/Area/getList":
            self._json(
                {
                    "code": 0,
                    "message": "0",
                    "data": [
                        {"id": "2", "name": "网游", "list": [{"id": "86", "name": "英雄联盟"}]},
                        {"id": "3", "name": "手游", "list": [{"id": "35", "name": "王者荣耀"}]},
                        {"id": "1", "name": "娱乐", "list": [{"id": "21", "name": "唱见"}]},
                    ],
                }
            )
            return
        if path == "/room/v1/Area/getListByAreaID":
            area_id = int(query.get("areaId") or 0)
            with self.server.lock:
                self.server.live_area_queries.append(area_id)
                rooms = [
                    (room_id, dict(item))
                    for room_id, item in self.server.live_rooms.items()
                ]
            if area_id != 0:
                rooms = [
                    (room_id, item)
                    for room_id, item in rooms
                    if item["legacy_area"] == area_id
                ]
            rooms.sort(key=lambda pair: -pair[1]["online"])
            self._json(
                {
                    "code": 0,
                    "message": "0",
                    "data": [
                        {
                            "roomid": room_id,
                            "uid": 1000 + room_id,
                            "title": item["title"],
                            "uname": item["uname"],
                            "online": item["online"],
                            "area": item["legacy_area"],
                            "area_v2_id": item["legacy_area"],
                            "area_v2_name": item["area"],
                            "area_v2_parent_id": item["parent_area_id"],
                            "area_v2_parent_name": "父分区",
                        }
                        for room_id, item in rooms
                    ],
                }
            )
            return
        if path == "/xlive/web-room/v2/index/getRoomPlayInfo":
            self._live_playinfo(query)
            return
        if path == "/room/v1/Room/get_info":
            room_id = int(query.get("room_id") or 0)
            room = self.server.live_room(room_id)
            if not room:
                self._json({"code": 1, "message": "直播间不存在", "data": None})
                return
            self._json(
                {
                    "code": 0,
                    "message": "0",
                    "data": {
                        "room_id": room_id,
                        "uid": 1000 + room_id,
                        "title": room["title"],
                        "area_id": room["legacy_area"],
                        "area_name": room["area"],
                        "parent_area_id": room["parent_area_id"],
                        "parent_area_name": "父分区",
                        "live_status": room["live_status"],
                        "online": room["online"],
                    },
                }
            )
            return
        if path == "/live_user/v1/UserInfo/get_anchor_in_room":
            room_id = int(query.get("roomid") or 0)
            room = self.server.live_room(room_id)
            if not room:
                self._json({"code": 1, "message": "没有这个主播", "data": None})
                return
            self._json(
                {
                    "code": 0,
                    "message": "0",
                    "data": {"info": {"uid": 1000 + room_id, "uname": room["uname"]}},
                }
            )
            return
        if path == "/x/web-interface/nav":
            if self._risk():
                return
            data = {
                "isLogin": self.server.logged_in,
                "wbi_img": {
                    "img_url": "https://i0.hdslb.com/bfs/wbi/"
                    "7cd084941338484aae1ad9425b84077c.png",
                    "sub_url": "https://i0.hdslb.com/bfs/wbi/"
                    "4932caff0ff746eab6f01bf08b70ac45.png",
                },
            }
            if self.server.logged_in:
                data["uname"] = "测试账号"
                data["vipStatus"] = 1
                data["vip_label"] = {"text": "年度大会员"}
            code = self.server.nav_code
            message = "0" if code == 0 else "账号未登录"
            self._json({"code": code, "message": message, "data": data})
            return
        if path == "/x/web-interface/view":
            if self._risk():
                return
            self._json(
                {
                    "code": 0,
                    "message": "0",
                    "data": {
                        "bvid": query.get("bvid"),
                        "aid": self.server.aid,
                        "title": self.server.title,
                        "duration": 900,
                        "videos": len(self.server.pages),
                        "pages": self.server.pages,
                    },
                }
            )
            return
        if path == "/x/player/wbi/playurl":
            if self._risk():
                return
            self.server.playurl_calls += 1
            if query.get("w_rid") and query.get("wts"):
                self.server.signed_playurl += 1
            cid = int(query.get("cid") or 111)
            streams = [
                {
                    "id": 127,
                    "bandwidth": 40_000_000,
                    "codecs": "av01.0.16M.08",
                    "width": 7680,
                    "height": 4320,
                    "baseUrl": self.server.play_url(cid, 127, 40_000_000),
                    "backupUrl": [],
                },
                {
                    "id": 80,
                    "bandwidth": 6_000_000,
                    "codecs": "avc1.640028",
                    "width": 1920,
                    "height": 1080,
                    "baseUrl": self.server.play_url(cid, 80, 6_000_000),
                    "backupUrl": [],
                },
                {
                    "id": 32,
                    "bandwidth": 900_000,
                    "codecs": "hev1.1.6.L120.90",
                    "width": 852,
                    "height": 480,
                    "baseUrl": self.server.play_url(cid, 32, 900_000),
                    "backupUrl": [],
                },
            ]
            self._json(
                {
                    "code": 0,
                    "message": "0",
                    "data": {
                        "quality": 127,
                        "accept_quality": [127, 80, 32],
                        "dash": {
                            "duration": 900,
                            "video": streams,
                            "audio": [
                                {
                                    "id": 30280,
                                    "bandwidth": 320_000,
                                    "baseUrl": self.server.play_url(cid, 30280, 320_000),
                                }
                            ],
                        },
                    },
                }
            )
            return
        if path == "/x/web-interface/wbi/search/type":
            if self._risk():
                return
            self._json(
                {
                    "code": 0,
                    "data": {
                        "result": [
                            {
                                "bvid": "BV1GJ411x7h7",
                                "title": "<em class=\"keyword\">测试</em>视频一",
                                "duration": "12:34",
                                "author": "作者甲",
                                "play": 12345,
                            },
                            {
                                "bvid": "not-a-bvid",
                                "title": "脏数据",
                                "duration": "x",
                                "author": "作者乙",
                                "play": 1,
                            },
                        ]
                    },
                }
            )
            return
        if path == "/x/passport-login/web/qrcode/generate":
            self._json(
                {
                    "code": 0,
                    "data": {"url": self.server.qr_url, "qrcode_key": self.server.qrcode_key},
                }
            )
            return
        if path == "/x/passport-login/web/qrcode/poll":
            sequence = self.server.poll_codes
            index = min(self.server.poll_index, len(sequence) - 1)
            self.server.poll_index += 1
            code = sequence[index]
            if code != 0:
                self._json({"code": 0, "data": {"code": code, "message": "未完成"}})
                return
            headers = [
                ("Set-Cookie", f"SESSDATA={self.server.session_cookie}; Path=/; HttpOnly"),
                ("Set-Cookie", f"bili_jct={self.server.csrf_cookie}; Path=/"),
                ("Set-Cookie", f"DedeUserID={self.server.dede_user}; Path=/"),
            ]
            self.server.logged_in = True
            self._json(
                {
                    "code": 0,
                    "data": {
                        "code": 0,
                        "message": "",
                        "refresh_token": self.server.refresh_token,
                    },
                },
                headers=headers,
            )
            return
        self._json({"code": -404, "message": "not found"})

    def do_POST(self):
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        form = {k: v[0] for k, v in urllib.parse.parse_qs(raw.decode("utf-8", "replace")).items()}
        self.server.counter("api_calls")
        if path == "/x/click-interface/web/heartbeat":
            if self._risk():
                return
            with self.server.lock:
                self.server.heartbeats.append(form)
            self._json({"code": 0, "data": {"ok": 1}})
            return
        self._json({"code": -404, "message": "not found"})

    # -- 直播 -------------------------------------------------------------
    def _live_playinfo(self, query):
        server = self.server
        room_id = int(query.get("room_id") or 0)
        qn = int(query.get("qn") or 0)
        with server.lock:
            server.live_playinfo_calls.append((room_id, qn))
            room = dict(server.live_rooms.get(room_id) or {})
        if not room:
            self._json({"code": 1, "message": "直播间不存在", "data": None})
            return
        accept = [int(item) for item in room["accept_qn"]]
        # 实测行为：请求的 qn 不在 accept_qn 里时，返回一个更低的 current_qn
        # （未登录请求 30000 常拿到 250），accept_qn 仍是完整列表。
        current = qn if qn in accept else (min(accept) if accept else 0)
        codecs = []
        for name in room["codecs"]:
            base, extra = server.live_url(room_id, name, current)
            codecs.append(
                {
                    "codec_name": name,
                    "current_qn": current,
                    "accept_qn": accept,
                    "base_url": base,
                    "url_info": [{"host": server.base, "extra": extra, "stream_ttl": 0}],
                }
            )
        playurl = {
            "g_qn_desc": [
                {"qn": value, "desc": desc}
                for value, desc in (
                    (30000, "杜比"),
                    (20000, "4K"),
                    (15000, "2K"),
                    (10000, "原画"),
                    (400, "蓝光"),
                    (250, "超清"),
                    (150, "高清"),
                    (80, "流畅"),
                )
            ],
            "stream": [
                {
                    "protocol_name": "http_stream",
                    "format": [{"format_name": "flv", "codec": codecs}],
                },
                {
                    "protocol_name": "http_hls",
                    "format": [
                        {
                            "format_name": "ts",
                            "codec": [
                                {
                                    "codec_name": "avc",
                                    "current_qn": current,
                                    "accept_qn": accept,
                                    "base_url": f"/live/{room_id}.m3u8",
                                    "url_info": [{"host": server.base, "extra": ""}],
                                }
                            ],
                        }
                    ],
                },
            ],
        }
        self._json(
            {
                "code": 0,
                "message": "0",
                "data": {
                    "room_id": room_id,
                    "uid": 1000 + room_id,
                    "live_status": room["live_status"],
                    "live_time": int(time.time()) - 600,
                    "playurl_info": {"playurl": playurl},
                },
            }
        )

    def _serve_live(self, path, query):
        server = self.server
        try:
            room_id = int(path.rsplit("/", 1)[-1].split(".", 1)[0])
        except ValueError:
            self._send(404, b"bad room", "text/plain; charset=utf-8")
            return
        if int(query.get("room") or room_id) != room_id:
            self._send(400, b"bad query", "text/plain; charset=utf-8")
            return
        with server.lock:
            server.live_headers.append({k.lower(): v for k, v in self.headers.items()})
            server.live_streams += 1
            server.live_stream_peak = max(server.live_stream_peak, server.live_streams)
            server.live_room_conns[room_id] = server.live_room_conns.get(room_id, 0) + 1
        rate = max(1, int(server.live_rate))
        chunk = server.block[:LIVE_CHUNK]
        try:
            self.send_response(200)
            self.send_header("Content-Type", "video/x-flv")
            self.send_header("Connection", "close")
            self.end_headers()
            same = self.wfile
            same.write(b"FLV\x01\x05\x00\x00\x00\x09\x00\x00\x00\x00")
            same.flush()
            sent = 13
            server.add_live_bytes(room_id, sent)
            started = time.monotonic()
            while not server.live_stop.is_set():
                room = server.live_room(room_id)
                if int(room.get("live_status") or 0) != 1:
                    break
                if room_id in server.live_end_rooms:
                    break
                same.write(chunk)
                same.flush()
                sent += len(chunk)
                server.add_live_bytes(room_id, len(chunk))
                delay = started + sent / rate - time.monotonic()
                if delay > 0:
                    time.sleep(min(delay, 0.5))
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            with server.lock:
                server.live_streams = max(0, server.live_streams - 1)

    # -- CDN --------------------------------------------------------------
    def _serve_cdn(self, path, query):
        server = self.server
        if int(query.get("gen") or 0) != server.cdn_generation:
            server.cdn_403 += 1
            self._send(403, b"expired", "text/plain; charset=utf-8")
            return
        start = 0
        end = server.cdn_size - 1
        header = self.headers.get("Range", "")
        if header.startswith("bytes="):
            spec = header[6:]
            first, _, last = spec.partition("-")
            try:
                start = int(first)
                if last:
                    end = min(int(last), server.cdn_size - 1)
            except ValueError:
                start, end = 0, server.cdn_size - 1
        if start >= server.cdn_size:
            self._send(
                416,
                b"",
                "text/plain; charset=utf-8",
                [("Content-Range", f"bytes */{server.cdn_size}")],
            )
            return
        length = end - start + 1
        self.send_response(206)
        self.send_header("Content-Type", "video/mp4")
        self.send_header("Content-Length", str(length))
        self.send_header("Content-Range", f"bytes {start}-{end}/{server.cdn_size}")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Connection", "close")
        self.end_headers()
        block = server.block
        offset = start % len(block)
        remaining = length
        try:
            while remaining > 0:
                piece = block[offset : offset + BLOCK]
                if not piece:
                    offset = 0
                    continue
                if len(piece) > remaining:
                    piece = piece[:remaining]
                self.wfile.write(piece)
                remaining -= len(piece)
                offset += len(piece)
                if offset >= len(block):
                    offset = 0
                server.add_bytes(len(piece))
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass


class FakeBili:
    """上下文管理器：起服务、给三个 base URL。"""

    def __init__(self):
        self.server = FakeBiliServer()
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.02},
            daemon=True,
        )

    @property
    def base(self):
        return self.server.base

    def env(self):
        return {
            "BILI_API_BASE": self.base,
            "BILI_PASSPORT_BASE": self.base,
            "BILI_WEB_BASE": self.base,
            "BILI_LIVE_BASE": self.base,
            "BILI_LIVE_WEB_BASE": self.base,
        }

    def __enter__(self):
        self.thread.start()
        return self.server

    def __exit__(self, exc_type, exc, tb):
        self.server.live_stop.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        return False
