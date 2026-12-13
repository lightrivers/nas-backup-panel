"""8686 网页登录测试：群晖账号 + 2FA，和兼容认证服务 8768 共用登录，8768 不可达时直连 DSM 兜底。

本地起三样东西（都只监听 127.0.0.1）：
- 假 DSM：实现 SYNO.API.Auth login/logout 和 SYNO.Core.Group.Member list，带调用计数；
- 假 8768：路由仿照兼容认证服务 server.py（本机请求放行，/api/me 走 handle_get，/api/login、
  /api/logout 走 handle_post），登录逻辑**直接加载兼容认证服务真实的 server/auth.py**（只读，不改），
  这样能验证 8686 和真实 8768 的请求/响应格式确实对得上；另有 noauth / error500 / slow 模式；
- 8686 本身（TrafficApp + 真实的 app/auth.py）。

兼容认证服务源码不在本机时（比如在 NAS 上跑测试），依赖它的用例自动跳过。
"""
import copy
import http.client
import importlib.util
import io
import json
import logging
import os
import socket
import sys
import tempfile
import threading
import time
import types
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

APP_DIR = Path(__file__).resolve().parents[1] / "app"
sys.path.insert(0, str(APP_DIR))
sys.dont_write_bytecode = True

import auth as webauth  # noqa: E402  (app/auth.py)
import traffic  # noqa: E402

_PHOTO_AUTH_ENV = os.environ.get("PHOTO_FM_AUTH_PY", "").strip()
PHOTO_AUTH_PY = Path(_PHOTO_AUTH_ENV) if _PHOTO_AUTH_ENV else None
HAVE_PHOTO = bool(PHOTO_AUTH_PY and PHOTO_AUTH_PY.is_file())

USER = "admin"
PASSWORD = "pw-正确的密码"
OTP = "123456"


# ---------------------------------------------------------------- 假 DSM
class FakeDSM:
    """state 可在测试中途改：need_otp / admins / mode(ok|block|no_sid|group_error)。"""

    def __init__(self):
        self.state = {"need_otp": True, "admins": [USER], "mode": "ok"}
        self.calls = []
        self.lock = threading.Lock()
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                q = {k: v[0] for k, v in urllib.parse.parse_qs(self.rfile.read(n).decode("utf-8")).items()}
                st = outer.state
                with outer.lock:
                    outer.calls.append((q.get("api"), q.get("method")))
                api, method = q.get("api"), q.get("method")
                if st.get("mode") == "block":
                    out = {"success": False, "error": {"code": 407}}
                elif api == "SYNO.API.Auth" and method == "login":
                    if q.get("account") not in (USER, "bob") or q.get("passwd") != PASSWORD:
                        out = {"success": False, "error": {"code": 400}}
                    elif st.get("need_otp") and not q.get("otp_code"):
                        out = {"success": False, "error": {"code": 403}}
                    elif st.get("need_otp") and q.get("otp_code") != OTP:
                        out = {"success": False, "error": {"code": 404}}
                    elif st.get("mode") == "no_sid":
                        out = {"success": True, "data": {}}
                    else:
                        out = {"success": True, "data": {"sid": "DSMSID"}}
                elif api == "SYNO.API.Auth" and method == "logout":
                    out = {"success": True, "data": {}}
                elif api == "SYNO.Core.Group.Member":
                    if q.get("group") != "administrators":
                        out = {"success": False, "error": {"code": 3201}}
                    elif st.get("mode") == "group_error":
                        out = {"success": False, "error": {"code": 105}}
                    else:
                        out = {"success": True, "data": {"users": [{"name": u} for u in st.get("admins") or []]}}
                else:
                    out = {"success": False, "error": {"code": 103}}
                b = json.dumps(out).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.srv.daemon_threads = True
        self.url = "http://127.0.0.1:%d" % self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def logins(self):
        with self.lock:
            return sum(1 for c in self.calls if c == ("SYNO.API.Auth", "login"))

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


# ---------------------------------------------------------------- 假 8768（真实 auth.py）
def load_photo_auth(work_dir, dsm_url):
    """只读加载兼容认证服务的 server/auth.py；给它一个假的 config 模块。"""
    fake_cfg = types.ModuleType("config")
    fake_cfg.ALLOWED_USER = USER
    fake_cfg.SESSION_DAYS = 30
    fake_cfg.NAS_DSM_PORT = 5000
    fake_cfg.WORK = work_dir
    os.environ["PHOTO_FM_AUTH_DIR"] = os.path.join(work_dir, "auth")
    os.environ["PHOTO_FM_DSM_URL"] = dsm_url
    saved = sys.modules.get("config")
    sys.modules["config"] = fake_cfg
    try:
        spec = importlib.util.spec_from_file_location("photo_fm_auth_under_test", str(PHOTO_AUTH_PY))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        if saved is None:
            sys.modules.pop("config", None)
        else:
            sys.modules["config"] = saved
    mod.init()
    return mod


class FakePhoto:
    """模式：real（真实 auth.py）/ noauth（兼容认证服务关了登录）/ error500 / slow（登录不回应）。"""

    def __init__(self, photo_auth):
        self.pa = photo_auth
        self.mode = "real"
        self.seen_cookies = []
        self.me_calls = 0
        self.login_calls = 0
        self.slow_secs = 2.0
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _plain(self, code, text):
                b = text.encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def do_GET(self):
                outer.seen_cookies.append(self.headers.get("Cookie"))
                path = urllib.parse.urlsplit(self.path).path
                if path == "/api/me":
                    outer.me_calls += 1
                    if outer.mode == "noauth":
                        b = json.dumps({"ok": True, "user": None, "auth": False}).encode()
                        self.send_response(200)
                        self.send_header("Content-Length", str(len(b)))
                        self.end_headers()
                        self.wfile.write(b)
                        return
                    if outer.mode == "error500":
                        return self._plain(500, "boom")
                    if outer.pa.handle_get(self, path, {}):
                        return
                self._plain(404, "not found")

            def do_POST(self):
                outer.seen_cookies.append(self.headers.get("Cookie"))
                path = urllib.parse.urlsplit(self.path).path
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(n).decode("utf-8") or "{}") if n else {}
                if path == "/api/login":
                    outer.login_calls += 1
                if outer.mode == "noauth":
                    return self._plain(404, "not found")
                if outer.mode == "error500":
                    return self._plain(500, "Internal Server Error")
                if outer.mode == "slow" and path == "/api/login":
                    time.sleep(outer.slow_secs)
                    return
                if outer.pa.handle_post(self, path, body):
                    return
                self._plain(404, "not found")

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.srv.daemon_threads = True
        self.port = self.srv.server_address[1]
        self.url = "http://127.0.0.1:%d" % self.port
        threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


def closed_port_url():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return "http://127.0.0.1:%d" % port


class Clock:
    def __init__(self):
        self.t = time.time()

    def __call__(self):
        return self.t


# ---------------------------------------------------------------- 8686 客户端
def http_req(port, method, path, body=None, cookie=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if cookie:
        hdrs["Cookie"] = cookie
    conn.request(method, path, body=data, headers=hdrs)
    resp = conn.getresponse()
    raw = resp.read()
    conn.close()
    try:
        obj = json.loads(raw.decode("utf-8")) if raw else None
    except ValueError:
        obj = None
    return resp.status, obj, resp.headers, raw


def cookie_value(headers, name):
    for c in headers.get_all("Set-Cookie") or []:
        k, _, rest = c.partition("=")
        if k.strip() == name:
            return rest.split(";", 1)[0]
    return None


class LoginTestBase(unittest.TestCase):
    use_photo = True

    def setUp(self):
        if self.use_photo and not HAVE_PHOTO:
            self.skipTest("兼容认证服务 auth.py 不在本机：%s" % PHOTO_AUTH_PY)
        self.tmp = tempfile.TemporaryDirectory()
        self.dsm = FakeDSM()
        self.photo = None
        if self.use_photo:
            self.pa = load_photo_auth(os.path.join(self.tmp.name, "photo"), self.dsm.url)
            self.photo = FakePhoto(self.pa)
        data_dir = os.path.join(self.tmp.name, "data")
        os.makedirs(data_dir)
        config = traffic.validate_config(copy.deepcopy(traffic.DEFAULT_CONFIG))
        config["running"] = False
        config["sources"] = [{"url": "http://127.0.0.1:9/never", "enabled": False, "max_rate_mbps": 0}]
        with open(os.path.join(data_dir, "config.json"), "w", encoding="utf-8") as fh:
            json.dump(config, fh)
        self.data_dir = data_dir
        self.clock = Clock()
        self.auth = self.make_auth()
        self.app = traffic.TrafficApp(
            data_dir, str(APP_DIR / "index.html"), port=0, bind_host="127.0.0.1", auth=self.auth
        )
        self.httpd = self.app.create_http_server()
        self.thread = threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.app.start()
        self.thread.start()
        self.port = self.app.port
        # 日志里不能出现密码 / 验证码 / token
        self.log_buf = io.StringIO()
        self.log_handler = logging.StreamHandler(self.log_buf)
        logging.getLogger().addHandler(self.log_handler)
        logging.getLogger().setLevel(logging.INFO)

    def make_auth(self, photo_url=None):
        return webauth.WebAuth(
            self.data_dir,
            allowed_user=USER,
            photo_url=photo_url if photo_url is not None else (self.photo.url if self.photo else closed_port_url()),
            dsm_url=self.dsm.url,
            clock=self.clock,
        )

    def tearDown(self):
        logging.getLogger().removeHandler(self.log_handler)
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)
        self.app.stop()
        if self.photo:
            self.photo.stop()
        self.dsm.stop()
        self.tmp.cleanup()
        logs = self.log_buf.getvalue()
        self.assertNotIn(PASSWORD, logs)
        self.assertNotIn(OTP, logs)

    def req(self, method, path, body=None, cookie=None, headers=None):
        return http_req(self.port, method, path, body, cookie, headers)

    def login(self, user=USER, password=PASSWORD, otp=OTP, remember=True):
        return self.req("POST", "/api/login", {"user": user, "pass": password, "otp": otp, "remember": remember})

    def photo_login_direct(self):
        """模拟用户先在 8768 登录：直接调兼容认证服务 /api/login，拿到 fm_sid。"""
        status, obj, headers, _ = http_req(
            self.photo.port, "POST", "/api/login", {"user": USER, "pass": PASSWORD, "otp": OTP, "remember": True}
        )
        self.assertEqual(status, 200, obj)
        tok = cookie_value(headers, "fm_sid")
        self.assertTrue(tok)
        return tok


# ================================================================ 未登录行为
class UnauthenticatedTests(LoginTestBase):
    def test_page_redirects_to_login(self):
        for path in ("/", "/index.html"):
            status, _obj, headers, _ = self.req("GET", path)
            self.assertEqual(status, 302, path)
            self.assertEqual(headers.get("Location"), "/login")
        status, _obj, headers, raw = self.req("HEAD", "/")
        self.assertEqual(status, 302)

    def test_api_returns_401_json_with_login_flag(self):
        for method, path in (
            ("GET", "/api/status"),
            ("GET", "/api/config"),
            ("GET", "/api/backup/overview"),
            ("GET", "/api/history"),
            ("GET", "/static/app.js"),
            ("GET", "/whatever.css"),
            ("POST", "/api/config"),
            ("POST", "/api/control"),
            ("POST", "/api/backup/request"),
        ):
            status, obj, headers, _ = self.req(method, path, body={} if method == "POST" else None)
            self.assertEqual(status, 401, (method, path))
            self.assertTrue(obj["login"], (method, path))
            self.assertNotIn("WWW-Authenticate", headers)

    def test_login_page_and_me_are_public(self):
        status, _obj, headers, raw = self.req("GET", "/login")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers.get("Content-Type"))
        self.assertIn("Content-Security-Policy", headers)
        self.assertIn("/api/login".encode(), raw)
        status, obj, _h, _ = self.req("GET", "/api/me")
        self.assertEqual(status, 401)
        self.assertEqual(obj["ok"], False)
        self.assertTrue(obj["login"])

    def test_bad_cookie_values_are_not_forwarded(self):
        for cookie in ("fm_sid=", "fm_sid=a b c", "fm_sid=" + "x" * 400, "fm_sid=\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9"):
            try:
                status, _obj, _h, _ = self.req("GET", "/api/status", cookie=cookie)
            except (UnicodeEncodeError, ValueError):
                continue
            self.assertEqual(status, 401, cookie)
        self.assertEqual(self.photo.me_calls, 0)


# ================================================================ 共用登录：fm_sid
class SharedLoginTests(LoginTestBase):
    def test_valid_fm_sid_from_8768_logs_in(self):
        tok = self.photo_login_direct()
        status, obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        status, obj, _h, _ = self.req("GET", "/api/me", cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        self.assertEqual(obj, {"ok": True, "user": USER, "via": "photo"})
        status, _obj, _h, _ = self.req("GET", "/", cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        # 已登录打开登录页 → 回主页
        status, _obj, headers, _ = self.req("GET", "/login", cookie="fm_sid=" + tok)
        self.assertEqual(status, 302)
        self.assertEqual(headers.get("Location"), "/")

    def test_invalid_fm_sid_is_401(self):
        status, obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + "0" * 64)
        self.assertEqual(status, 401)
        status, _obj, headers, _ = self.req("GET", "/", cookie="fm_sid=" + "0" * 64)
        self.assertEqual(status, 302)

    def test_only_fm_sid_cookie_is_forwarded(self):
        tok = self.photo_login_direct()
        self.photo.seen_cookies.clear()
        status, _obj, _h, _ = self.req(
            "GET", "/api/status", cookie="other=secret; fm_sid=%s; id=dsmcookie; did=x" % tok
        )
        self.assertEqual(status, 200)
        self.assertEqual(self.photo.seen_cookies, ["fm_sid=" + tok])

    def test_me_result_cached_60s(self):
        tok = self.photo_login_direct()
        self.photo.me_calls = 0
        for _ in range(5):
            status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
            self.assertEqual(status, 200)
        self.assertEqual(self.photo.me_calls, 1)
        # 8768 那边退出后，缓存期内仍有效，过了 60 秒就失效
        self.pa.drop_session(tok)
        self.clock.t += 30
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        self.clock.t += 31
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
        self.assertEqual(status, 401)
        self.assertEqual(self.photo.me_calls, 2)

    def test_concurrent_requests_ask_8768_once(self):
        tok = self.photo_login_direct()
        self.photo.me_calls = 0
        results = []

        def worker():
            results.append(self.req("GET", "/api/status", cookie="fm_sid=" + tok)[0])

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results, [200] * 8)
        self.assertEqual(self.photo.me_calls, 1)

    def test_8768_noauth_mode_is_not_logged_in(self):
        """兼容认证服务关了登录时 /api/me 回 200 user=null，不能当成已登录。"""
        self.photo.mode = "noauth"
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + "a" * 64)
        self.assertEqual(status, 401)

    def test_8768_other_user_rejected(self):
        auth = webauth.WebAuth(self.data_dir, allowed_user="someone_else", photo_url=self.photo.url,
                               dsm_url=self.dsm.url, clock=self.clock)
        self.app.auth = auth
        tok = self.photo_login_direct()
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
        self.assertEqual(status, 401)


# ================================================================ 在 8686 登录（转发 8768）
class ForwardLoginTests(LoginTestBase):
    def test_login_via_8686_sets_fm_sid_usable_on_8768(self):
        status, obj, headers, _ = self.login()
        self.assertEqual(status, 200, obj)
        self.assertEqual(obj["via"], "photo")
        self.assertEqual(obj["user"], USER)
        cookies = headers.get_all("Set-Cookie")
        self.assertEqual(len(cookies), 1)
        self.assertTrue(cookies[0].startswith("fm_sid="))
        self.assertIn("HttpOnly", cookies[0])
        self.assertIn("SameSite=Lax", cookies[0])
        self.assertIn("Max-Age=2592000", cookies[0])
        self.assertNotIn("Domain", cookies[0])
        self.assertNotIn("Secure", cookies[0])
        tok = cookie_value(headers, "fm_sid")
        # 8768 认这个 cookie（= 在 8686 登录后 8768 也是登录状态）
        status, me, _h, _ = http_req(self.photo.port, "GET", "/api/me", cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        self.assertEqual(me["user"], USER)
        # 8686 也认，且不用再问 8768（登录时已缓存）
        self.photo.me_calls = 0
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        self.assertEqual(self.photo.me_calls, 0)
        # 本地没有建 dl_sid 会话
        self.assertEqual(self.auth.session_count(), 0)

    def test_remember_false_session_cookie(self):
        status, obj, headers, _ = self.login(remember=False)
        self.assertEqual(status, 200, obj)
        self.assertNotIn("Max-Age", headers.get("Set-Cookie"))

    def test_need_otp_then_ok(self):
        status, obj, _h, _ = self.login(otp="")
        self.assertEqual(status, 428)
        self.assertTrue(obj["need_otp"])
        self.assertEqual(obj["code"], "need_otp")
        self.assertIn("验证码", obj["error"])
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 200, obj)

    def test_wrong_otp(self):
        status, obj, headers, _ = self.login(otp="000000")
        self.assertEqual(status, 401)
        self.assertEqual(obj["code"], "bad_otp")
        self.assertIn("两步验证码不正确", obj["error"])
        self.assertIsNone(headers.get("Set-Cookie"))

    def test_wrong_password(self):
        status, obj, _h, _ = self.login(password="nope")
        self.assertEqual(status, 401)
        self.assertEqual(obj["code"], "bad_password")

    def test_not_admin(self):
        self.dsm.state["admins"] = ["someone"]
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 403)
        self.assertEqual(obj["code"], "not_admin")

    def test_not_allowed_user_blocked_locally(self):
        before = self.photo.login_calls
        status, obj, _h, _ = self.login(user="bob")
        self.assertEqual(status, 403)
        self.assertEqual(obj["code"], "not_allowed")
        self.assertEqual(self.photo.login_calls, before)   # 没转发
        self.assertEqual(self.dsm.logins(), 0)

    def test_empty_and_malformed(self):
        status, obj, _h, _ = self.login(password="")
        self.assertEqual(status, 400)
        status, obj, _h, _ = self.req("POST", "/api/login", ["x"])
        self.assertEqual(status, 400)
        status, obj, _h, _ = self.req("POST", "/api/login", None, headers={"Content-Type": "application/json"})
        self.assertEqual(status, 400)

    def test_dsm_blocked_ip(self):
        self.dsm.state["mode"] = "block"
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 401)
        self.assertEqual(obj["code"], "ip_blocked")

    def test_own_rate_limit_after_5_failures(self):
        for i in range(5):
            status, obj, _h, _ = self.login(password="bad%d" % i)
            self.assertIn(status, (401, 429), obj)
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 429)
        self.assertEqual(obj["code"], "rate_limited")
        # 10 分钟后解锁
        self.clock.t += 601
        self.pa._FAILS.clear()      # 8768 自己按 127.0.0.1 的锁（真实时钟）也一并清掉
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 200, obj)

    def test_8768_rate_limit_passes_through(self):
        """8768 按 client_address 限速：转发后都是 127.0.0.1；它锁了，8686 原样回 429。"""
        self.pa._FAILS["127.0.0.1"] = {"n": 0, "until": time.time() + 600, "last": time.time()}
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 429)
        self.assertEqual(obj["code"], "rate_limited")
        self.assertEqual(self.dsm.logins(), 0)

    def test_8768_slow_login_does_not_fall_back(self):
        self.photo.mode = "slow"
        old = webauth.LOGIN_READ_TIMEOUT
        webauth.LOGIN_READ_TIMEOUT = 0.5
        try:
            status, obj, _h, _ = self.login()
        finally:
            webauth.LOGIN_READ_TIMEOUT = old
        self.assertEqual(status, 504)
        self.assertEqual(obj["code"], "photo_timeout")
        self.assertEqual(self.dsm.logins(), 0)   # 没有拿同一个验证码去直连 DSM


# ================================================================ 兜底：8768 不可达
class FallbackTests(LoginTestBase):
    use_photo = False      # 8768 端口没人监听

    def test_fallback_login_issues_dl_sid(self):
        status, obj, headers, _ = self.login()
        self.assertEqual(status, 200, obj)
        self.assertEqual(obj["via"], "local")
        tok = cookie_value(headers, "dl_sid")
        self.assertTrue(tok)
        c = headers.get("Set-Cookie")
        for needle in ("HttpOnly", "SameSite=Lax", "Path=/", "Max-Age=2592000"):
            self.assertIn(needle, c)
        self.assertNotIn("Secure", c)
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="dl_sid=" + tok)
        self.assertEqual(status, 200)
        status, me, _h, _ = self.req("GET", "/api/me", cookie="dl_sid=" + tok)
        self.assertEqual(me, {"ok": True, "user": USER, "via": "local"})
        # DSM 会话登录后立刻注销
        self.assertIn(("SYNO.API.Auth", "logout"), self.dsm.calls)
        # 会话文件：只存 token 的哈希
        path = os.path.join(self.data_dir, "web_sessions.json")
        text = open(path, encoding="utf-8").read()
        self.assertNotIn(tok, text)
        if os.name == "posix":
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)

    def test_fallback_need_otp_bad_otp_not_admin(self):
        status, obj, _h, _ = self.login(otp="")
        self.assertEqual((status, obj["code"], obj["need_otp"]), (428, "need_otp", True))
        status, obj, _h, _ = self.login(otp="999999")
        self.assertEqual((status, obj["code"]), (401, "bad_otp"))
        self.dsm.state["admins"] = []
        status, obj, headers, _ = self.login()
        self.assertEqual((status, obj["code"]), (403, "not_admin"))
        self.assertIsNone(headers.get("Set-Cookie"))

    def test_fallback_group_api_error_allows_configured_user(self):
        self.dsm.state["mode"] = "group_error"
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 200, obj)

    def test_fallback_no_sid(self):
        self.dsm.state["mode"] = "no_sid"
        status, obj, _h, _ = self.login()
        self.assertEqual((status, obj["code"]), (401, "dsm_error"))

    def test_fallback_dsm_unreachable(self):
        self.auth.dsm_url = closed_port_url()
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 502)
        self.assertEqual(obj["code"], "dsm_unreachable")

    def test_fallback_rate_limit(self):
        for i in range(5):
            status, _obj, _h, _ = self.login(password="x%d" % i)
            self.assertEqual(status, 401)
        status, obj, _h, _ = self.login()
        self.assertEqual(status, 429)
        before = self.dsm.logins()
        self.login()
        self.assertEqual(self.dsm.logins(), before)   # 锁定期间不再打 DSM

    def test_need_otp_does_not_count_as_failure(self):
        for _ in range(6):
            status, _obj, _h, _ = self.login(otp="")
            self.assertEqual(status, 428)
        status, _obj, _h, _ = self.login()
        self.assertEqual(status, 200)

    def test_fm_sid_with_8768_down_is_401_and_fast(self):
        t0 = time.time()
        for _ in range(5):
            status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + "b" * 64)
            self.assertEqual(status, 401)
        self.assertLess(time.time() - t0, 5)

    def test_sessions_persist_and_expire(self):
        status, _obj, headers, _ = self.login()
        tok = cookie_value(headers, "dl_sid")
        again = self.make_auth()
        self.assertEqual(again.session_count(), 1)

        class H:
            headers = {"Cookie": "dl_sid=" + tok}

        self.assertEqual(again.current_user(H())[0], USER)
        # 剩不到 7 天：自动续期
        self.clock.t += 25 * 86400
        self.assertEqual(again.current_user(H())[0], USER)
        self.clock.t += 20 * 86400
        self.assertEqual(again.current_user(H())[0], USER)
        # 过期
        self.clock.t += 31 * 86400
        self.assertIsNone(again.current_user(H())[0])
        self.assertEqual(again.session_count(), 0)

    def test_logout_clears_dl_sid(self):
        status, _obj, headers, _ = self.login()
        tok = cookie_value(headers, "dl_sid")
        status, obj, headers, _ = self.req("POST", "/api/logout", {}, cookie="dl_sid=" + tok)
        self.assertEqual(status, 200)
        self.assertEqual(obj["photo"], "none")
        cookies = headers.get_all("Set-Cookie")
        self.assertIn("dl_sid=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0", cookies)
        self.assertIn("fm_sid=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0", cookies)
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="dl_sid=" + tok)
        self.assertEqual(status, 401)


class FallbackWhen8768BrokenTests(LoginTestBase):
    def test_8768_without_login_api_falls_back(self):
        self.photo.mode = "noauth"
        status, obj, headers, _ = self.login()
        self.assertEqual(status, 200, obj)
        self.assertEqual(obj["via"], "local")
        self.assertTrue(cookie_value(headers, "dl_sid"))

    def test_8768_500_falls_back(self):
        self.photo.mode = "error500"
        status, obj, headers, _ = self.login()
        self.assertEqual(status, 200, obj)
        self.assertEqual(obj["via"], "local")

    def test_8768_going_down_after_login(self):
        """先经 8768 登录拿到 fm_sid，8768 停掉、缓存过期后 → 401，再登录走兜底。"""
        status, _obj, headers, _ = self.login()
        tok = cookie_value(headers, "fm_sid")
        self.photo.stop()
        self.clock.t += 61
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
        self.assertEqual(status, 401)
        self.clock.t += 6
        status, obj, headers, _ = self.login()
        self.assertEqual((status, obj["via"]), (200, "local"))
        self.photo = None


# ================================================================ 退出
class LogoutTests(LoginTestBase):
    def test_logout_also_logs_out_8768(self):
        status, _obj, headers, _ = self.login()
        tok = cookie_value(headers, "fm_sid")
        status, obj, headers, _ = self.req("POST", "/api/logout", {}, cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        self.assertEqual(obj["photo"], "ok")
        self.assertIn("fm_sid=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0", headers.get_all("Set-Cookie"))
        # 8768 那边会话没了
        status, _me, _h, _ = http_req(self.photo.port, "GET", "/api/me", cookie="fm_sid=" + tok)
        self.assertEqual(status, 401)
        # 8686 的缓存也清了
        status, _obj, _h, _ = self.req("GET", "/api/status", cookie="fm_sid=" + tok)
        self.assertEqual(status, 401)

    def test_logout_without_cookie_is_ok(self):
        status, obj, _h, _ = self.req("POST", "/api/logout", {})
        self.assertEqual(status, 200)
        self.assertTrue(obj["ok"])

    def test_logout_when_8768_down(self):
        tok = self.photo_login_direct()
        self.photo.stop()
        status, obj, headers, _ = self.req("POST", "/api/logout", {}, cookie="fm_sid=" + tok)
        self.assertEqual(status, 200)
        self.assertEqual(obj["photo"], "unreachable")
        self.assertIn("fm_sid=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0", headers.get_all("Set-Cookie"))
        self.photo = None


# ================================================================ 不依赖兼容认证服务的单元测试
class CookieParsingTests(unittest.TestCase):
    def test_get_cookie(self):
        class Hd:
            def __init__(self, v):
                self.v = v

            def get(self, k, d=None):
                return self.v if k == "Cookie" else d

        self.assertEqual(webauth.get_cookie(Hd("a=1; fm_sid=abc; dl_sid=def"), "fm_sid"), "abc")
        self.assertEqual(webauth.get_cookie(Hd("dl_sid=def"), "fm_sid"), "")
        self.assertEqual(webauth.get_cookie(Hd(""), "fm_sid"), "")
        self.assertEqual(webauth.get_cookie(Hd("xfm_sid=1; fm_sid=2"), "fm_sid"), "2")

    def test_valid_token(self):
        self.assertTrue(webauth._valid_token("a" * 64))
        self.assertFalse(webauth._valid_token("short"))
        self.assertFalse(webauth._valid_token("a b" * 10))
        self.assertFalse(webauth._valid_token("a" * 300))

    def test_main_requires_auth_module(self):
        """traffic.py 不再读 WEB_PASSWORD，main() 一定挂上 WebAuth。"""
        src = (APP_DIR / "traffic.py").read_text(encoding="utf-8")
        self.assertIn("auth=auth_module.WebAuth.from_env(data_dir)", src)
        self.assertNotIn('os.environ.get("WEB_PASSWORD", "")', src)
        self.assertNotIn("WWW-Authenticate", src)


class FrontendLoginTests(unittest.TestCase):
    def test_index_handles_401_and_logout(self):
        html = (APP_DIR / "index.html").read_text(encoding="utf-8")
        self.assertIn("location.replace('/login')", html)
        self.assertRegex(html, r'id="?btn-logout"?')
        self.assertRegex(html, r'id="?me-user"?')
        self.assertIn("/api/logout", html)
        self.assertIn("/api/me", html)

    def test_login_page_single_file(self):
        html = (APP_DIR / "login.html").read_text(encoding="utf-8")
        self.assertNotRegex(html, r"https?://")
        self.assertNotRegex(html, r"<script[^>]+src=")
        self.assertIn("/api/login", html)
        self.assertIn("need_otp", html)
        self.assertIn('autocomplete="one-time-code"', html)


if __name__ == "__main__":
    unittest.main()
