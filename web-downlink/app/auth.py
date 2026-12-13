# -*- coding: utf-8 -*-
"""8686 网页登录：群晖（DSM）账号 + 两步验证，支持可选与同主机兼容认证服务共用登录。

只用 Python 标准库。思路（详见 README“网页登录”一节）：

1. 共用登录（可选，配置 PHOTO_FM_URL 时首选）
   同主机下浏览器 cookie 不分端口，兼容服务发的 ``fm_sid`` 也会带到本服务。
   本服务收到带 ``fm_sid`` 的请求时，只把这一个 cookie 转发给
   ``PHOTO_FM_URL/api/me``（超时 3 秒，结果按 token 缓存 60 秒），
   200 且返回了用户名就算已登录。
2. 登录页提交到 ``/api/login`` 时，若兼容服务可达则转发给 ``PHOTO_FM_URL/api/login``，
   把其返回的 ``Set-Cookie: fm_sid=…`` 交给浏览器，实现同主机双端互通。
3. 兜底：兼容服务未配置或连不上（连接失败、没有登录接口、回的不是登录 JSON）时，
   本服务直连本机 DSM 校验，发自己的 cookie ``dl_sid``，会话存在数据目录
   ``web_sessions.json``（0600，只存 token 的 SHA-256，不存明文 token）。
4. 退出：清 ``dl_sid``，并转发兼容服务的 ``/api/logout`` 清 ``fm_sid``。

安全约定
--------
- 不保存、不打印、不落日志任何密码、验证码、cookie、token；日志只写“谁 + 错误码”。
- 局域网 http，cookie 不带 Secure，HttpOnly + SameSite=Lax。
- 本站自己再按来源 IP 限速：连续失败 5 次锁 10 分钟（429）。
"""
from __future__ import annotations

import hashlib
import http.client
import json
import logging
import os
import re
import secrets
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Optional

log = logging.getLogger("traffic.auth")

DL_COOKIE = "dl_sid"          # 兜底登录自己的 cookie
FM_COOKIE = "fm_sid"          # 同主机兼容认证服务的 cookie
DEFAULT_ALLOWED_USER = "admin"
DEFAULT_PHOTO_URL = "http://127.0.0.1:8768"
DEFAULT_DSM_URL = "http://127.0.0.1:5000"
SESSION_DAYS = 30
LOCK_AFTER = 5                # 同一来源 IP 连续失败次数
LOCK_SECS = 600               # 锁定 10 分钟
ME_CACHE_SECS = 60            # 8768 /api/me 结果缓存（任务书要求 ≤60 秒）
UNREACHABLE_CACHE_SECS = 5    # 8768 连不上时，5 秒内不再重试，避免每个请求都等 3 秒超时
ME_TIMEOUT = 3.0              # 问 8768 /api/me 的连接+读取超时
LOGIN_READ_TIMEOUT = 30.0     # 8768 登录要等它去问 DSM（DSM 10 秒 + 组查询 + 注销），读取放宽
MAX_PHOTO_BODY = 64 * 1024
CACHE_MAX = 512

# fm_sid 是 8768 用 sha256 hexdigest 生成的 64 位十六进制；这里放宽一点，
# 但只接受安全字符，防止把奇怪的东西塞进转发请求头。
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_\-\.]{8,256}$")

# DSM SYNO.API.Auth 错误码 → (代码, 中文提示)。
DSM_ERRORS = {
    400: ("bad_password", "账号或密码不正确"),
    401: ("account_disabled", "账号已被停用"),
    402: ("no_permission", "这个账号没有使用该应用的权限"),
    403: ("need_otp", "需要两步验证码"),
    406: ("need_otp", "需要两步验证码"),
    404: ("bad_otp", "两步验证码不正确"),
    408: ("bad_otp", "两步验证码已过期，请用手机上新的验证码"),
    409: ("bad_otp", "两步验证码已经用过了，请等下一个"),
    407: ("ip_blocked", "这个 IP 被 DSM 暂时封锁了（连续输错），请过几分钟再试"),
    105: ("no_permission", "这个账号没有权限"),
    106: ("session_expired", "登录会话已过期，请重新登录"),
}


class PhotoUnreachable(Exception):
    """8768 连不上（拒绝连接、连接超时、连上后被断开等）。"""


class PhotoTimeout(Exception):
    """已经连上 8768、请求也发出去了，但等回应超时。

    登录时这种情况**不**走兜底：8768 可能已经拿验证码去 DSM 登录过，
    再用同一个验证码直连 DSM 会被判“已经用过”，徒增困惑。
    """


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def get_cookie(headers: Any, name: str) -> str:
    """从请求头取某个 cookie（同名取第一个）；没有返回空串。"""
    raw = ""
    try:
        raw = ", ".join(headers.get_all("Cookie") or []) if hasattr(headers, "get_all") else (headers.get("Cookie") or "")
    except Exception:
        raw = headers.get("Cookie") or ""
    for part in re.split(r"[;,]", raw):
        key, _, value = part.strip().partition("=")
        if key == name:
            return value.strip().strip('"')
    return ""


def _valid_token(token: str) -> bool:
    return bool(token) and bool(_TOKEN_RE.match(token))


def _cookie_header(name: str, token: str, max_age: Optional[int]) -> str:
    parts = ["%s=%s" % (name, token), "Path=/", "HttpOnly", "SameSite=Lax"]
    if max_age:
        parts.append("Max-Age=%d" % max_age)
    return "; ".join(parts)


def _clear_cookie(name: str) -> str:
    return "%s=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0" % name


def _client_ip(handler: Any) -> str:
    try:
        return str(handler.client_address[0])
    except Exception:
        return "?"


class WebAuth:
    """8686 的登录状态判断与 /api/me、/api/login、/api/logout 实现。

    traffic.py 只调用 ``current_user`` / ``me`` / ``login`` / ``logout``，
    这几个方法都返回 (HTTP 状态码, JSON 对象, Set-Cookie 列表)，由 traffic.py 发送。
    """

    def __init__(
        self,
        data_dir: str,
        allowed_user: str = DEFAULT_ALLOWED_USER,
        photo_url: str = DEFAULT_PHOTO_URL,
        dsm_url: str = DEFAULT_DSM_URL,
        session_days: int = SESSION_DAYS,
        clock: Callable[[], float] = time.time,
    ):
        self.data_dir = data_dir
        self.allowed_user = (allowed_user or "").strip()
        self.photo_url = (photo_url or "").strip().rstrip("/")
        self.dsm_url = (dsm_url or DEFAULT_DSM_URL).strip().rstrip("/")
        self.session_days = max(1, int(session_days))
        self.clock = clock
        self._lock = threading.RLock()
        self._me_lock = threading.Lock()      # 同一时刻只问 8768 一次，页面并发请求不会打爆它
        self._sessions: dict[str, dict[str, Any]] = {}
        self._fails: dict[str, dict[str, float]] = {}
        self._me_cache: dict[str, tuple[Optional[str], float]] = {}
        self._photo_down_until = 0.0
        self._group_cache: dict[str, tuple[bool, float]] = {}
        self._load()

    # ------------------------------------------------------------ 构造
    @classmethod
    def from_env(cls, data_dir: str) -> "WebAuth":
        return cls(
            data_dir,
            allowed_user=os.environ.get("WEB_ALLOWED_USER", DEFAULT_ALLOWED_USER),
            photo_url=os.environ.get("PHOTO_FM_URL", DEFAULT_PHOTO_URL),
            dsm_url=os.environ.get("DSM_URL", DEFAULT_DSM_URL),
            session_days=int(os.environ.get("WEB_SESSION_DAYS", str(SESSION_DAYS)) or SESSION_DAYS),
        )

    @property
    def session_secs(self) -> int:
        return self.session_days * 86400

    # ------------------------------------------------------------ 会话文件
    def _sess_path(self) -> str:
        return os.path.join(self.data_dir, "web_sessions.json")

    def _load(self) -> None:
        try:
            with open(self._sess_path(), encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, ValueError):
            return
        if not isinstance(data, dict):
            return
        now = self.clock()
        for key, value in data.items():
            if (
                isinstance(key, str)
                and isinstance(value, dict)
                and isinstance(value.get("user"), str)
                and isinstance(value.get("exp"), (int, float))
                and value["exp"] > now
            ):
                self._sessions[key] = {"user": value["user"], "exp": float(value["exp"])}

    def _save(self) -> None:
        """原子写会话文件，权限 0600（Windows 上 chmod 只是尽力而为）。"""
        path = self._sess_path()
        tmp = path + ".tmp"
        try:
            os.makedirs(self.data_dir, exist_ok=True)
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(self._sessions, fh)
            try:
                os.chmod(tmp, 0o600)
            except OSError:
                pass
            os.replace(tmp, path)
        except OSError as exc:
            log.warning("保存网页登录会话失败：%s", exc.__class__.__name__)

    def _create_session(self, user: str) -> str:
        token = secrets.token_hex(32)
        with self._lock:
            now = self.clock()
            self._sessions = {k: v for k, v in self._sessions.items() if v["exp"] > now}
            self._sessions[_hash(token)] = {"user": user, "exp": now + self.session_secs}
            self._save()
        return token

    def _local_user(self, token: str) -> Optional[str]:
        """dl_sid → 用户名；过期删掉；剩不到 7 天自动续期（服务端）。"""
        if not _valid_token(token):
            return None
        key = _hash(token)
        with self._lock:
            sess = self._sessions.get(key)
            if not sess:
                return None
            now = self.clock()
            if sess["exp"] <= now:
                self._sessions.pop(key, None)
                self._save()
                return None
            if sess["exp"] - now < 7 * 86400:
                sess["exp"] = now + self.session_secs
                self._save()
            return sess["user"]

    def _drop_session(self, token: str) -> None:
        if not token:
            return
        with self._lock:
            if self._sessions.pop(_hash(token), None) is not None:
                self._save()

    def session_count(self) -> int:
        with self._lock:
            return len(self._sessions)

    # ------------------------------------------------------------ 8768 转发
    def _photo_request(
        self,
        method: str,
        path: str,
        body: Optional[bytes] = None,
        fm_token: str = "",
        read_timeout: Optional[float] = None,
    ) -> tuple[int, bytes, list[str]]:
        """向 8768 发请求，返回 (状态码, 正文, Set-Cookie 列表)。

        连接阶段出错 → PhotoUnreachable；连上后等回应超时 → PhotoTimeout。
        只转发 fm_sid 这一个 cookie，不带浏览器的其他 cookie / 头。
        """
        if not self.photo_url:
            raise PhotoUnreachable("未配置照片网页地址")
        parts = urllib.parse.urlsplit(self.photo_url)
        if parts.scheme != "http" or not parts.hostname:
            raise PhotoUnreachable("照片网页地址不是 http")
        conn = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=ME_TIMEOUT)
        try:
            try:
                conn.connect()
            except (OSError, http.client.HTTPException) as exc:
                raise PhotoUnreachable(exc.__class__.__name__)
            if conn.sock is not None:
                conn.sock.settimeout(ME_TIMEOUT if read_timeout is None else read_timeout)
            headers = {"Accept": "application/json", "Connection": "close"}
            if body is not None:
                headers["Content-Type"] = "application/json"
            if fm_token:
                headers["Cookie"] = "%s=%s" % (FM_COOKIE, fm_token)
            try:
                conn.request(method, path, body=body, headers=headers)
                resp = conn.getresponse()
                data = resp.read(MAX_PHOTO_BODY + 1)
            except (socket.timeout, TimeoutError):
                raise PhotoTimeout("等待照片网页回应超时")
            except (OSError, http.client.HTTPException) as exc:
                raise PhotoUnreachable(exc.__class__.__name__)
            cookies = resp.headers.get_all("Set-Cookie") or []
            return resp.status, data[:MAX_PHOTO_BODY], cookies
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def _ask_photo_me(self, fm_token: str) -> tuple[str, Optional[str]]:
        """问 8768 这个 fm_sid 是谁。返回 ('ok', user) / ('no', None) / ('down', None)。"""
        try:
            status, data, _cookies = self._photo_request("GET", "/api/me", fm_token=fm_token)
        except (PhotoUnreachable, PhotoTimeout):
            return "down", None
        if status != 200:
            # 401 = 未登录；其他（404 = 8768 没开登录 / 500）也一律当没登录
            return ("no" if status in (401, 403) else "down"), None
        try:
            obj = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return "down", None
        user = obj.get("user") if isinstance(obj, dict) else None
        # 8768 关闭登录时 /api/me 回 200 {"user": null, "auth": false}：不能当成已登录
        if not (isinstance(obj, dict) and obj.get("ok") is True and isinstance(user, str) and user):
            return "no", None
        if self.allowed_user and user != self.allowed_user:
            log.warning("照片网页登录的账号不是本页允许的账号，按未登录处理")
            return "no", None
        return "ok", user

    def _photo_user(self, fm_token: str) -> Optional[str]:
        """fm_sid → 用户名（带 60 秒缓存；8768 连不上时 5 秒内不再问）。"""
        if not _valid_token(fm_token):
            return None
        key = _hash(fm_token)
        now = self.clock()
        with self._lock:
            hit = self._me_cache.get(key)
            if hit and hit[1] > now:
                return hit[0]
            if self._photo_down_until > now:
                return None
        with self._me_lock:
            # 拿到锁后再看一次：可能别的线程刚问过
            now = self.clock()
            with self._lock:
                hit = self._me_cache.get(key)
                if hit and hit[1] > now:
                    return hit[0]
                if self._photo_down_until > now:
                    return None
            result, user = self._ask_photo_me(fm_token)
            now = self.clock()
            with self._lock:
                if result == "down":
                    self._photo_down_until = now + UNREACHABLE_CACHE_SECS
                    return None
                self._photo_down_until = 0.0
                self._remember_me(key, user, now)
            return user

    def _remember_me(self, key: str, user: Optional[str], now: float) -> None:
        if len(self._me_cache) >= CACHE_MAX:
            self._me_cache = {k: v for k, v in self._me_cache.items() if v[1] > now}
            if len(self._me_cache) >= CACHE_MAX:
                self._me_cache.clear()
        self._me_cache[key] = (user, now + ME_CACHE_SECS)

    # ------------------------------------------------------------ 对外：判断登录
    def current_user(self, handler: Any) -> tuple[Optional[str], str]:
        """返回 (用户名, 来源)；来源 'local' = dl_sid，'photo' = 8768 的 fm_sid。"""
        user = self._local_user(get_cookie(handler.headers, DL_COOKIE))
        if user:
            return user, "local"
        user = self._photo_user(get_cookie(handler.headers, FM_COOKIE))
        if user:
            return user, "photo"
        return None, ""

    def me(self, handler: Any) -> tuple[int, dict[str, Any], list[str]]:
        user, via = self.current_user(handler)
        if not user:
            return 401, {"ok": False, "error": "未登录", "login": True}, []
        return 200, {"ok": True, "user": user, "via": via}, []

    # ------------------------------------------------------------ 限速
    def _rate_wait(self, ip: str) -> int:
        with self._lock:
            entry = self._fails.get(ip)
            now = self.clock()
            if entry and entry.get("until", 0) > now:
                return int(entry["until"] - now) or 1
            return 0

    def _rate_fail(self, ip: str) -> None:
        with self._lock:
            now = self.clock()
            entry = self._fails.setdefault(ip, {"n": 0, "until": 0.0, "last": 0.0})
            if now - entry.get("last", 0) > LOCK_SECS * 2:
                entry["n"] = 0
            entry["n"] = int(entry.get("n", 0)) + 1
            entry["last"] = now
            if entry["n"] >= LOCK_AFTER:
                entry["until"] = now + LOCK_SECS
                entry["n"] = 0
            if len(self._fails) > 4096:      # 防止被刷爆内存
                self._fails = {k: v for k, v in self._fails.items() if v.get("until", 0) > now}

    def _rate_ok(self, ip: str) -> None:
        with self._lock:
            self._fails.pop(ip, None)

    # ------------------------------------------------------------ DSM 直连（兜底）
    def _dsm_call(self, params: dict[str, Any], timeout: float = 10) -> tuple[dict[str, Any], int]:
        """调本机 DSM 接口，返回 (data, 错误码)；网络错误抛 OSError。"""
        body = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None}).encode("utf-8")
        req = urllib.request.Request(
            self.dsm_url + "/webapi/entry.cgi",
            body,
            {"Content-Type": "application/x-www-form-urlencoded"},
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # 本机接口不走代理
        try:
            with opener.open(req, timeout=timeout) as resp:
                obj = json.loads(resp.read(MAX_PHOTO_BODY).decode("utf-8") or "{}")
        except urllib.error.HTTPError as exc:
            raise OSError("DSM HTTP %d" % exc.code)
        except (ValueError, UnicodeDecodeError):
            raise OSError("DSM 返回的不是 JSON")
        if not isinstance(obj, dict):
            raise OSError("DSM 返回格式不对")
        if obj.get("success"):
            data = obj.get("data")
            return (data if isinstance(data, dict) else {}), 0
        err = obj.get("error") if isinstance(obj.get("error"), dict) else {}
        try:
            code = int(err.get("code") or -1)
        except (TypeError, ValueError):
            code = -1
        return {}, code

    def _dsm_login(self, user: str, password: str, otp: str) -> tuple[bool, Optional[str], str, str]:
        params = {
            "api": "SYNO.API.Auth", "version": "6", "method": "login",
            "account": user, "passwd": password, "session": "FileStation", "format": "sid",
        }
        if otp:
            params["otp_code"] = otp
        try:
            data, code = self._dsm_call(params)
        except (OSError, socket.timeout) as exc:
            return False, None, "dsm_unreachable", "连不上 NAS 的登录服务（%s）" % exc.__class__.__name__
        if code:
            key, msg = DSM_ERRORS.get(code, ("dsm_error", "DSM 拒绝了登录（错误码 %d）" % code))
            return False, None, key, msg
        sid = data.get("sid")
        if not sid:
            return False, None, "dsm_error", "DSM 登录返回里没有会话（可能是版本不支持）"
        return True, str(sid), "", ""

    def _dsm_logout(self, sid: str) -> None:
        try:
            self._dsm_call(
                {"api": "SYNO.API.Auth", "version": "6", "method": "logout",
                 "session": "FileStation", "_sid": sid},
                timeout=6,
            )
        except Exception:
            pass

    def _in_admins(self, sid: str, user: str) -> Optional[bool]:
        """在不在 administrators 组：True/False；None = 查不了。参数名是 group（真机验证过）。"""
        try:
            data, code = self._dsm_call({
                "api": "SYNO.Core.Group.Member", "version": 1, "method": "list",
                "group": "administrators", "type": "all", "_sid": sid,
            })
        except Exception:
            return None
        if code:
            return None
        names = set()
        for item in data.get("users") or []:
            name = (item.get("name") or item.get("username")) if isinstance(item, dict) else item
            if name:
                names.add(str(name))
        return user in names

    def _login_direct(self, user: str, password: str, otp: str, remember: bool, ip: str
                      ) -> tuple[int, dict[str, Any], list[str]]:
        """兜底：8686 自己直连 DSM 登录，成功发 dl_sid。"""
        ok, sid, key, msg = self._dsm_login(user, password, otp)
        if not ok:
            if key != "need_otp":
                self._rate_fail(ip)
            log.info("网页登录失败（直连 DSM）：%s %s", user, key)
            status = 428 if key == "need_otp" else (502 if key == "dsm_unreachable" else 401)
            return status, {"ok": False, "error": msg, "code": key, "need_otp": key == "need_otp"}, []
        assert sid is not None
        try:
            cached = self._group_cache.get(user)
            if cached and self.clock() - cached[1] < 600:
                is_admin: Optional[bool] = cached[0]
            else:
                is_admin = self._in_admins(sid, user)
            if is_admin is None:
                # 与照片网页一致：查不了组成员时，账号已限定为 allowed_user 且 DSM 已验过密码+验证码，放行并记日志
                log.warning("查不了 administrators 组成员，按配置账号 %s 放行", user)
                is_admin = True
            self._group_cache[user] = (bool(is_admin), self.clock())
        finally:
            self._dsm_logout(sid)
        if not is_admin:
            self._rate_fail(ip)
            log.info("网页登录失败（直连 DSM）：%s not_admin", user)
            return 403, {"ok": False, "error": "这个账号不在 administrators 组，不能使用页面",
                         "code": "not_admin"}, []
        token = self._create_session(user)
        self._rate_ok(ip)
        log.info("网页登录成功（直连 DSM，照片网页不可用）：%s", user)
        return 200, {"ok": True, "user": user, "via": "local"}, [
            _cookie_header(DL_COOKIE, token, self.session_secs if remember else None)
        ]

    # ------------------------------------------------------------ 对外：登录 / 退出
    def login(self, handler: Any, body: Any) -> tuple[int, dict[str, Any], list[str]]:
        ip = _client_ip(handler)
        wait = self._rate_wait(ip)
        if wait:
            return 429, {"ok": False, "error": "试错次数太多，请 %d 分钟后再试" % ((wait + 59) // 60),
                         "code": "rate_limited"}, []
        if not isinstance(body, dict):
            return 400, {"ok": False, "error": "请求格式不对", "code": "bad_request"}, []
        user = body.get("user")
        password = body.get("pass")
        otp = body.get("otp")
        user = user.strip() if isinstance(user, str) else ""
        password = password if isinstance(password, str) else ""
        otp = otp.strip() if isinstance(otp, str) else ""
        remember = body.get("remember", True) is not False
        if not user or not password:
            return 400, {"ok": False, "error": "请输入账号和密码", "code": "empty"}, []
        if len(user) > 128 or len(password) > 512 or len(otp) > 16:
            return 400, {"ok": False, "error": "输入太长", "code": "bad_request"}, []
        if self.allowed_user and user != self.allowed_user:
            # 先在本站挡掉，免得错账号去消耗 8768 的（按 127.0.0.1 统计的）失败次数
            self._rate_fail(ip)
            return 403, {"ok": False, "error": "这个页面只允许 %s 登录" % self.allowed_user,
                         "code": "not_allowed"}, []

        payload = json.dumps({"user": user, "pass": password, "otp": otp, "remember": remember},
                             ensure_ascii=False).encode("utf-8")
        try:
            status, data, cookies = self._photo_request(
                "POST", "/api/login", body=payload, read_timeout=LOGIN_READ_TIMEOUT
            )
        except PhotoTimeout:
            log.warning("转发登录到照片网页超时")
            return 504, {"ok": False, "error": "照片网页的登录服务没有及时回应，请稍后再试（验证码可能已被用掉，请等下一个）",
                         "code": "photo_timeout"}, []
        except PhotoUnreachable:
            log.info("照片网页连不上，改为直连 DSM 登录")
            return self._login_direct(user, password, otp, remember, ip)

        try:
            obj = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            obj = None
        if not isinstance(obj, dict) or not isinstance(obj.get("ok"), bool):
            # 8768 活着但没有登录接口（关了登录 → 404）或出错（5xx 非 JSON）：兜底
            log.info("照片网页登录接口不可用（HTTP %s），改为直连 DSM 登录", status)
            return self._login_direct(user, password, otp, remember, ip)

        if obj.get("ok") is True and status == 200:
            fm_cookies = [c for c in cookies
                          if c.split("=", 1)[0].strip() == FM_COOKIE and "\r" not in c and "\n" not in c]
            token = fm_cookies[0].split("=", 1)[1].split(";", 1)[0].strip() if fm_cookies else ""
            if not _valid_token(token):
                log.warning("照片网页登录成功但没有发 fm_sid，改为直连 DSM 登录")
                return self._login_direct(user, password, otp, remember, ip)
            got_user = obj.get("user") if isinstance(obj.get("user"), str) else user
            with self._lock:
                self._remember_me(_hash(token), got_user, self.clock())
                self._photo_down_until = 0.0
            self._rate_ok(ip)
            log.info("网页登录成功（经照片网页）：%s", got_user)
            return 200, {"ok": True, "user": got_user, "via": "photo"}, fm_cookies[:1]

        # 8768 明确拒绝：原样转给浏览器（状态码 + 错误信息 + 是否要验证码）
        code = obj.get("code") if isinstance(obj.get("code"), str) else "login_failed"
        err = obj.get("err") or obj.get("error") or "登录失败"
        out = {"ok": False, "error": str(err)[:300], "code": code, "need_otp": bool(obj.get("need_otp"))}
        if status in (401, 403) and code != "need_otp":
            self._rate_fail(ip)
        if status < 400:
            status = 401
        log.info("网页登录失败（经照片网页）：%s %s", user, code)
        return status, out, []

    def logout(self, handler: Any) -> tuple[int, dict[str, Any], list[str]]:
        dl_token = get_cookie(handler.headers, DL_COOKIE)
        if _valid_token(dl_token):
            self._drop_session(dl_token)
        fm_token = get_cookie(handler.headers, FM_COOKIE)
        photo = "none"
        if _valid_token(fm_token):
            with self._lock:
                self._me_cache.pop(_hash(fm_token), None)
            try:
                self._photo_request("POST", "/api/logout", body=b"{}", fm_token=fm_token)
                photo = "ok"
            except (PhotoUnreachable, PhotoTimeout):
                photo = "unreachable"
        # 两个 cookie 都在浏览器里清掉（8768 连不上时它的服务端会话留着，30 天后自然过期）
        return 200, {"ok": True, "photo": photo}, [_clear_cookie(DL_COOKIE), _clear_cookie(FM_COOKIE)]
