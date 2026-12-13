import re
import sys
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]


class StaticDeliveryTests(unittest.TestCase):
    def test_dockerfile_is_stdlib_only(self):
        text = (PROJECT_DIR / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn(
            "ARG BASE=docker.m.daocloud.io/library/python:3.12-alpine", text
        )
        self.assertIn("FROM ${BASE}", text)
        self.assertNotIn("pip install", text.lower())
        self.assertIn("COPY app/traffic.py", text)
        self.assertIn("COPY app/index.html", text)
        self.assertIn("COPY app/auth.py", text)
        self.assertIn("COPY app/login.html", text)
        self.assertIn("PYTHONDONTWRITEBYTECODE=1", text)

    def test_compose_hardening(self):
        text = (PROJECT_DIR / "compose.yaml").read_text(encoding="utf-8")
        for needle in (
            "network_mode: host",
            "read_only: true",
            "mem_limit: 256m",
            "restart: unless-stopped",
            "TZ: Asia/Shanghai",
            "./data:/data",
            'max-size: "1m"',
            'max-file: "2"',
            "WEB_PORT:",
            "WEB_ALLOWED_USER:",
            "PHOTO_FM_URL:",
        ):
            self.assertIn(needle, text)
        # 网页改为群晖账号登录后不再用 Basic 密码
        self.assertNotIn("WEB_PASSWORD:", text)

    def test_readme_has_move_and_local_test(self):
        text = (PROJECT_DIR / "README.md").read_text(encoding="utf-8")
        self.assertIn("RFC1918", text)
        self.assertIn("DSM 防火墙", text)
        self.assertIn("python -m unittest discover -s tests", text)


def _quoted(html):
    """生成物里单值属性不带引号；只对 HTML 部分补回引号（脚本里 var x=y 不能动）。"""
    i = html.find('<script>')
    head, tail = (html, '') if i < 0 else (html[:i], html[i:])
    head = re.sub(r'(\s)([a-zA-Z_:][\w:-]*)=([\w-]+)(?=[\s>])',
                  lambda m: m.group(1) + m.group(2) + '="' + m.group(3) + '"', head)
    return head + tail


class PageStructureTests(unittest.TestCase):
    """v1.3 改版后的页面结构：顶部状态条、页签、折叠分组、单文件无外链。

    只读 app/index.html 的文本，不启动服务；具体渲染和交互由
    _frontend_mock/check_v13.html（Chrome headless）验收。
    """

    @classmethod
    def setUpClass(cls):
        cls.html = _quoted((PROJECT_DIR / "app" / "index.html").read_text(encoding="utf-8"))

    def test_single_file_without_external_resources(self):
        html = self.html
        cleaned = html.replace("http://www.w3.org/2000/svg", "")
        self.assertNotRegex(html, r"<script[^>]+src=")
        self.assertNotRegex(html, r"<link\b")
        self.assertNotIn("@import", html)
        self.assertNotRegex(cleaned, r"https?://")
        self.assertEqual(html.count("<script"), 1)
        self.assertEqual(html.count("</script>"), 1)

    def test_pages_and_nav(self):
        """v2.0 改版：8 个页面（备份 5 + 下行 3），旧的顶层页签机制不再使用。"""
        html = self.html
        for name in ("home", "progress", "plan", "rules", "records",
                     "traffic", "sources", "settings"):
            self.assertRegex(html, r'class="page[^"]*" id="pg-%s" data-page="%s"' % (name, name))
            self.assertIn('data-page="%s"' % name, html)
        # 首页默认显示
        self.assertIn('class="page on" id="pg-home" data-page="home"', html)
        # 原卡片都在新页面里
        for card_id in (
            "chart-card",
            "history-card",
            "settings-card",
            "bili-card",
            "live-card",
            "sources-card",
        ):
            self.assertIn('id="%s"' % card_id, html)
        # 旧的 data-tab 页签机制退役
        self.assertNotRegex(html, r'data-tab="(overview|bili|live|settings|sources|backup)"')
        self.assertNotIn('class="card tab-on"', html)
        # 路由写进 location.hash 并支持左右方向键；手机底部导航与「更多」面板
        self.assertIn("location.hash", html)
        self.assertIn("replaceState", html)
        self.assertIn("ArrowRight", html)
        self.assertIn("ArrowLeft", html)
        self.assertIn('id="tabbar"', html)
        self.assertIn('id="more-sheet"', html)
        for name in ("home", "progress", "plan", "traffic", "more"):
            self.assertRegex(html, r'id="tabbar"[\s\S]*?data-page="%s"' % name)

    def test_compact_status_bar_keeps_ids(self):
        html = self.html
        for needle in (
            'id="status-card"',
            'id="state-dot"',
            'id="state-text"',
            'id="state-reason"',
            'id="btn-toggle"',
            'id="stat-rate"',
            'id="stat-rx"',
            'id="stat-tx"',
            'id="stat-ratio"',
            'id="stat-remain"',
            'id="stat-prog"',
            'id="stat-live"',
            'id="version"',
            'id="btn-save-bar"',
            'id="dl-pill"',
            'id="pill-rate"',
            'id="pill-ratio"',
            'id="acct-menu"',
            'id="theme-seg"',
        ):
            self.assertIn(needle, html)
        # 顶栏要固定，手机底部导航也是固定元素
        self.assertIn("position:sticky", html)

    def test_collapsible_groups(self):
        html = self.html
        # 设置按主题分成 4 组；限速与配额默认展开（所以至少 1 个）
        self.assertGreaterEqual(html.count('<details class="group" open>'), 1)
        self.assertGreaterEqual(html.count('<details class="group"'), 10)
        self.assertRegex(html, r'<details class="group" open>\s*<summary>限速与配额')
        for title in ("限速与配额", "比例模式", "运行时段", "循环运行"):
            self.assertIn("<summary>%s" % title, html)
        for title in ("添加视频", "搜索并加入", "添加房间", "拉流参数", "自动补位", "候选直播间"):
            self.assertIn("<summary>%s" % title, html)
        # B 站账号改成来源页顶部的通栏（状态、大会员、扫码登录、退出），不再是折叠按钮
        self.assertIn('id="bili-acct-strip"', html)
        self.assertIn('class="bili-login" id="bili-login-card"', html)
        self.assertNotIn('<summary>账号登录', html)

    def test_dom_ids_used_by_js_still_exist(self):
        html = self.html
        ids = [
            "cfg-max-rate", "cfg-connections", "cfg-daily-cap", "cfg-reset-time",
            "cfg-ratio-enabled", "cfg-target-ratio", "cfg-floor", "cfg-iface",
            "cfg-plan-enabled", "cfg-plan-start", "cfg-plan-end", "cfg-plan-mb-s",
            "cfg-plan-lead", "plan-summary",
            "windows-list", "btn-add-window", "cfg-cycle-enabled", "cfg-run-hours",
            "cfg-pause-hours", "btn-save", "save-msg", "settings-form",
            "bili-list", "bili-add-input", "btn-bili-add", "bili-add-msg",
            "bili-search-keyword", "btn-bili-search", "bili-results", "bili-pager",
            "btn-bili-login", "btn-bili-logout", "bili-qr", "bili-qr-box",
            "cfg-bili-enabled", "cfg-bili-heartbeat", "bili-count", "bili-badge",
            "live-rooms", "live-add-input", "btn-live-add", "live-add-msg",
            "live-active-body", "live-active-table", "live-rate-total",
            "live-areas", "live-exclude-list", "live-exclude-input",
            "cfg-live-enabled", "cfg-live-max-rooms", "cfg-live-codec", "cfg-live-min-qn",
            "cfg-live-autofill", "cfg-live-ignore-ratio", "live-cand-list",
            "sources-list", "btn-add-source", "src-warning",
            "chart", "chart-box", "history-chart", "history-chart-box",
            "history-modes", "history-month", "history-msg", "conn-error",
        ]
        missing = [i for i in ids if ('id="%s"' % i) not in html]
        self.assertEqual(missing, [], "缺少 JS 依赖的元素 id：%s" % missing)

    def test_planned_upload_controls(self):
        """比例模式里的「预估上行」子分组与概览「距目标」的预估提示。"""
        html = self.html
        self.assertIn('id="plan-group"', html)
        for needle in (
            "预估上行（提前下载）",
            'id="cfg-plan-enabled"',
            'id="cfg-plan-start"',
            'id="cfg-plan-end"',
            'id="cfg-plan-mb-s"',
            'id="cfg-plan-lead"',
        ):
            self.assertIn(needle, html)
        # 概览仍用原来的 #stat-remain，说明里读 status.today 的预估字段
        self.assertIn('id="stat-remain"', html)
        self.assertIn("planned_active", html)
        self.assertIn("含预估 +", html)

    def test_bili_row_is_one_line_per_video(self):
        html = self.html
        # 视频行改成紧凑网格：启用框 + 标题/备注 + 码率/速率/累计 + 按钮
        for cls in (
            "b-title-cell", "b-metrics", "b-bitrate", "b-rate", "b-total",
            "b-btns", "b-note", "b-enabled",
        ):
            self.assertIn(cls, html)
        # 旧的纵向大块 .bili-meta 不再出现
        self.assertNotIn("bili-meta", html)


if __name__ == "__main__":
    unittest.main()
