"""「网盘备份」页签的静态检查 + 假数据/假后端契约检查。

只读 app/index.html 的文本，不启动真实服务；假后端那组测试在本机
127.0.0.1 随机端口起 _frontend_mock/backup/mock_backup_server.py，
验证它按接口约定返回数据（也防止“tree.json 里的 missing 数组被误判成文件缺失”这类回归）。
"""
import json
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from pathlib import Path

sys.dont_write_bytecode = True
PROJECT_DIR = Path(__file__).resolve().parents[1]
MOCK_DIR = PROJECT_DIR / "_frontend_mock" / "backup"


def _quoted(html):
    """生成物里单值属性不带引号；只对 HTML 部分补回引号（脚本里 var x=y 不能动）。"""
    i = html.find('<script>')
    head, tail = (html, '') if i < 0 else (html[:i], html[i:])
    head = re.sub(r'(\s)([a-zA-Z_:][\w:-]*)=([\w-]+)(?=[\s>])',
                  lambda m: m.group(1) + m.group(2) + '="' + m.group(3) + '"', head)
    return head + tail


class BackupPageStructureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.html = _quoted((PROJECT_DIR / "app" / "index.html").read_text(encoding="utf-8"))
        start = cls.html.index('<section class="page on" id="pg-home"')
        cls.section = cls.html[start: cls.html.index("<footer>", start)]

    def test_backup_pages_and_nav(self):
        """v2.0：原来一个「网盘备份」页签 + 5 个子页签，拆成 5 个顶层页面。"""
        html = self.html
        for name in ("home", "progress", "plan", "rules", "records"):
            self.assertIn('id="pg-%s"' % name, html)
        # 旧的顶层页签和子页签标记都退役
        self.assertNotIn('data-tab="backup"', html)
        self.assertNotIn('id="backup-card"', html)
        self.assertNotIn("data-bktab=", html)
        self.assertNotIn('id="bk-subtabs"', html)
        # 路由联动：切到备份页面才取数
        self.assertIn("bkOnTopTab(name)", html)
        self.assertIn("['home', 'progress', 'plan', 'rules', 'records']", html)
        # 导航顺序：备份 5 项在左、下行在竖线右侧
        self.assertRegex(html, r'id="nav"[\s\S]*?data-page="home"[\s\S]*?data-page="progress"'
                               r'[\s\S]*?data-page="plan"[\s\S]*?data-page="rules"'
                               r'[\s\S]*?data-page="records"[\s\S]*?class="sep"[\s\S]*?data-page="traffic"')

    def test_health_light_in_topbar(self):
        html = self.html
        # 独立的健康灯按钮不再显示（元素保留给 JS 写，隐藏），改由导航徽标 + 首页承载
        self.assertIn('id="bk-health"', html)
        self.assertIn('id="bk-health-dot"', html)
        self.assertIn('id="bk-health-text"', html)
        self.assertIn('id="nav-rules-badge"', html)
        self.assertIn('id="tabbar-more-badge"', html)
        # 健康灯只依赖 overview 的 health.overall 和告警数
        self.assertIn("/api/backup/overview", html)
        self.assertIn("bkScheduleHealth", html)
        self.assertIn("30000", html)

    def test_backup_dom_ids(self):
        ids = [
            "bk-gen", "bk-agent-state", "bk-refresh", "bk-global-msg",
            "bk-ratio", "bk-ratio-today", "bk-ratio-month", "bk-ratio-target",
            "bk-health-items", "bk-overall-text", "bk-health-ts",
            "bk-alerts", "bk-alert-count", "bk-tonight-pack", "bk-tonight-upload",
            "bk-running", "bk-running-kind", "bk-totals", "bk-totals-text",
            "bk-pkg-table", "bk-pkg-body", "bk-pkg-count",
            "bk-plan-source", "bk-plan-form", "bk-plan-extra", "bk-plan-msg",
            "bk-plan-window",
            "bk-batches-ver", "bk-tree", "bk-tree-ts", "bk-uncovered", "bk-missing",
            "bk-batch-pkgs", "bk-pkglist-count",
            "bk-storage-path", "bk-volume-kv", "bk-volume-bar",
            "bk-staging-kv", "bk-outbox-table", "bk-outbox-body",
            "bk-nextpack-kv", "bk-remote-kv", "bk-remote-body", "bk-compare-note",
            "bk-runs-table", "bk-runs-body", "bk-speed-date", "bk-speed-chart",
            "bk-speed-tip", "bk-log-tabs", "bk-log",
        ]
        missing = [i for i in ids if ('id="%s"' % i) not in self.html]
        self.assertEqual(missing, [], "缺少元素 id：%s" % missing)
        # v2.0 首页/进度页新增的容器
        for i in ("bk-hero", "bk-now-card", "bk-now-pct", "bk-now-stop",
                  "bk-tl", "bk-tl-notes", "bk-tape", "bk-tape-names",
                  "checks-sum", "bk-ratio-ok", "bk-ratio-fill", "bk-ratio-ax",
                  "bk-panel-overview", "bk-panel-storage", "bk-panel-log",
                  "nav-rules-badge", "tabbar-more-badge", "more-rules-badge",
                  "bk-draftbar", "bk-versions", "bk-audit-body"):
            self.assertIn('id="%s"' % i, self.html)
        # 每个 id 在文件里只能出现一次（结构检查）
        for i in ("bk-hero", "bk-tape", "bk-pkg-body", "bk-alerts", "bk-health-items"):
            self.assertEqual(self.html.count('id="%s"' % i), 1, i)

    def test_backup_section_has_no_external_resources(self):
        section = self.section
        self.assertNotRegex(section, r"https?://")
        self.assertNotRegex(section, r"<script[^>]+src=")
        self.assertNotIn("@import", section)
        self.assertNotIn("cdn.", section.lower())

    def test_only_contract_api_paths(self):
        """前端只允许调用接口约定 §4 的 /api/backup/* 路径。"""
        allowed = {
            "/api/backup/overview", "/api/backup/packages", "/api/backup/runs",
            "/api/backup/speed", "/api/backup/speed/dates", "/api/backup/tree",
            "/api/backup/storage", "/api/backup/health", "/api/backup/schedule",
            "/api/backup/batches", "/api/backup/log", "/api/backup/request",
        }
        found = set(p.rstrip("/") for p in re.findall(r"['\"](/api/backup/[a-z/]+)", self.html))
        unknown = sorted(p for p in found if p not in allowed)
        self.assertEqual(unknown, [], "出现了契约外的接口：%s" % unknown)
        # 回执轮询路径
        self.assertIn("/api/backup/request/", self.html)
        # 绝不能出现直接读状态文件的路径或 NAS 命令
        for bad in ("/backupctl/", "ssh ", "child_process", "execSync"):
            self.assertNotIn(bad, self.html)

    def test_missing_and_error_states_are_graceful(self):
        html = self.html
        self.assertIn("d.missing === true", html)      # 只认布尔标记
        self.assertIn("调度器还没生成数据", html)
        self.assertIn("bk-page-empty", html)
        # 所有字段空值统一显示 “—”
        self.assertIn("return '—';", html)

    def test_lazy_polling_and_visibility(self):
        html = self.html
        self.assertIn("visibilitychange", html)
        self.assertIn("5000", html)
        self.assertIn("document.hidden", html)
        self.assertIn("bkSchedulePoll", html)

    def test_request_receipt_polling(self):
        html = self.html
        self.assertIn("bkPostRequest", html)
        self.assertIn("pending", html)
        self.assertIn("accepted", html)
        self.assertIn("rejected", html)
        # 每 2 秒一次、最多 2 分钟
        self.assertIn("}, 2000);", html)
        self.assertIn("tries >= 60", html)

    def test_batches_editing_ui(self):
        section = self.section
        for needle in (
            'id="bk-draftbar"', 'id="bk-draft-text"', 'id="bk-draft-validate"',
            'id="bk-draft-apply"', 'id="bk-draft-discard"', 'id="bk-draft-issues"',
            'id="bk-draft-newpkg"', 'id="bk-versions"',
        ):
            self.assertIn(needle, section)
        # 编辑动作都走契约里的 action 名
        html = self.html
        for action in ("validate_batches", "apply_batches", "rollback_batches",
                       "set_share_mounted", "set_excluded", "skip_package"):
            self.assertIn("'" + action + "'", html)
        # 草稿里本地校验：包名规则、已上传不可改、条目重叠
        self.assertIn("^(full|inc)-[a-z0-9][a-z0-9-]*$", html)
        self.assertIn("已上传", html)
        self.assertIn("条目重叠", html)
        # 拖动排序 + 上移/下移都要有
        self.assertIn("draggable", html)
        self.assertIn("bkDropPackage", html)
        self.assertIn("bkMovePackage", html)

    def test_optional_fields_from_contract_v11(self):
        """§9：ended_at_estimated 加“约”；可选附加字段有就显示。"""
        html = self.html
        self.assertIn("ended_at_estimated", html)
        self.assertIn("kind_of_pack", html)
        self.assertIn('id="bk-smart-error"', html)
        self.assertIn("smart_error", html)
        self.assertIn("up.reason", html)
        # 估算结束时间：结束时间和时长前面都加“约”
        self.assertRegex(html, r"var estMark\s*=\s*r\.ended_at_estimated")
        self.assertIn("estMark + dur", html)
        self.assertIn("estMark + bkClock(r.ended_at)", html)
        # 运行记录多了“文件 · 分卷”一列
        self.assertIn("文件 · 分卷", self.section)
        self.assertIn("filesVols", html)

    def test_audit_table_in_log_page(self):
        section = self.section
        self.assertIn('id="bk-audit-body"', section)
        self.assertIn("bkRenderAudit", self.html)
        self.assertIn("audit", self.html)
        # 审计字段按契约 v1.1：at / action / from_ip / status / message
        for field in ("a.at", "a.action", "a.from_ip", "a.status", "a.message"):
            self.assertIn(field, self.html)

    def test_plan_editing_ui(self):
        """M3：上传计划可编辑 + 一次性操作，DSM 任务计划时只读。"""
        section = self.section
        for needle in (
            'id="bk-plan-form"', 'id="bk-plan-up-enabled"', 'id="bk-plan-up-start"',
            'id="bk-plan-up-hours"', 'id="bk-plan-bw-mode"', 'id="bk-plan-bw-num"',
            'id="bk-plan-bw-adv"', 'id="bk-plan-up-days"', 'id="bk-plan-up-maxpkgs"',
            'id="bk-plan-pk-enabled"', 'id="bk-plan-pk-start"', 'id="bk-plan-pk-days"',
            'id="bk-plan-pk-pending"', 'id="bk-plan-save"', 'id="bk-plan-msg"',
            'id="bk-plan-window"', 'id="bk-act-pause"', 'id="bk-act-resume"',
            'id="bk-act-upload"', 'id="bk-act-stop"', 'id="bk-act-pack"',
        ):
            self.assertIn(needle, section)
        html = self.html
        self.assertIn("当前由 DSM 任务计划执行，切换后可在这里修改。", html)
        self.assertIn("set_schedule", html)
        for action in ("pause", "resume", "run_upload_now", "stop_upload", "run_pack_now"):
            self.assertIn("'" + action + "'", html)
        # 本地校验：时长 0.5–12、包数、限速语法、窗口不重叠
        self.assertIn("0.5 到 12 小时", html)
        self.assertIn("每晚最多包数要在 0 到 10 之间", html)
        self.assertIn("限速写法不对", html)
        self.assertIn("和打包开始时间重叠", html)

    def test_draft_issues_recomputed_on_every_change(self):
        """草稿每次变化都要重算本地校验（空包加了条目后“发现问题”要消失）。"""
        html = self.html
        idx = html.index("function bkDraftTouch()")
        block = html[idx: idx + 600]
        self.assertIn("bkShowIssues", block)
        self.assertIn("bkDraftProblems()", block)

    def test_zero_size_shows_empty(self):
        html = self.html
        self.assertIn("'空'", html)

    def test_inline_script_parses_with_node(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("本机没有 node，跳过内联脚本语法检查")
        m = re.search(r"<script>(.*)</script>", self.html, re.S)
        self.assertIsNotNone(m)
        with tempfile.TemporaryDirectory() as tmp:
            js = Path(tmp) / "inline.js"
            js.write_text(m.group(1), encoding="utf-8")
            proc = subprocess.run([node, "--check", str(js)],
                                  capture_output=True, text=True, timeout=60)
            self.assertEqual(proc.returncode, 0, proc.stderr)


@unittest.skipUnless(MOCK_DIR.is_dir(), "可选的本地 _frontend_mock 目录不存在")
class BackupMockDataTests(unittest.TestCase):
    """假数据要覆盖任务书要求的 6 种状态。"""

    def load(self, scen, name):
        return json.loads((MOCK_DIR / "scenarios" / scen / name).read_text(encoding="utf-8"))

    def test_scenarios_cover_required_states(self):
        for scen in ("uploading", "stuck", "path_missing", "agent_offline",
                     "missing", "all_green"):
            self.assertTrue((MOCK_DIR / "scenarios" / scen).is_dir(), scen)

    def test_uploading_and_stuck(self):
        up = self.load("uploading", "overview.json")
        self.assertEqual(up["running"]["kind"], "upload")
        self.assertFalse(up["running"]["stuck"])
        stuck = self.load("stuck", "overview.json")
        self.assertTrue(stuck["running"]["stuck"])
        self.assertEqual(stuck["health"]["overall"], "red")
        self.assertTrue(any(a["code"] == "upload_stuck" for a in stuck["alerts"]))

    def test_path_missing(self):
        tree = self.load("path_missing", "tree.json")
        self.assertEqual(len(tree["missing_entries"]), 4)
        self.assertTrue(all(m["package"] == "full-photo-04" for m in tree["missing_entries"]))
        pk = self.load("path_missing", "packages.json")
        p4 = [p for p in pk["packages"] if p["name"] == "full-photo-04"][0]
        self.assertEqual(p4["state"], "path_missing")
        self.assertEqual(len(p4["missing_entries"]), 4)

    def test_agent_offline_and_all_green(self):
        off = self.load("agent_offline", "overview.json")
        self.assertEqual(off["health"]["overall"], "red")
        agent = [i for i in off["health"]["items"] if i["key"] == "agent"][0]
        self.assertEqual(agent["level"], "red")
        green = self.load("all_green", "overview.json")
        self.assertEqual(green["health"]["overall"], "green")
        self.assertEqual(green["alerts"], [])
        self.assertIsNone(green["running"])

    def test_optional_fields_in_fixtures(self):
        runs = self.load("uploading", "runs.json")["runs"]
        est = [r for r in runs if r.get("ended_at_estimated")]
        self.assertEqual(len(est), 1)
        self.assertEqual(est[0]["result"], "interrupted")
        self.assertTrue(any(r.get("files") and r.get("volumes") for r in runs))
        self.assertTrue(any(r.get("kind_of_pack") for r in runs))
        off = self.load("agent_offline", "overview.json")
        self.assertTrue(off["health"].get("smart_error"))
        green = self.load("all_green", "overview.json")
        self.assertTrue(green["tonight"]["upload"].get("reason"))

    def test_editable_schedule_scenario(self):
        sch = self.load("editable", "schedule.json")
        self.assertNotEqual(sch.get("source"), "dsm_task")
        ov = self.load("editable", "overview.json")
        self.assertGreaterEqual(ov["agent"]["phase"], 3)

    def test_unmounted_shares_capacity(self):
        """未挂进打包的共享要能放 10 个，清空的显示 0 字节。"""
        tree = self.load("uploading", "tree.json")
        unmounted = [s for s in tree["shares"] if s.get("mounted_in_packer") is False]
        self.assertEqual(len(unmounted), 10)
        zeros = [s for s in unmounted if s.get("bytes") == 0]
        self.assertGreaterEqual(len(zeros), 4)
        names = [s["name"] for s in unmounted]
        for n in ("高中", "courses", "video", "无密钥恢复", "syslog"):
            self.assertIn(n, names)

    def test_missing_scenario_has_no_data_files(self):
        d = MOCK_DIR / "scenarios" / "missing"
        self.assertTrue((d / "MISSING").exists())
        self.assertFalse((d / "overview.json").exists())


@unittest.skipUnless(MOCK_DIR.is_dir(), "可选的本地 _frontend_mock 目录不存在")
class BackupMockServerTests(unittest.TestCase):
    """起一个假后端，按接口约定核对返回。"""

    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, str(MOCK_DIR))
        import mock_backup_server as M
        cls.M = M
        cls.srv = M.make_server(0, "uploading")
        cls.port = cls.srv.server_address[1]
        cls.thread = threading.Thread(target=cls.srv.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        cls.thread.join(timeout=3)

    def get(self, path, scenario=None):
        req = urllib.request.Request("http://127.0.0.1:%d%s" % (self.port, path))
        if scenario:
            req.add_header("Cookie", "bk_scenario=" + scenario)
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read().decode("utf-8"))

    def post(self, path, body, headers=None, scenario=None):
        data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request("http://127.0.0.1:%d%s" % (self.port, path), data=data)
        req.add_header("Content-Type", "application/json")
        if scenario:
            req.add_header("Cookie", "bk_scenario=" + scenario)
        for k, v in (headers or {}).items():
            req.add_header(k, v)
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    def test_state_endpoints(self):
        for path, key in (
            ("/api/backup/overview", "health"),
            ("/api/backup/packages", "packages"),
            ("/api/backup/tree", "shares"),
            ("/api/backup/storage", "volume"),
            ("/api/backup/schedule", "upload"),
            ("/api/backup/log", "upload"),
            ("/api/backup/batches", "batches"),
            ("/api/backup/runs", "runs"),
            ("/api/backup/speed/dates", "dates"),
        ):
            status, data = self.get(path)
            self.assertEqual(status, 200, path)
            self.assertIn(key, data, path)

    def test_tree_missing_entries_is_not_file_missing(self):
        """tree.json 的失效条目在 v1.1 叫 missing_entries，不能被当成 missing:true。"""
        status, data = self.get("/api/backup/tree")
        self.assertEqual(status, 200)
        self.assertIsInstance(data.get("missing_entries"), list)
        self.assertNotIn("missing", [k for k, v in data.items() if v is True])

    def test_missing_scenario(self):
        status, data = self.get("/api/backup/overview", "missing")
        self.assertEqual(status, 200)
        self.assertIs(data.get("missing"), True)

    def test_speed_404_for_unknown_date(self):
        req = urllib.request.Request(
            "http://127.0.0.1:%d/api/backup/speed?date=1999-01-01" % self.port)
        try:
            urllib.request.urlopen(req, timeout=10)
            self.fail("应该 404")
        except urllib.error.HTTPError as e:
            self.assertEqual(e.code, 404)

    def test_request_flow(self):
        status, data = self.post("/api/backup/request",
                                 {"action": "ack_alert",
                                  "params": {"alert_id": "batch_path_missing:full-photo-04",
                                             "hours": 24}})
        self.assertEqual(status, 202)
        self.assertEqual(data["status"], "pending")
        rid = data["id"]
        status, rec = self.get("/api/backup/request/" + rid)
        self.assertEqual(status, 200)
        self.assertIn(rec["status"], ("pending", "accepted", "done"))

    def test_post_rejects_cross_site(self):
        status, data = self.post("/api/backup/request", {"action": "ack_alert"},
                                 headers={"Origin": "http://evil.example"})
        self.assertEqual(status, 403)

    def test_post_rejects_unknown_action(self):
        status, data = self.post("/api/backup/request", {"action": "rm_rf"})
        self.assertEqual(status, 400)

    # ---------- M2：编辑器写操作 ----------
    def wait_final(self, rid, timeout=12):
        end = time.time() + timeout
        while time.time() < end:
            status, rec = self.get("/api/backup/request/" + rid)
            if rec.get("status") in ("done", "rejected", "failed"):
                return rec
            time.sleep(0.3)
        self.fail("回执超时：%s" % rid)

    def test_apply_and_rollback(self):
        scen = "all_green"
        status, bd = self.get("/api/backup/batches", scen)
        base_version = bd["version"]
        batches = bd["batches"]
        self.assertEqual(batches["shares"], ["photo", "projects", "study", "Document"])
        mod = json.loads(json.dumps(batches))
        mod["full"]["full-data-03"].append("photo/new_dir目录-测试")
        status, data = self.post("/api/backup/request", {"action": "apply_batches", "params": {
            "batches": mod, "base_version": base_version}}, scenario=scen)
        self.assertEqual(status, 202)
        rec = self.wait_final(data["id"])
        self.assertEqual(rec["status"], "done", rec)
        status, bd2 = self.get("/api/backup/batches", scen)
        self.assertNotEqual(bd2["version"], base_version)
        self.assertIn("photo/new_dir目录-测试", bd2["batches"]["full"]["full-data-03"])
        # 版本历史里两条都在
        ids = [v["id"] for v in bd2["versions"]]
        self.assertIn(base_version, ids)
        self.assertIn(bd2["version"], ids)
        # 回滚
        status, data = self.post("/api/backup/request", {"action": "rollback_batches",
                                                         "params": {"version": base_version}}, scenario=scen)
        rec = self.wait_final(data["id"])
        self.assertEqual(rec["status"], "done", rec)
        status, bd3 = self.get("/api/backup/batches", scen)
        self.assertEqual(bd3["version"], base_version)
        self.assertNotIn("photo/new_dir目录-测试", bd3["batches"]["full"]["full-data-03"])

    def test_apply_rejects_stale_base_version(self):
        scen = "stuck"
        status, bd = self.get("/api/backup/batches", scen)
        status, data = self.post("/api/backup/request", {"action": "apply_batches", "params": {
            "batches": bd["batches"], "base_version": "19990101-000000"}}, scenario=scen)
        rec = self.wait_final(data["id"])
        self.assertEqual(rec["status"], "rejected")
        self.assertIn("base_version", rec.get("message", "") + json.dumps(rec.get("result", {})))

    def test_validate_reports_overlap(self):
        scen = "uploading"
        status, bd = self.get("/api/backup/batches", scen)
        mod = json.loads(json.dumps(bd["batches"]))
        # 同一条目放进两个包：校验必须报重叠
        mod["full"]["full-data-03"].append(mod["full"]["full-photo-05"][0])
        status, data = self.post("/api/backup/request", {"action": "validate_batches",
                                                         "params": {"batches": mod}}, scenario=scen)
        rec = self.wait_final(data["id"])
        self.assertEqual(rec["status"], "rejected")
        problems = (rec.get("result") or {}).get("problems") or []
        self.assertTrue(any("重叠" in p for p in problems), problems)

    def test_validate_rejects_uploaded_change(self):
        scen = "agent_offline"
        status, bd = self.get("/api/backup/batches", scen)
        mod = json.loads(json.dumps(bd["batches"]))
        mod["full"]["full-photo-01"].pop()      # 已上传的包不能删条目
        status, data = self.post("/api/backup/request", {"action": "validate_batches",
                                                         "params": {"batches": mod}}, scenario=scen)
        rec = self.wait_final(data["id"])
        self.assertEqual(rec["status"], "rejected")
        self.assertTrue(any("已上传" in p for p in (rec.get("result") or {}).get("problems", [])))

    def test_share_mounted_excluded_and_skip(self):
        scen = "path_missing"
        status, data = self.post("/api/backup/request", {"action": "set_share_mounted",
                                                         "params": {"share": "homes", "mounted": True}}, scenario=scen)
        self.assertEqual(self.wait_final(data["id"])["status"], "done")
        status, tree = self.get("/api/backup/tree", scen)
        homes = [s for s in tree["shares"] if s["name"] == "homes"][0]
        self.assertTrue(homes["mounted_in_packer"])
        status, bd = self.get("/api/backup/batches", scen)
        self.assertIn("homes", bd["batches"]["shares"])

        status, data = self.post("/api/backup/request", {"action": "set_excluded",
                                                         "params": {"path": "ideas", "excluded": True}}, scenario=scen)
        self.assertEqual(self.wait_final(data["id"])["status"], "done")
        status, tree = self.get("/api/backup/tree", scen)
        g = [s for s in tree["shares"] if s["name"] == "ideas"][0]
        self.assertTrue(g["excluded_by_user"])
        self.assertEqual(g["coverage"], "excluded")

        status, data = self.post("/api/backup/request", {"action": "skip_package",
                                                         "params": {"package": "full-photo-05", "skip": True}}, scenario=scen)
        self.assertEqual(self.wait_final(data["id"])["status"], "done")
        status, pk = self.get("/api/backup/packages", scen)
        p5 = [p for p in pk["packages"] if p["name"] == "full-photo-05"][0]
        self.assertEqual(p5["state"], "skipped")

    def test_set_schedule_and_pause(self):
        scen = "editable"
        status, sch = self.get("/api/backup/schedule", scen)
        self.assertNotEqual(sch.get("source"), "dsm_task")
        mod = json.loads(json.dumps(sch))
        mod["upload"]["start"] = "02:30"
        mod["upload"]["max_hours"] = 6
        status, data = self.post("/api/backup/request", {"action": "set_schedule",
                                                         "params": {"schedule": mod}}, scenario=scen)
        self.assertEqual(self.wait_final(data["id"])["status"], "done")
        status, sch2 = self.get("/api/backup/schedule", scen)
        self.assertEqual(sch2["upload"]["start"], "02:30")
        self.assertEqual(sch2["upload"]["max_hours"], 6)

        status, data = self.post("/api/backup/request", {"action": "pause",
                                                         "params": {"until": "2026-11-27T08:00:00+08:00"}}, scenario=scen)
        self.assertEqual(self.wait_final(data["id"])["status"], "done")
        status, sch3 = self.get("/api/backup/schedule", scen)
        self.assertEqual(sch3["pause_until"], "2026-11-27T08:00:00+08:00")
        status, data = self.post("/api/backup/request", {"action": "resume",
                                                         "params": {}}, scenario=scen)
        self.assertEqual(self.wait_final(data["id"])["status"], "done")
        status, sch4 = self.get("/api/backup/schedule", scen)
        self.assertIsNone(sch4["pause_until"])
        self.assertFalse(sch4["paused_forever"])

    def test_audit_appears_in_log(self):
        scen = "uploading"
        status, data = self.post("/api/backup/request", {"action": "ack_alert",
                                                         "params": {"alert_id": "x", "hours": 24}}, scenario=scen)
        self.assertEqual(self.wait_final(data["id"])["status"], "done")
        status, log = self.get("/api/backup/log", scen)
        audit = log.get("audit") or []
        self.assertTrue(any(a.get("action") == "ack_alert" for a in audit))
        for a in audit:
            for k in ("at", "action", "from_ip", "status", "message"):
                self.assertIn(k, a)


if __name__ == "__main__":
    unittest.main()
