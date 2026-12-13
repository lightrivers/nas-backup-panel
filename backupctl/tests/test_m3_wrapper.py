"""任务包装脚本 job_wrapper.sh：锁/容器互斥、退出码、参数、锁 fd、信号转发、启动标记。

脚本是 /bin/sh；本机用 Git 自带的 sh.exe 跑（找不到 sh 时跳过）。
所有调用都显式设 DOCKER_BIN / BACKUPCTL_ROOT / NASBACKUP_DIR，避免 NAS 上默认的
/usr/local/bin/docker 绕过假 docker（2026-11-24 NAS 实测踩到过）。

退出码（第三轮修复）：200 = 让位（锁被占/同类容器在跑），201 = 不确定（docker 查询失败、
没有 timeout、flock 故障）。锁 fd 8、日志/查询等辅助进程都不继承它。

启动标记（第四轮修复）：预检都过了、即将跑 run_job.sh 时才写 `state/<kind>.started`
（token / pid / 时间，先写 .tmp 再 mv）；调度器只认它，其余分支一律不写。
"""
import os
import shutil
import subprocess
import time
import unittest

import helpers  # noqa: F401 - 把 agent/ 加进 sys.path

AGENT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                         "agent")
WRAPPER = os.path.join(AGENT_DIR, "job_wrapper.sh")
FALLBACK = os.path.join(AGENT_DIR, "fallback_upload.sh")

SH_CANDIDATES = (
    shutil.which("sh"),
    r"C:\Program Files\Git\usr\bin\sh.exe",
    "/bin/sh",
    "/usr/bin/sh",
)

# 假 flock：本机（Windows）没有 flock，用 mkdir 模拟"持有到进程退出"：
# 拿到锁 = 建目录，并起一个看门进程，持有者（$PPID）退出后删掉目录。
MKDIR_FLOCK = """#!/bin/sh
if [ "$1" != "-n" ]; then
    exit 0
fi
case "$2" in
    9) dir="$FAKE_FALLBACK_LOCK_DIR" ;;
    *) dir="$FAKE_LOCK_DIR" ;;
esac
if mkdir "$dir" 2>/dev/null; then
    ( while kill -0 "$PPID" 2>/dev/null; do sleep 0.2; done; rmdir "$dir" 2>/dev/null ) 8>&- 9>&- </dev/null >/dev/null 2>&1 &
    exit 0
fi
exit 1
"""

# 信号测试的驱动脚本：起 wrapper → 1 秒后给它 TERM → 等它自己收尾并记录退出码。
DRIVER = """#!/bin/sh
export PATH="${BACKUPCTL_PATH:-$PATH}"
"${SH_BIN:-sh}" "$WRAPPER" upload > "$DRIVER_OUT" 2>&1 &
wpid=$!
sleep 1
printf 'driver-kill\\n' >> "$FAKE_MARKER"
kill -TERM "$wpid"
wait "$wpid"
printf 'rc=%s\\n' "$?" >> "$DRIVER_RESULT"
"""


def find_sh():
    for candidate in SH_CANDIDATES:
        if candidate and os.path.isfile(candidate):
            return candidate
    return None


def posix(path):
    return str(path).replace("\\", "/")


def msys_path(path):
    """Git Bash 的 PATH 里必须用 /c/... 形式才找得到命令（C:/... 只对绝对路径有效）。"""
    text = posix(path)
    if len(text) > 1 and text[1] == ":":
        text = "/" + text[0].lower() + text[2:]
    return text


class StaticTests(unittest.TestCase):
    def test_wrapper_content(self):
        with open(WRAPPER, "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertTrue(text.startswith("#!/bin/sh"))
        self.assertIn("flock -n 8", text)
        self.assertIn("8>&-", text)                  # 锁 fd 不传给 run_job.sh/辅助命令
        self.assertIn("exit \"$YIELD_CODE\"", text)   # 让位 = 200
        self.assertIn("exit \"$UNSURE_CODE\"", text)  # 不确定 = 201
        self.assertIn("YIELD_CODE=200", text)
        self.assertIn("UNSURE_CODE=201", text)
        self.assertIn("com.docker.compose.service=$SERVICE", text)
        self.assertIn("timeout", text)
        self.assertIn("exec sh \"$RUN_JOB\" \"$KIND\" \"$@\"", text)
        # 启动标记：预检通过后原子写 state/<kind>.started（token/pid/时间）
        self.assertIn("BACKUPCTL_LAUNCH_TOKEN", text)
        self.assertIn('STARTED="$ROOT/state/$KIND.started"', text)
        self.assertIn("write_started", text)
        self.assertIn('mv -f "$started_tmp" "$STARTED"', text)
        # 信号：转发给 run_job 子进程，等它退出（有上限），期间继续持锁
        self.assertIn("trap 'on_signal TERM' TERM", text)
        self.assertIn("trap 'on_signal INT' INT", text)
        self.assertIn("trap 'on_signal HUP' HUP", text)
        self.assertIn('kill -"$sig" "$CHILD"', text)
        self.assertIn("BACKUPCTL_STOP_GRACE", text)
        self.assertIn("exit 143", text)              # 等超时才自己退出
        # 不再有旧的 75/76 退出码，也不再有"没有 timeout 就直接跑"的分支
        self.assertNotIn("exit 75", text)
        self.assertNotIn("exit 76", text)

    def test_entry_scripts_fix_path(self):
        """11-25 事故：DSM 任务计划经 sudo 拉起时 PATH 里没有 /usr/local/bin（docker）。

        所有会被系统任务/兜底/看门狗拉起的入口都要在开头固定 PATH；
        BACKUPCTL_PATH 只是给本机测试覆盖用的开关。
        """
        for name in ("start.sh", "watchdog.sh", "fallback_upload.sh",
                     "job_wrapper.sh", "notify_task.sh"):
            with open(os.path.join(AGENT_DIR, name), "r", encoding="utf-8") as fh:
                text = fh.read()
            self.assertIn("/usr/local/bin", text, name)
            self.assertIn("BACKUPCTL_PATH", text, name)
            self.assertIn("export PATH", text, name)

    def test_syntax(self):
        sh = find_sh()
        if sh is None:
            self.skipTest("没有 sh")
        for script in (WRAPPER, FALLBACK):
            result = subprocess.run([sh, "-n", script], capture_output=True, text=True,
                                    encoding="utf-8", errors="replace", timeout=30)
            self.assertEqual(result.returncode, 0, (script, result.stderr))


class ScriptCase(unittest.TestCase):
    """假 NAS + 假 docker/flock/run_job 的公共脚手架。"""

    scripts = ("job_wrapper.sh",)

    @classmethod
    def setUpClass(cls):
        cls.sh = find_sh()
        if cls.sh is None:
            raise unittest.SkipTest("没有 sh，跳过功能测试")

    def setUp(self):
        import tempfile
        self.tmp = tempfile.mkdtemp()
        self.root = os.path.join(self.tmp, "backupctl")
        self.agent_dir = os.path.join(self.root, "agent")
        self.nasbackup = os.path.join(self.tmp, "nasbackup")
        self.bin = os.path.join(self.tmp, "bin")
        for path in (self.agent_dir, os.path.join(self.root, "state"),
                     self.nasbackup, self.bin):
            os.makedirs(path, exist_ok=True)
        for name in self.scripts:
            shutil.copyfile(os.path.join(AGENT_DIR, name),
                            os.path.join(self.agent_dir, name))
        self.marker = os.path.join(self.tmp, "marker.txt")
        self.log = os.path.join(self.root, "agent.log")
        self.lock_dir = os.path.join(self.tmp, "task-lock")
        self.fallback_lock_dir = os.path.join(self.tmp, "fallback-lock")
        self._write(self.bin, "docker", (
            "#!/bin/sh\n"
            "case \"$1\" in\n"
            "  ps) printf '%s\\n' \"${FAKE_DOCKER_OUT:-}\"; exit \"${FAKE_DOCKER_RC:-0}\" ;;\n"
            "  *) exit 0 ;;\n"
            "esac\n"))
        # flock 假命令按 fd 区分：9 = 兜底自锁，8 = 任务锁（wrapper）
        self._write(self.bin, "flock", (
            "#!/bin/sh\n"
            "case \"$2\" in\n"
            "  9) exit \"${FAKE_FLOCK_RC:-0}\" ;;\n"
            "  8) exit \"${FAKE_UPLOAD_LOCK_RC:-0}\" ;;\n"
            "  *) exit 0 ;;\n"
            "esac\n"))
        self._write(self.nasbackup, "run_job.sh", (
            "#!/bin/sh\n"
            "if ( : >&8 ) 2>/dev/null; then printf '<fd8-open>\\n' >> \"$FAKE_MARKER\"; fi\n"
            "if ( : >&9 ) 2>/dev/null; then printf '<fd9-open>\\n' >> \"$FAKE_MARKER\"; fi\n"
            "printf '<%s>\\n' \"$@\" >> \"$FAKE_MARKER\"\n"
            "exit \"${FAKE_RUN_RC:-0}\"\n"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _write(self, directory, name, text):
        path = os.path.join(directory, name)
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
        os.chmod(path, 0o755)

    def _env(self, **env_overrides):
        env = dict(os.environ)
        env["PATH"] = self.bin + os.pathsep + env.get("PATH", "")
        # 入口脚本会固定 PATH（部署时用系统默认串）；本机测试要给假 flock/timeout
        # 留位置，所以用 BACKUPCTL_PATH 覆盖成"假命令目录 + POSIX 系统目录"。
        # 注意必须是 POSIX 写法：MSYS sh 不认 Windows 风格的 `;` 分隔 PATH。
        env["BACKUPCTL_PATH"] = ":".join(
            [msys_path(self.bin), "/usr/local/bin", "/usr/bin", "/bin",
             "/usr/sbin", "/sbin"])
        env.update({
            "BACKUPCTL_ROOT": posix(self.root),
            "NASBACKUP_DIR": posix(self.nasbackup),
            "BACKUPCTL_LOG": posix(self.log),
            "DOCKER_BIN": posix(os.path.join(self.bin, "docker")),
            "FAKE_MARKER": posix(self.marker),
            "FAKE_LOCK_DIR": posix(self.lock_dir),
            "FAKE_FALLBACK_LOCK_DIR": posix(self.fallback_lock_dir),
            "FAKE_DOCKER_OUT": "",
            "FAKE_DOCKER_RC": "0",
            "FAKE_FLOCK_RC": "0",
            "FAKE_UPLOAD_LOCK_RC": "0",
            "FAKE_RUN_RC": "0",
            "BACKUPCTL_LAUNCH_TOKEN": "",
        })
        for key, value in env_overrides.items():
            env[key] = value
        return env

    def _run(self, script, args=None, **env_overrides):
        return subprocess.run([self.sh, script] + (args or []),
                              env=self._env(**env_overrides), capture_output=True,
                              text=True, encoding="utf-8", errors="replace", timeout=120)

    def _marker_lines(self):
        if not os.path.exists(self.marker):
            return None
        with open(self.marker, "r", encoding="utf-8") as fh:
            return fh.read().splitlines()

    def _started(self, kind="upload"):
        """读 wrapper 写的启动标记 `state/<kind>.started`（没有返回 None）。"""
        path = os.path.join(self.root, "state", kind + ".started")
        if not os.path.exists(path):
            return None
        data = {}
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh.read().splitlines():
                name, sep, value = line.partition("=")
                if sep:
                    data[name.strip()] = value.strip()
        return data

    def _log_text(self):
        if not os.path.exists(self.log):
            return ""
        with open(self.log, "r", encoding="utf-8", errors="replace") as fh:
            return fh.read()

    def wrapper(self):
        return os.path.join(self.agent_dir, "job_wrapper.sh")


class WrapperBehaviorTests(ScriptCase):
    def test_usage(self):
        result = self._run(self.wrapper(), [])
        self.assertEqual(result.returncode, 2)
        result = self._run(self.wrapper(), ["spotcheck"])
        self.assertEqual(result.returncode, 2)

    def test_missing_run_job(self):
        os.remove(os.path.join(self.nasbackup, "run_job.sh"))
        result = self._run(self.wrapper(), ["upload"])
        self.assertEqual(result.returncode, 1)
        self.assertIn("找不到", self._log_text())

    def test_lock_busy_exits_200(self):
        result = self._run(self.wrapper(), ["upload"], FAKE_UPLOAD_LOCK_RC="1")
        self.assertEqual(result.returncode, 200)
        self.assertIsNone(self._marker_lines())
        self.assertIn("已有同类任务", self._log_text())
        self.assertIn("让位", self._log_text())

    def test_flock_fault_exits_201(self):
        """flock 返回的不是"锁被占"的 1（故障）→ 201，不能当成有人在上传。"""
        result = self._run(self.wrapper(), ["upload"], FAKE_UPLOAD_LOCK_RC="2")
        self.assertEqual(result.returncode, 201)
        self.assertIsNone(self._marker_lines())
        self.assertIn("flock 失败", self._log_text())

    def test_unwritable_lock_exits_201(self):
        lock = os.path.join(self.root, "state", "upload.lock")
        os.makedirs(lock)                 # 占位成目录：追加写必然失败
        result = self._run(self.wrapper(), ["upload"])
        self.assertEqual(result.returncode, 201)
        self.assertIn("无法创建", self._log_text())

    def test_container_running_exits_200(self):
        result = self._run(self.wrapper(), ["pack"],
                           FAKE_DOCKER_OUT="nasbackup-packer-run-def456")
        self.assertEqual(result.returncode, 200)
        self.assertIsNone(self._marker_lines())
        self.assertIn("已有 packer 容器在运行", self._log_text())

    def test_docker_query_failure_is_not_treated_as_empty(self):
        result = self._run(self.wrapper(), ["upload"], FAKE_DOCKER_RC="1")
        self.assertEqual(result.returncode, 201)
        self.assertIsNone(self._marker_lines())
        self.assertIn("docker ps 失败", self._log_text())

    def test_no_timeout_exits_201(self):
        """评审第三轮第 6 条：PATH 里没有 timeout 就不查（不再无界等待）。"""
        result = self._run(self.wrapper(), ["upload"],
                           BACKUPCTL_TIMEOUT_BIN="no-such-timeout-binary")
        self.assertEqual(result.returncode, 201)
        self.assertIsNone(self._marker_lines())
        self.assertIn("没有 timeout", self._log_text())

    def test_runs_task_with_args_and_closed_lock_fd(self):
        result = self._run(self.wrapper(), [
            "upload", "--bwlimit", "", "--max-hours", "7", "--max-packages", "2"])
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = self._marker_lines()
        # 锁 fd 不能传给 run_job.sh（否则 wrapper 被杀后残留子进程会一直持锁）
        self.assertNotIn("<fd8-open>", lines)
        self.assertEqual(lines, ["<upload>", "<--bwlimit>", "<>",
                                 "<--max-hours>", "<7>", "<--max-packages>", "<2>"])
        text = self._log_text()
        self.assertIn("[wrapper]", text)
        self.assertIn("开始 upload", text)
        self.assertIn("upload 结束（退出码 0）", text)

    def test_run_job_exit_code_passed_through(self):
        result = self._run(self.wrapper(), ["upload"], FAKE_RUN_RC="3")
        self.assertEqual(result.returncode, 3)
        self.assertIn("upload 结束（退出码 3）", self._log_text())

    def test_pack_passes_package(self):
        result = self._run(self.wrapper(), ["pack", "--allow-pending", "full",
                                            "full-data-02"])
        self.assertEqual(result.returncode, 0)
        self.assertEqual(self._marker_lines(),
                         ["<pack>", "<--allow-pending>", "<full>", "<full-data-02>"])


class StartedMarkerTests(ScriptCase):
    """评审第四轮必改 1：预检通过、将要跑任务时才写启动标记（token/pid/时间）。"""

    def test_marker_written_with_token_before_task(self):
        # 假 run_job：开始时先看标记在不在，再正常退出
        self._write(self.nasbackup, "run_job.sh", (
            "#!/bin/sh\n"
            "if [ -f \"$BACKUPCTL_ROOT/state/upload.started\" ]; then"
            " printf 'marker-there\\n' >> \"$FAKE_MARKER\"; fi\n"
            "exit 0\n"))
        result = self._run(self.wrapper(), ["upload"],
                           BACKUPCTL_LAUNCH_TOKEN="0123456789abcdef")
        self.assertEqual(result.returncode, 0, result.stderr)
        # 先写标记再跑任务
        self.assertEqual(self._marker_lines(), ["marker-there"])
        started = self._started()
        self.assertIsNotNone(started)
        self.assertEqual(started["token"], "0123456789abcdef")
        self.assertTrue(started["pid"].isdigit(), started)
        self.assertTrue(started["at"])

    def test_token_named_marker_written(self):
        """第五轮：有令牌时另写 state/upload.started.<token>，内容和通用标记一致。"""
        result = self._run(self.wrapper(), ["upload"],
                           BACKUPCTL_LAUNCH_TOKEN="0123456789abcdef")
        self.assertEqual(result.returncode, 0, result.stderr)
        path = os.path.join(self.root, "state", "upload.started.0123456789abcdef")
        self.assertTrue(os.path.isfile(path))
        with open(path, encoding="utf-8") as fh:
            self.assertIn("token=0123456789abcdef", fh.read())

    def test_non_hex_token_writes_no_token_file(self):
        """令牌不是十六进制（防路径注入）→ 不写按令牌命名的文件，通用标记照写。"""
        result = self._run(self.wrapper(), ["upload"],
                           BACKUPCTL_LAUNCH_TOKEN="../../evil")
        self.assertEqual(result.returncode, 0, result.stderr)
        names = os.listdir(os.path.join(self.root, "state"))
        self.assertFalse([n for n in names if n.startswith("upload.started.")], names)
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "evil")))

    def test_trap_installed_before_marker_and_revoked_if_no_child(self):
        """第五轮：先装 trap 再写标记；子任务还没起来就收到信号要收回令牌标记。"""
        with open(WRAPPER, "r", encoding="utf-8") as fh:
            text = fh.read()
        trap_at = text.index("trap 'on_signal TERM' TERM")
        write_at = text.index("if ! write_started; then")
        child_at = text.index('( exec sh "$RUN_JOB"')
        self.assertLess(trap_at, write_at)
        self.assertLess(write_at, child_at)
        branch = text[text.index('if [ -z "$CHILD" ]; then'):]
        branch = branch[:branch.index("fi")]
        self.assertIn("revoke_started", branch)

    def test_signal_between_fork_and_child_assignment_uses_bang(self):
        """第六轮：fork 后、CHILD=$! 前收到信号，用 $! 认出子任务（不收回标记、不丢子任务）。"""
        with open(WRAPPER, "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertIn('PREV_BG="$!"', text)
        handler = text[text.index("on_signal() {"):]
        handler = handler[:handler.index("\n}\n")]
        bang_at = handler.index('CHILD="$!"')
        revoke_at = handler.index("revoke_started")
        self.assertLess(bang_at, revoke_at)
        fork = text.index('PREV_BG="$!"')
        self.assertLess(fork, text.index('( exec sh "$RUN_JOB"'))

    def test_marker_written_with_empty_token(self):
        """没有令牌（兜底/手动直接调）也写标记，token 字段为空。"""
        result = self._run(self.wrapper(), ["upload"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self._started()["token"], "")

    def test_marker_overwrites_previous_launch(self):
        self._run(self.wrapper(), ["upload"], BACKUPCTL_LAUNCH_TOKEN="a" * 16)
        self._run(self.wrapper(), ["upload"], BACKUPCTL_LAUNCH_TOKEN="b" * 16)
        self.assertEqual(self._started()["token"], "b" * 16)

    def test_no_marker_when_not_starting(self):
        """让位/不确定的每条分支都不能写标记（锁忙、容器在跑、docker 失败、没有 timeout）。"""
        cases = (
            ({"FAKE_UPLOAD_LOCK_RC": "1"}, 200),
            ({"FAKE_UPLOAD_LOCK_RC": "2"}, 201),
            ({"FAKE_DOCKER_RC": "1"}, 201),
            ({"FAKE_DOCKER_OUT": "nasbackup-uploader-run-abc123"}, 200),
            ({"BACKUPCTL_TIMEOUT_BIN": "no-such-timeout-binary"}, 201),
        )
        for env, code in cases:
            result = self._run(self.wrapper(), ["upload"], **env)
            self.assertEqual(result.returncode, code, env)
            self.assertIsNone(self._started(), env)
        self.assertIsNone(self._marker_lines())      # 一次任务都没跑

    def test_no_marker_when_locked_after_another_task_ran(self):
        """锁被占（wrapper 拿到锁后 docker 查询失败的前半段）也不写标记。"""
        self._run(self.wrapper(), ["upload"], BACKUPCTL_LAUNCH_TOKEN="c" * 16)
        first = self._started()
        result = self._run(self.wrapper(), ["upload"], BACKUPCTL_LAUNCH_TOKEN="d" * 16,
                           FAKE_UPLOAD_LOCK_RC="1")
        self.assertEqual(result.returncode, 200)
        self.assertEqual(self._started(), first)     # 还是上一次的标记，没被这次覆盖


class SignalTests(ScriptCase):
    """评审第三轮第 1 条：收到 TERM 时转发给 run_job.sh、等它收尾、期间继续持锁。"""

    def setUp(self):
        super().setUp()
        self.out = os.path.join(self.tmp, "driver.out")
        self.result = os.path.join(self.tmp, "driver.result")
        self.driver = os.path.join(self.tmp, "driver.sh")
        self._write(self.tmp, "driver.sh", DRIVER)
        self._write(self.bin, "flock", MKDIR_FLOCK)   # 用 mkdir 模拟"持有锁"

    def _drive(self, **env_overrides):
        return subprocess.run([self.sh, self.driver], env=self._env(
            WRAPPER=posix(self.wrapper()), DRIVER_OUT=posix(self.out),
            DRIVER_RESULT=posix(self.result), SH_BIN=msys_path(self.sh),
            **env_overrides),
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=120)

    def _driver_result(self):
        if not os.path.exists(self.result):
            return None
        with open(self.result, "r", encoding="utf-8") as fh:
            return fh.read().strip()

    def test_term_is_forwarded_and_lock_kept_until_child_exits(self):
        # 子任务收到 TERM 后再干 1 秒才退出；退出前看任务锁还在不在（wrapper 还持着）。
        self._write(self.nasbackup, "run_job.sh", (
            "#!/bin/sh\n"
            "printf 'child-start\\n' >> \"$FAKE_MARKER\"\n"
            "trap 'printf \"child-term\\n\" >> \"$FAKE_MARKER\"; sleep 1;"
            " if [ -d \"$FAKE_LOCK_DIR\" ]; then printf \"lock-held\\n\" >> \"$FAKE_MARKER\"; fi;"
            " printf \"child-done\\n\" >> \"$FAKE_MARKER\"; exit 143' TERM\n"
            "i=0\n"
            "while [ $i -lt 50 ]; do sleep 0.2; i=$((i+1)); done\n"
            "printf 'child-natural\\n' >> \"$FAKE_MARKER\"\n"
            "exit 0\n"))
        started = time.time()
        result = self._drive()
        elapsed = time.time() - started
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self._driver_result(), "rc=143")
        self.assertEqual(self._marker_lines(),
                         ["child-start", "driver-kill", "child-term",
                          "lock-held", "child-done"])
        # wrapper 一直等到子任务退出才走（子任务里那 1 秒算在内）
        self.assertGreaterEqual(elapsed, 2.0)
        text = self._log_text()
        self.assertIn("收到 SIGTERM，转发给任务进程", text)
        self.assertIn("upload 结束（退出码 143，被 SIGTERM 打断）", text)
        # 进程退出后锁才释放（看门进程删掉 mkdir 标记）
        for _ in range(50):
            if not os.path.isdir(self.lock_dir):
                break
            time.sleep(0.1)
        self.assertFalse(os.path.isdir(self.lock_dir))

    def test_gives_up_waiting_after_grace(self):
        # 子任务不理 TERM：等满 BACKUPCTL_STOP_GRACE 秒后 wrapper 自己退出（143）。
        self._write(self.nasbackup, "run_job.sh", (
            "#!/bin/sh\n"
            "trap '' TERM\n"
            "i=0\n"
            "while [ $i -lt 20 ]; do sleep 0.5; i=$((i+1)); done\n"
            "exit 0\n"))
        started = time.time()
        result = self._drive(BACKUPCTL_STOP_GRACE="1")
        elapsed = time.time() - started
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self._driver_result(), "rc=143")
        self.assertLess(elapsed, 20)
        self.assertIn("在 1 秒内没有退出", self._log_text())


if __name__ == "__main__":
    unittest.main()
