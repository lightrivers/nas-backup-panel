"""三期：真实进程启动器（ProcessLauncher）的参数、进程身份与存活判断，全部用假 popen//proc。"""
import os
import shutil
import subprocess
import tempfile
import unittest

import helpers  # noqa: F401 - 把 agent/ 加进 sys.path

import bc_jobs


class FakeProcess:
    def __init__(self, pid=9876):
        self.pid = pid
        self.polled = False

    def poll(self):
        self.polled = True
        return 0


class FakePopen:
    def __init__(self, pid=9876):
        self.calls = []
        self.pid = pid
        self.proc = None

    def __call__(self, args, **kwargs):
        self.calls.append((args, kwargs))
        self.proc = FakeProcess(self.pid)
        return self.proc


def write_boot(root, boot_id="boot-aaa"):
    path = os.path.join(root, "sys", "kernel", "random", "boot_id")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(boot_id + "\n")


def write_proc(root, pid, state="S", start_time=7777,
               cmdline=("sh", "run_job.sh", "upload", "--max-hours", "7"),
               comm="sh run_job.sh"):
    """在临时目录里造一份 /proc/<pid>（stat 的 comm 故意带空格和括号）。"""
    base = os.path.join(root, str(pid))
    os.makedirs(base, exist_ok=True)
    rest = [state] + ["0"] * 18 + [str(start_time)] + ["0"] * 10
    with open(os.path.join(base, "stat"), "w", encoding="utf-8") as fh:
        fh.write("%d (%s) %s\n" % (pid, comm, " ".join(rest)))
    with open(os.path.join(base, "cmdline"), "wb") as fh:
        fh.write(("\x00".join(cmdline) + "\x00").encode("utf-8"))


class LauncherTests(unittest.TestCase):
    def test_start_args_and_flags(self):
        popen = FakePopen(pid=4321)
        launcher = bc_jobs.ProcessLauncher(popen=popen)
        pid = launcher.start(["sh", "run_job.sh", "upload", "--max-hours", "7"],
                             cwd="/volume1/docker/nasbackup")
        self.assertEqual(pid, 4321)
        args, kwargs = popen.calls[0]
        self.assertEqual(args, ["sh", "run_job.sh", "upload", "--max-hours", "7"])
        self.assertEqual(kwargs["cwd"], "/volume1/docker/nasbackup")
        self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
        self.assertEqual(kwargs["stdout"], subprocess.DEVNULL)
        self.assertEqual(kwargs["stderr"], subprocess.DEVNULL)
        self.assertTrue(kwargs["start_new_session"])
        self.assertTrue(kwargs["close_fds"])
        self.assertIsNone(kwargs["env"])          # 不传 env 就继承调度器环境

    def test_start_stringifies_args(self):
        popen = FakePopen()
        launcher = bc_jobs.ProcessLauncher(popen=popen)
        launcher.start(["sh", "run_job.sh", "upload", "--max-hours", 7], cwd="/x")
        args, _kwargs = popen.calls[0]
        self.assertEqual(args[-1], "7")

    def test_alive_posix(self):
        def gone(pid, sig):
            raise ProcessLookupError()

        def denied(pid, sig):
            raise PermissionError("no")

        # proc_root=None = 没有 /proc，只信 kill（旧行为）
        launcher = bc_jobs.ProcessLauncher(posix=True, kill=gone, proc_root=None)
        self.assertFalse(launcher.alive(123))
        launcher = bc_jobs.ProcessLauncher(posix=True, kill=denied, proc_root=None)
        self.assertTrue(launcher.alive(123))          # 不确定 → 当作活着
        launcher = bc_jobs.ProcessLauncher(posix=True, kill=lambda pid, sig: None,
                                           proc_root=None)
        self.assertTrue(launcher.alive(123))
        self.assertFalse(launcher.alive(None))

    def test_alive_non_posix_keeps_unknown_as_alive(self):
        launcher = bc_jobs.ProcessLauncher(posix=False)
        self.assertTrue(launcher.alive(123))
        self.assertFalse(launcher.alive(None))

    def test_format_hours(self):
        self.assertEqual(bc_jobs.format_hours(7), "7")
        self.assertEqual(bc_jobs.format_hours(7.0), "7")
        self.assertEqual(bc_jobs.format_hours(6.5), "6.5")
        self.assertEqual(bc_jobs.format_hours(6.99), "6.99")
        self.assertEqual(bc_jobs.format_hours(0.5), "0.5")

    def test_cmdline_summary(self):
        self.assertEqual(bc_jobs.cmdline_summary(
            ["sh", "run_job.sh", "upload", "--bwlimit", ""]),
            "sh run_job.sh upload")
        self.assertEqual(bc_jobs.cmdline_summary(["a"]), "a")
        self.assertEqual(len(bc_jobs.cmdline_summary(["x" * 500])), 200)

    def test_new_launch_token_is_16_hex(self):
        """第四轮：每次启动一个 16 位 hex 随机令牌，两次不会撞。"""
        token = bc_jobs.new_launch_token()
        self.assertEqual(len(token), 16)
        self.assertRegex(token, r"^[0-9a-f]{16}$")
        self.assertNotEqual(token, bc_jobs.new_launch_token())


class IdentityTests(unittest.TestCase):
    """第 3 条：pid + /proc 启动时刻 + cmdline 摘要三项都匹配才算存活。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.proc = os.path.join(self.tmp, "proc")
        os.makedirs(self.proc)
        write_boot(self.proc)
        self.popen = FakePopen(pid=4242)
        self.launcher = bc_jobs.ProcessLauncher(
            popen=self.popen, posix=True, kill=lambda pid, sig: None,
            proc_root=self.proc, sleep=lambda seconds: None)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_identity_parses_stat_and_cmdline(self):
        write_proc(self.proc, 4242, start_time=7777)
        info = self.launcher.identity(4242)
        self.assertEqual(info["start_time"], 7777)
        self.assertEqual(info["cmdline"], "sh run_job.sh upload")
        self.assertEqual(info["boot_id"], "boot-aaa")
        self.assertTrue(info["complete"])

    def test_identity_incomplete_without_boot_id_or_cmdline(self):
        os.remove(os.path.join(self.proc, "sys", "kernel", "random", "boot_id"))
        write_proc(self.proc, 4242, start_time=7777)
        info = self.launcher.identity(4242)
        self.assertFalse(info["complete"])
        self.assertIsNone(info["boot_id"])
        write_proc(self.proc, 4243, start_time=7777, cmdline=())
        self.assertFalse(self.launcher.identity(4243)["complete"])

    def test_identity_waits_for_exec(self):
        # 刚 fork、还没 exec 时 cmdline 是父进程的；用 expected 让它重读
        write_proc(self.proc, 4242, cmdline=("python3", "backupctl.py"))
        reads = {"count": 0}
        original = self.launcher._read_proc

        def read_proc(pid):
            reads["count"] += 1
            if reads["count"] >= 3:
                return {"start_time": 7777, "cmdline": "sh run_job.sh upload",
                        "state": "S"}
            return original(pid)

        self.launcher._read_proc = read_proc
        info = self.launcher.identity(
            4242, expected=["sh", "run_job.sh", "upload", "--max-hours", "7"])
        self.assertEqual(info["cmdline"], "sh run_job.sh upload")
        self.assertEqual(reads["count"], 3)

    def test_identity_missing_pid_returns_none(self):
        self.assertIsNone(self.launcher.identity(9999))

    def test_identity_zombie_returns_none_and_reaps_own_child(self):
        write_proc(self.proc, 4242, state="Z")
        self.launcher.start(["sh", "run_job.sh", "upload"], cwd="/x")
        self.assertIsNone(self.launcher.identity(4242))
        self.assertTrue(self.popen.proc.polled)       # 自己的子进程 waitpid/poll 回收
        self.assertNotIn(4242, self.launcher._procs)

    def test_identity_cmdline_mismatch_is_incomplete(self):
        """评审第三轮第 11 条：读到的 cmdline 与预期不符就不算完整身份。"""
        write_proc(self.proc, 4242, cmdline=("python3", "backupctl.py"))
        info = self.launcher.identity(4242, expected=["sh", "run_job.sh", "upload"],
                                      retries=2, delay=0)
        self.assertEqual(info["cmdline"], "python3 backupctl.py")
        self.assertFalse(info["complete"])

    def test_zombie_reap_keeps_exit_code(self):
        """评审第三轮第 3 条：身份读取先碰到僵尸时，退出码也要留给 reap_all。"""
        write_proc(self.proc, 4242, state="Z")
        self.launcher.start(["sh", "run_job.sh", "upload"], cwd="/x")
        self.assertIsNone(self.launcher.identity(4242))
        self.assertEqual(self.launcher.reap_all(), [(4242, 0)])
        self.assertEqual(self.launcher.reap_all(), [])     # 只交一次

    def test_alive_requires_matching_identity(self):
        write_proc(self.proc, 4242, start_time=7777)
        good = {"boot_id": "boot-aaa", "start_time": 7777,
                "cmdline": "sh run_job.sh upload", "complete": True}
        self.assertTrue(self.launcher.alive(4242, good))
        self.assertFalse(self.launcher.alive(4242, dict(good, start_time=9999)))
        self.assertFalse(self.launcher.alive(4242, dict(good, cmdline="sh run_job.sh pack")))
        self.assertFalse(self.launcher.alive(4242, dict(good, boot_id="boot-old")))
        self.assertFalse(self.launcher.alive(9999, good))   # pid 不在了

    def test_alive_incomplete_identity_only_checks_pid(self):
        write_proc(self.proc, 4242, start_time=7777)
        self.assertTrue(self.launcher.alive(
            4242, {"boot_id": None, "start_time": 1, "cmdline": "", "complete": False}))

    def test_alive_zombie_is_dead(self):
        write_proc(self.proc, 4242, state="Z")
        self.assertFalse(self.launcher.alive(4242, {"start_time": 7777,
                                                    "cmdline": "sh run_job.sh upload"}))
        self.assertFalse(self.launcher.alive(4242))          # 没有身份也认僵尸

    def test_alive_without_identity_uses_proc(self):
        write_proc(self.proc, 4242)
        self.assertTrue(self.launcher.alive(4242))
        self.assertFalse(self.launcher.alive(5151))


class FileLockTests(unittest.TestCase):
    """第 1/4 条：上传/打包锁（跨句柄互斥）。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_second_acquire_fails_until_release(self):
        path = os.path.join(self.tmp, "state", "upload.lock")
        first = bc_jobs.FileLock(path)
        second = bc_jobs.FileLock(path)
        self.assertTrue(first.acquire())
        self.assertTrue(first.acquire())        # 同一把锁重复拿
        self.assertFalse(second.acquire())      # 另一个句柄拿不到
        first.release()
        self.assertTrue(second.acquire())
        second.release()

    def test_probe_reports_busy_only_while_lock_held(self):
        paths = helpers_simple_paths(self.tmp)
        probe = bc_jobs.JobLockProbe(paths)
        self.assertFalse(probe.busy("upload"))
        holder = bc_jobs.FileLock(probe.lock_path("upload"))
        self.assertTrue(holder.acquire())
        try:
            self.assertTrue(probe.busy("upload"))     # wrapper 持锁 → 在跑
            self.assertFalse(probe.busy("pack"))      # 不同 kind 互不影响
        finally:
            holder.release()
        self.assertFalse(probe.busy("upload"))
        # 试探是"拿了立刻放"，不会把锁留着
        self.assertTrue(probe.busy("upload") is False)
        again = bc_jobs.FileLock(probe.lock_path("upload"))
        self.assertTrue(again.acquire())
        again.release()


def helpers_simple_paths(root):
    from types import SimpleNamespace
    return SimpleNamespace(state_dir=os.path.join(root, "state"))


if __name__ == "__main__":
    unittest.main()
