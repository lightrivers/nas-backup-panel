"""测试公共件：假 NAS、假命令执行器、假配置。"""
from __future__ import annotations

import json
import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
AGENT_DIR = os.path.join(os.path.dirname(HERE), "agent")
SAMPLES = os.path.join(HERE, "fixtures")
if AGENT_DIR not in sys.path:
    sys.path.insert(0, AGENT_DIR)

from datetime import datetime, timedelta  # noqa: E402

import bc_util  # noqa: E402
from bc_config import Config  # noqa: E402
from bc_runner import CommandResult  # noqa: E402

FIXED_NOW = datetime(2026, 11, 23, 14, 0, 0, tzinfo=bc_util.TZ)

DF_OUTPUT = """Filesystem                 1B-blocks          Used     Available Use% Mounted on
/dev/mapper/cachedev_0 3829392842752 1229844258816 2599548583936  33% /volume1
"""

DOCKER_PS_OUTPUT = (
    "downlink-traffic|Up 5 hours|com.docker.compose.oneoff=False,"
    "com.docker.compose.project=downlink,com.docker.compose.service=downlink,"
    "com.docker.compose.container-number=1,com.docker.compose.project.config_files="
    "/volume1/docker/downlink/compose.yaml\n"
    "nasbackup-openlist-1|Up 3 days|com.docker.compose.project=nasbackup,"
    "com.docker.compose.service=openlist,com.docker.compose.oneoff=False,"
    "com.docker.compose.project.config_files=/volume1/docker/nasbackup/compose.yaml\n"
)

DOCKER_STATS_OUTPUT = (
    "nasbackup-openlist-1|21.5MiB / 1GiB\n"
    "downlink-traffic|150MiB / 256MiB\n"
)

SMART_ATTRS = """=== START OF READ SMART DATA SECTION ===
SMART Attributes Data Structure revision number: 10
Vendor Specific SMART Attributes with Thresholds:
ID# ATTRIBUTE_NAME                                                   FLAG     VALUE WORST THRESH TYPE      UPDATED  WHEN_FAILED RAW_VALUE
  1 Raw_Read_Error_Rate                                              0x000f   081   064   006    Pre-fail  Always       -       138367839
  3 Spin_Up_Time                                                     0x0003   096   095   000    Pre-fail  Always       -       0
  4 Start_Stop_Count                                                0x0032   100   100   020    Old_age   Always       -       107
  5 Reallocated_Sector_Ct                                           0x0033   100   100   010    Pre-fail  Always       -       0
  7 Seek_Error_Rate                                                 0x000f   068   060   045    Pre-fail  Always       -       6193803
  9 Power_On_Hours                                                  0x0032   100   100   000    Old_age   Always       -       192
183 Runtime_Bad_Block                                               0x0032   100   100   000    Old_age   Always       -       0
184 End-to-End_Error                                                0x0032   100   100   099    Old_age   Always       -       0
187 Reported_Uncorrect                                              0x0032   100   100   000    Old_age   Always       -       0
188 Command_Timeout                                                0x0032   100   100   000    Old_age   Always       -       0
197 Current_Pending_Sector                                         0x0012   100   100   000    Old_age   Always       -       0
198 Offline_Uncorrectable                                          0x0010   100   100   000    Old_age   Offline      -       0
199 UDMA_CRC_Error_Count                                           0x003e   200   200   000    Old_age   Always       -       0
"""

TAILSCALE_STATUS = json.dumps({
    "BackendState": "Running",
    "Self": {"HostName": "nas"},
})

IP_LINK = ("8: tailscale0: <POINTOPOINT,MULTICAST,NOARP,UP,LOWER_UP> mtu 1280 "
           "qdisc pfifo_fast state UNKNOWN mode DEFAULT group default qlen 500\n")


class FakeRunner:
    """记录调用、按命令返回固定输出。"""

    def __init__(self, docker_ps=None, docker_stats=None, df=None, smart_attrs=None):
        self.calls = []
        self.notifications = []
        self.compose_calls = []
        self.docker_ps = DOCKER_PS_OUTPUT if docker_ps is None else docker_ps
        self.docker_stats = DOCKER_STATS_OUTPUT if docker_stats is None else docker_stats
        self.df = DF_OUTPUT if df is None else df
        self.smart_attrs = SMART_ATTRS if smart_attrs is None else smart_attrs
        self.smart_rc = 0
        self.smart_serial = "XXXXSERIAL"
        self.cookie_ok = True
        self.notify_ok = True
        # 二期：pack.py plan / docker compose config 的假结果
        self.plan_rc = 0
        self.plan_out = "plan ok: 10 packages\n"
        self.plan_err = ""
        self.compose_config_rc = 0
        self.compose_config_out = ""
        self.compose_config_err = ""
        # 三期：docker stop 的假结果
        self.stop_rc = 0
        self.stop_out = ""
        self.stop_err = ""
        # 三期互斥用的"快速 docker ps"（带 service 过滤）的假结果
        self.docker_ps_rc = 0
        self.docker_ps_err = ""

    def _ps(self, args, rest):
        """docker ps：带 service/project 过滤时按 docker_ps 的标签过滤，模拟互斥查询。"""
        service = project = None
        fmt = ""
        for index, item in enumerate(rest):
            text = str(item)
            if text.startswith("label=com.docker.compose.service="):
                service = text.rsplit("=", 1)[-1]
            elif text.startswith("label=com.docker.compose.project="):
                project = text.rsplit("=", 1)[-1]
            elif text == "--format" and index + 1 < len(rest):
                fmt = str(rest[index + 1])
        if self.docker_ps_rc:
            return CommandResult(args, self.docker_ps_rc, "", self.docker_ps_err)
        if service is None and project is None:
            return CommandResult(args, 0, self.docker_ps, "")
        found = []
        for line in (self.docker_ps or "").splitlines():
            parts = line.split("|", 2)
            if len(parts) < 3:
                continue
            name, status, labels = parts[0].strip(), parts[1].strip().lower(), parts[2]
            if not status.startswith("up"):
                continue
            if project and ("com.docker.compose.project=%s" % project) not in labels:
                continue
            if service and ("com.docker.compose.service=%s" % service) not in labels:
                continue
            found.append(("cid-" + name) if "{{.ID}}" in fmt else name)
        return CommandResult(args, 0, "\n".join(found), "")

    def run(self, args, cwd=None, timeout=None, ok_codes=(0,), input_text=None):
        args = [str(item) for item in args]
        self.calls.append({"args": args, "cwd": cwd, "timeout": timeout})
        name = os.path.basename(args[0]) if args else ""
        rest = args[1:]
        if name == "docker":
            if rest[:1] == ["ps"]:
                return self._ps(args, rest)
            if rest[:1] == ["stats"]:
                return CommandResult(args, 0, self.docker_stats, "")
            if rest[:1] == ["stop"]:
                return CommandResult(args, self.stop_rc, self.stop_out, self.stop_err)
            if rest[:1] == ["compose"]:
                self.compose_calls.append({"args": args, "cwd": cwd})
                if rest[1:2] == ["config"]:
                    return CommandResult(args, self.compose_config_rc,
                                         self.compose_config_out, self.compose_config_err)
                if any("pack.py" in str(item) for item in rest):
                    return CommandResult(args, self.plan_rc, self.plan_out, self.plan_err)
                if self.cookie_ok:
                    return CommandResult(
                        args, 0,
                        "DRY RUN: no remote writes\nremote root reachable: quark:NAS备份\n", "")
                return CommandResult(args, 1, "", "401 Unauthorized")
            return CommandResult(args, 0, "", "")
        if name == "synowebapi":
            self.notifications.append(args)
            return CommandResult(args, 0, "", "") if self.notify_ok else CommandResult(
                args, 1, "", "task failed")
        if name == "df":
            return CommandResult(args, 0, self.df, "")
        if name == "smartctl":
            if "-i" in rest:
                return CommandResult(args, 0, "Serial Number:    %s\n" % self.smart_serial, "")
            return CommandResult(args, self.smart_rc, self.smart_attrs, "")
        if name == "ip":
            return CommandResult(args, 0, IP_LINK, "")
        if name == "tailscale":
            return CommandResult(args, 0, TAILSCALE_STATUS, "")
        if name == "synodsmnotify":
            self.notifications.append(args)
            return CommandResult(args, 0, "", "") if self.notify_ok else CommandResult(
                args, 1, "", "notify failed")
        if name == "ionice":
            return CommandResult(args, 0, "", "")
        return CommandResult(args, 0, "", "")

    # 便捷查询 ---------------------------------------------------------
    def all_arg_text(self):
        return "\n".join(" ".join(call["args"]) for call in self.calls)

    def find(self, needle):
        return [call for call in self.calls if needle in " ".join(call["args"])]


class FakeLauncher:
    """三期：假的进程启动器（不真的起进程），记录 `sh job_wrapper.sh ...` 的调用。

    启动出来的 pid 默认算"还在跑"（和真实 Popen 一样）；要模拟进程没了就 `exit(pid)`
    或 `alive_pids.discard(pid)`。启动时会给每个 pid 造一份完整身份（boot_id + 启动时刻
    + cmdline），`alive` 会核对。`exit(pid, code)` 模拟包装进程退出，`reap_all` 交出来。
    """

    def __init__(self, pid=4300):
        self.starts = []
        self.alive_pids = set()
        self.fail = False
        self.identities = {}
        self.exited = {}
        self._next_pid = pid

    def start(self, args, cwd, env=None):
        if self.fail:
            raise OSError("fake launcher failure")
        pid = self._next_pid
        self._next_pid += 1
        args = [str(item) for item in args]
        identity = {"boot_id": "fake-boot", "start_time": 100000 + pid,
                    "cmdline": " ".join(args[:3])[:200], "complete": True}
        self.identities[pid] = identity
        self.alive_pids.add(pid)
        self.starts.append({"args": args, "cwd": cwd, "pid": pid,
                            "identity": identity, "env": dict(env or {})})
        return pid

    def exit(self, pid, code=0):
        self.exited[pid] = code
        self.alive_pids.discard(pid)

    def reap_all(self):
        done = sorted(self.exited.items())
        self.exited = {}
        return done

    def identity(self, pid, expected=None):
        return self.identities.get(pid)

    def alive(self, pid, identity=None):
        if pid not in self.alive_pids:
            return False
        if isinstance(identity, dict) and identity.get("complete"):
            actual = self.identities.get(pid) or {}
            if identity.get("boot_id") and actual.get("boot_id") != identity["boot_id"]:
                return False
            started = identity.get("start_time")
            if started is not None and actual.get("start_time") != started:
                return False
            cmd = identity.get("cmdline")
            if cmd and actual.get("cmdline") != cmd:
                return False
        return True

    def arg_lines(self):
        return [" ".join(item["args"]) for item in self.starts]

    def find(self, needle):
        return [item for item in self.starts if needle in " ".join(item["args"])]


def _write(path, content=b"x"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(content if isinstance(content, bytes) else content.encode("utf-8"))


def _is_file_entry(entry):
    name = entry.rsplit("/", 1)[-1]
    return "." in name and name.rsplit(".", 1)[-1].lower() in (
        "png", "jpg", "jpeg", "db", "pdf", "docx", "pptx", "zip")


def build_fake_nas(root, with_missing=True, with_candidate=True):
    """按 fixtures/batches.json 造一棵假 /volume1 和假 nasbackup/packer/staging。"""
    volume = os.path.join(root, "volume1")
    nasbackup = os.path.join(root, "nasbackup")
    packer = os.path.join(root, "packer")
    backupctl = os.path.join(root, "backupctl")
    logs = os.path.join(nasbackup, "logs")
    os.makedirs(volume, exist_ok=True)
    os.makedirs(logs, exist_ok=True)
    os.makedirs(os.path.join(packer), exist_ok=True)
    os.makedirs(backupctl, exist_ok=True)

    sample_files = os.path.join(SAMPLES, "logs")
    for name in os.listdir(sample_files):
        shutil.copyfile(os.path.join(sample_files, name), os.path.join(logs, name))
    shutil.copyfile(os.path.join(SAMPLES, "batches.json"),
                    os.path.join(packer, "batches.json"))
    staging_state = os.path.join(volume, "backup_staging", "state")
    os.makedirs(staging_state, exist_ok=True)
    for name in ("status.json", "uploaded.jsonl", "packer.json"):
        shutil.copyfile(os.path.join(SAMPLES, "state", name),
                        os.path.join(staging_state, name))
    os.makedirs(os.path.join(staging_state, "manifests"), exist_ok=True)
    shutil.copyfile(
        os.path.join(SAMPLES, "state", "manifests", "full-photo-03.json"),
        os.path.join(staging_state, "manifests", "full-photo-03.json"))
    os.makedirs(os.path.join(volume, "backup_staging", "outbox"), exist_ok=True)

    # 假 compose.yaml（set_share_mounted 用）：packer 的 volumes 与 fixtures 一致，
    # 只把 /volume1 换成假目录，方便断言。
    compose = _fake_compose(volume)
    with open(os.path.join(nasbackup, "compose.yaml"), "w", encoding="utf-8",
              newline="") as fh:
        fh.write(compose)

    with open(os.path.join(packer, "batches.json"), "r", encoding="utf-8") as fh:
        batches = json.load(fh)
    missing_entry = "photo/gallery/2020-2024_archive/20200721_trip"
    index = 0
    for entries in batches["full"].values():
        for entry in entries:
            index += 1
            if with_missing and entry == missing_entry:
                continue
            target = os.path.join(volume, *entry.split("/"))
            if _is_file_entry(entry):
                _write_file(target, b"f" * (500 + index))
            else:
                os.makedirs(target, exist_ok=True)
                _write_file(os.path.join(target, "sample-%d.jpg" % index),
                            b"s" * (1000 + index * 10))
    # 没进打包的共享 / 目录
    _write_file(os.path.join(volume, "ideas", "idea.txt"), b"i" * 400)
    _write_file(os.path.join(volume, "homes", "demo", "note.txt"), b"n" * 300)
    _write_file(os.path.join(volume, "photo", "gallery", "2026_new", "new.jpg"), b"n" * 700)
    if with_candidate and with_missing:
        _write_file(os.path.join(volume, "photo", "gallery", "2020", "20200721_trip", "old.jpg"),
                    b"o" * 900)
    # 系统目录与被忽略目录
    _write_file(os.path.join(volume, "docker", "x.txt"), b"d" * 100)
    _write_file(os.path.join(volume, "#recycle", "y.txt"), b"r" * 100)
    _write_file(os.path.join(volume, "photo", "@eaDir", "thumb.jpg"), b"t" * 100000)
    return {
        "root": root,
        "volume": volume,
        "nasbackup": nasbackup,
        "packer": packer,
        "backupctl": backupctl,
        "logs": logs,
        "compose": os.path.join(nasbackup, "compose.yaml"),
        "missing_entry": missing_entry,
    }


def _fake_compose(volume):
    """按样本结构造 compose：openlist / packer / uploader 三个服务。"""
    v = volume.replace("\\", "/")
    return """name: nasbackup

services:
  openlist:
    image: docker.m.daocloud.io/openlistteam/openlist:v4.2.9
    network_mode: host
    volumes:
      - %(v)s/docker/openlist:/opt/openlist/data
      - %(v)s/backup_staging/tmp:/opt/openlist/data/temp
    security_opt:
      - "no-new-privileges:true"

  packer:
    build: .
    image: nasbackup-tools:1
    network_mode: none
    profiles: ["job"]
    command: ["python3", "/app/pack.py"]
    volumes:
      - %(v)s/photo:/data/photo:ro
      - %(v)s/projects:/data/projects:ro
      - %(v)s/study:/data/study:ro
      - %(v)s/Document:/data/Document:ro
      - %(v)s/backup_staging/outbox:/staging/outbox
      - %(v)s/backup_staging/state:/staging/state
      - %(v)s/docker/packer:/secrets/packer
    security_opt:
      - "no-new-privileges:true"
    cap_drop:
      - "ALL"

  uploader:
    image: nasbackup-tools:1
    profiles: ["job"]
    command: ["python3", "/app/upload.py"]
    volumes:
      - %(v)s/backup_staging/outbox:/staging/outbox
      - %(v)s/backup_staging/state:/staging/state
    network_mode: host
""" % {"v": v}


def _write_file(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(content)


def write_config(root, layout, now=None, **overrides):
    config = {
        "phase": 1,
        "scheduling_enabled": False,
        "paths": {
            "backupctl": layout["backupctl"],
            "nasbackup": layout["nasbackup"],
            "packer_dir": layout["packer"],
            "staging": os.path.join(layout["volume"], "backup_staging"),
            "volume": layout["volume"],
            "docker": "docker",
            "notify": "synodsmnotify",
            "smartctl": "smartctl",
            "tailscale": "tailscale",
        },
        "times": {
            "tree_scan": "19:30",
            "cookie_check": "18:00",
            "daily_digest": "09:30",
            "smart_check": "09:00",
        },
    }
    for key, value in overrides.items():
        if isinstance(value, dict) and isinstance(config.get(key), dict):
            config[key].update(value)
        else:
            config[key] = value
    path = os.path.join(root, "config.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(config, fh, ensure_ascii=False, indent=2)
    return Config.load(path)


def make_agent(layout, fake_runner=None, now=None, notify=True, phase=1,
               scheduling_enabled=False, smart_devices=("/dev/sata1", "/dev/sata2"),
               config_overrides=None, logger=None, launcher=None, boot_at=None):
    import logging

    import backupctl

    root = layout["root"]
    overrides = {"phase": phase, "scheduling_enabled": scheduling_enabled}
    if config_overrides:
        overrides.update(config_overrides)
    cfg = write_config(root, layout, now=now, **overrides)
    cfg.raw["paths"]["backupctl"] = layout["backupctl"]
    paths = backupctl.AgentPaths(layout["backupctl"])
    paths.ensure()
    if logger is None:
        logger = logging.getLogger("backupctl-test")
        logger.handlers = []
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
    runner = fake_runner or FakeRunner()
    fixed = now or FIXED_NOW

    def now_fn():
        return fixed

    boot = boot_at or (fixed - timedelta(days=3))
    if launcher is None:
        launcher = FakeLauncher()
    agent = backupctl.Agent(
        cfg, runner, paths, logger, now_fn=now_fn, notify=notify,
        uptime_provider=lambda: (3 * 86400, bc_util.iso(boot)),
        smart_devices=smart_devices, launcher=launcher)
    # 方便测试断言启动了什么；不影响生产代码。
    agent.fake_launcher = launcher
    return agent, runner, paths


def add_outbox_package(layout, name="full-data-02", size=2048):
    """在假 NAS 的 outbox 里造一个已打好的包（upload 计划测试用）。"""
    outbox = os.path.join(layout["volume"], "backup_staging", "outbox", name)
    _write_file(os.path.join(outbox, "MANIFEST.json"),
                ('{"package": "%s"}' % name).encode("utf-8"))
    _write_file(os.path.join(outbox, name + ".7z.001"), b"z" * size)
    return outbox


def write_request(requests_dir, request_id, action, params=None, raw=None):
    os.makedirs(requests_dir, exist_ok=True)
    path = os.path.join(requests_dir, request_id + ".json")
    if raw is not None:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(raw)
        return path
    body = {
        "schema": 1,
        "id": request_id,
        "action": action,
        "params": params or {},
        "at": bc_util.iso(FIXED_NOW),
        "from_ip": "192.168.2.168",
        "ua": "test-agent",
    }
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(body, fh, ensure_ascii=False)
    return path
