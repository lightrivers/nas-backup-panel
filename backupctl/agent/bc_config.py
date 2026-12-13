"""调度器配置：接口约定 §5。缺项用默认值；写到不认识的键保留（向前兼容）。"""
from __future__ import annotations

import copy
import os
import shutil

from bc_util import parse_hhmm, read_json

DEFAULTS = {
    "phase": 1,
    "scheduling_enabled": False,
    "paths": {
        # backupctl 根目录是扩展项（契约 §5 没写，默认值即 NAS 上的部署位置）。
        "backupctl": "/volume1/docker/backupctl",
        "nasbackup": "/volume1/docker/nasbackup",
        "packer_dir": "/volume1/docker/packer",
        "staging": "/volume1/backup_staging",
        "volume": "/volume1",
        "docker": "/usr/local/bin/docker",
        "smartctl": "/usr/bin/smartctl",
        "tailscale": "/var/packages/Tailscale/target/bin/tailscale",
    },
    # DSM 通知改走任务计划：把文字写 state/notify_queue.txt，再触发这个任务。
    "notify": {"task_id": 20},
    "system_dirs": ["docker", "backup_staging", "@eaDir", "#recycle", "#snapshot"],
    "thresholds": {
        "disk_avail_yellow_gib": 300,
        "disk_avail_red_gib": 100,
        "stuck_minutes": 15,
        "stuck_tx_bytes_per_s": 300000,
        "slow_bytes_per_s": 1500000,
        "slow_nights": 2,
        "openlist_mem_yellow_mib": 1536,
        "outbox_yellow_gib": 150,
        "inc_backlog_gib": 20,
    },
    "times": {
        "tree_scan": "19:30",
        "cookie_check": "18:00",
        "daily_digest": "09:30",
        "smart_check": "09:00",
    },
    "auto_skip_bad_package": True,
    "stuck_auto_retry": 1,
    "stuck_retry_wait_minutes": 10,
    # 四期：月度增量。enabled 是总开关（默认开）；真正会不会打还要看详见
    # schedule.json 的 inc（day_of_month / start）和"全量队列清空"。
    "inc": {
        "enabled": True,
        # 第一次增量（还没有任何增量包传过）预估超过这么多 GiB 就不自动打，
        # 告警让人决定（方案第 317 行：先重做照片全量，还是接受一次大增量）。
        "max_first_gib": 300,
        # inc_backlog 告警：距上次增量（没有就算上次全量落地）超过这么多天。
        "backlog_days": 35,
        # 估算结果（state/inc_estimate.json）超过这么多小时就重新扫一遍。
        "estimate_max_age_hours": 24,
        # 计划时刻之后最多补这么多小时；再晚就等下个月（别压到上传/备份节奏）。
        "late_hours": 4,
    },
    # 上传时额外传给 upload.py 的参数（和原 DSM 任务 12 一致）。upload.py 有任何告警就退 1，
    # 不传这两个阈值会用默认 50 GiB / 7 天，outbox 正常积压也会被当成"上传失败"。
    "upload_extra_args": ["--backlog-gib", "300", "--pending-days", "30"],
}

GIB = 1024 ** 3


class ConfigError(ValueError):
    pass


def _deep_merge(base, override):
    out = copy.deepcopy(base)
    if not isinstance(override, dict):
        return out
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], value)
        else:
            out[key] = copy.deepcopy(value)
    return out


import re as _re
_SAFE_ARG = _re.compile(r"^[-A-Za-z0-9_.=]{1,64}$")


class Config:
    """包装配置 dict，提供带默认值的取值方法。"""

    def __init__(self, raw, source=None):
        self.raw = _deep_merge(DEFAULTS, raw if isinstance(raw, dict) else {})
        self.source = source
        self._validate()

    @classmethod
    def load(cls, path):
        raw = read_json(path, None)
        if raw is None:
            # 配置文件不存在或损坏：用默认值启动（phase=1，只读看板），但要能看到来源。
            return cls({}, source=path)
        return cls(raw, source=path)

    def _validate(self):
        try:
            phase = int(self.raw.get("phase", 1))
        except (TypeError, ValueError):
            raise ConfigError("config.phase 必须是整数")
        if phase < 1 or phase > 4:
            raise ConfigError("config.phase 必须是 1..4")
        self.raw["phase"] = phase
        if not isinstance(self.raw.get("scheduling_enabled"), bool):
            raise ConfigError("config.scheduling_enabled 必须是布尔值")
        for key, value in self.raw.get("times", {}).items():
            if parse_hhmm(value) is None:
                raise ConfigError("config.times.%s 不是 HH:MM：%r" % (key, value))
        thresholds = self.raw.get("thresholds", {})
        if not isinstance(thresholds, dict):
            raise ConfigError("config.thresholds 必须是对象")
        paths = self.raw.get("paths", {})
        if not isinstance(paths, dict):
            raise ConfigError("config.paths 必须是对象")
        system_dirs = self.raw.get("system_dirs", [])
        if not isinstance(system_dirs, list):
            raise ConfigError("config.system_dirs 必须是数组")
        notify = self.raw.get("notify", {})
        if not isinstance(notify, dict):
            raise ConfigError("config.notify 必须是对象")
        extra = self.raw.get("upload_extra_args", [])
        if not isinstance(extra, list) or not all(
                isinstance(item, str) and _SAFE_ARG.match(item) for item in extra):
            raise ConfigError("config.upload_extra_args 必须是字符串数组（只能有字母、数字和 -_.=）")
        task_id = notify.get("task_id", 20)
        if isinstance(task_id, bool) or not isinstance(task_id, int) or task_id < 1:
            raise ConfigError("config.notify.task_id 必须是正整数（DSM 任务 ID）")
        inc = self.raw.get("inc", {})
        if not isinstance(inc, dict):
            raise ConfigError("config.inc 必须是对象")
        if not isinstance(inc.get("enabled"), bool):
            raise ConfigError("config.inc.enabled 必须是布尔值")
        for key, low, high in (("max_first_gib", 1, 1000000),
                               ("backlog_days", 1, 3650),
                               ("estimate_max_age_hours", 1, 720),
                               ("late_hours", 0, 72)):
            value = inc.get(key)
            if isinstance(value, bool) or not isinstance(value, int):
                raise ConfigError("config.inc.%s 必须是整数" % key)
            if not low <= value <= high:
                raise ConfigError("config.inc.%s 必须在 %d–%d 之间" % (key, low, high))

    # --- 便捷取值 -----------------------------------------------------
    @property
    def phase(self):
        return int(self.raw["phase"])

    @property
    def scheduling_enabled(self):
        return bool(self.raw["scheduling_enabled"])

    def path(self, key):
        return self.raw["paths"][key]

    def docker_bin(self):
        """docker 可执行文件路径（PATH 缺失时的兜底，11-25 事故）。

        顺序：配置值（默认 /usr/local/bin/docker）→ /usr/local/bin/docker →
        /usr/bin/docker → PATH 里的 docker。配置值指向的文件不存在时不会返回它，
        免得 sudo 拉起的进程因为找不到 docker 而整晚不打包/不上传。
        """
        configured = self.path("docker")
        for candidate in (configured, "/usr/local/bin/docker", "/usr/bin/docker"):
            if candidate and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
                return candidate
        found = shutil.which("docker")
        return found or configured

    def threshold(self, key):
        return self.raw["thresholds"][key]

    def time_hm(self, key):
        hour, minute = parse_hhmm(self.raw["times"][key])
        return hour, minute

    def get(self, dotted, default=None):
        node = self.raw
        for part in dotted.split("."):
            if not isinstance(node, dict) or part not in node:
                return default
            node = node[part]
        return node

    # 常用派生路径 -------------------------------------------------------
    @property
    def backupctl_root(self):
        return self.raw["paths"]["backupctl"]

    @property
    def staging_dir(self):
        return self.raw["paths"]["staging"]

    @property
    def outbox_dir(self):
        return self.raw["paths"]["staging"].rstrip("/") + "/outbox"

    @property
    def staging_state_dir(self):
        return self.raw["paths"]["staging"].rstrip("/") + "/state"

    @property
    def nasbackup_dir(self):
        return self.raw["paths"]["nasbackup"]

    @property
    def packer_dir(self):
        return self.raw["paths"]["packer_dir"]

    @property
    def volume_dir(self):
        return self.raw["paths"]["volume"]

    @property
    def skip_dir_names(self):
        """树扫描跳过、大小不计入的目录名。"""
        return ["@eaDir", "#recycle", "#snapshot", "@tmp", "_restore_tmp", "_待定", "_failed_*"]
