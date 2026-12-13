"""batches.json 的历史版本文件（一期只做两件事）。

- 调度器首次启动时，`backups/` 里还没有任何版本 → 把当前 `batches.json` 存成
  初始版本（by=agent，摘要"初始版本"）。
- NAS 上已有的 `/volume1/docker/packer/batches.json.bak-20261123` 导入成一个历史
  版本（by=manual，摘要"11-23 目录整理前"），只导入一次。

版本文件一律是 `backups/batches.json.<YYYYMMDD-HHMMSS>`，内容逐字节复制。
元数据（by/summary/at、已导入记录）存在 `state/batches_versions_meta.json`，
供 `status/batches_versions.json` 使用；二期 apply/rollback 也往这里登记。
"""
from __future__ import annotations

import glob
import os
from datetime import datetime, timedelta

from bc_util import (TZ, atomic_copy, ensure_dir, iso, now as util_now, read_json,
                     write_json_if_changed)

META_FILENAME = "batches_versions_meta.json"
IMPORT_NAME = "batches.json.bak-20261123"
IMPORT_SUMMARY = "11-23 目录整理前"
BACKUP_PREFIX = "batches.json."


def meta_path(paths):
    return os.path.join(paths.state_dir, META_FILENAME)


def load_meta(paths):
    data = read_json(meta_path(paths), None)
    if not isinstance(data, dict):
        data = {}
    if not isinstance(data.get("versions"), dict):
        data["versions"] = {}
    if not isinstance(data.get("imported"), dict):
        data["imported"] = {}
    return data


class BatchesVersions:
    def __init__(self, cfg, paths, logger=None, now_fn=util_now):
        self.cfg = cfg
        self.paths = paths
        self.logger = logger
        self.now_fn = now_fn

    def ensure(self):
        meta = load_meta(self.paths)
        changed = False
        try:
            ensure_dir(self.paths.backups_dir)
        except OSError as exc:
            self._warn("创建 backups 目录失败：%s", exc)
            return meta
        existing = self._backup_files()

        # 1) 初始版本：backups 里一个版本都没有时，把当前 batches.json 存一份
        if not existing and not meta.get("initial_created"):
            source = os.path.join(self.cfg.packer_dir, "batches.json")
            if os.path.isfile(source):
                taken = self._taken_ids(meta, existing)
                version_id = self._new_id(self.now_fn(), taken, direction=1)
                target = os.path.join(self.paths.backups_dir, BACKUP_PREFIX + version_id)
                try:
                    atomic_copy(source, target)
                except OSError as exc:
                    self._warn("存初始 batches 版本失败：%s", exc)
                else:
                    meta["versions"][version_id] = {
                        "by": "agent",
                        "summary": "初始版本",
                        "at": iso(self.now_fn()),
                    }
                    meta["initial_created"] = True
                    existing.append(target)
                    changed = True
                    self._log("已把当前 batches.json 存成初始版本 %s", version_id)
            else:
                self._warn("没有 %s，跳过初始版本", source)

        # 2) 导入 NAS 上照片目录整理前的 .bak（只一次）
        backup_source = os.path.join(self.cfg.packer_dir, IMPORT_NAME)
        if os.path.isfile(backup_source) and IMPORT_NAME not in meta["imported"]:
            taken = self._taken_ids(meta, existing)
            try:
                mtime = datetime.fromtimestamp(os.path.getmtime(backup_source), TZ)
            except OSError:
                mtime = self.now_fn()
            # 历史版本要排在当前版本之前（B 用最大 id 当"当前版本"），冲突时往前退一秒
            version_id = self._new_id(mtime, taken, direction=-1)
            target = os.path.join(self.paths.backups_dir, BACKUP_PREFIX + version_id)
            try:
                atomic_copy(backup_source, target)
            except OSError as exc:
                self._warn("导入 %s 失败：%s", IMPORT_NAME, exc)
            else:
                meta["versions"][version_id] = {
                    "by": "manual",
                    "summary": IMPORT_SUMMARY,
                    "at": iso(mtime),
                }
                meta["imported"][IMPORT_NAME] = version_id
                existing.append(target)
                changed = True
                self._log("已导入历史版本 %s（%s）", version_id, IMPORT_SUMMARY)

        if changed:
            write_json_if_changed(meta_path(self.paths), meta)
        return meta

    # --- 工具 ---------------------------------------------------------
    def _backup_files(self):
        return sorted(glob.glob(os.path.join(self.paths.backups_dir,
                                             BACKUP_PREFIX + "*")))

    def _taken_ids(self, meta, existing):
        taken = set(meta.get("versions", {}).keys())
        for path in existing:
            name = os.path.basename(path)
            if name.startswith(BACKUP_PREFIX):
                taken.add(name[len(BACKUP_PREFIX):])
        return taken

    def _new_id(self, when, taken, direction=1):
        """生成 YYYYMMDD-HHMMSS 版本号；direction=-1 时向前退（历史版本用）。"""
        base = when.astimezone(TZ).replace(microsecond=0)
        step = 1 if direction >= 0 else -1
        for offset in range(0, 24 * 3600):
            candidate = (base + timedelta(seconds=step * offset)).strftime("%Y%m%d-%H%M%S")
            if candidate in taken:
                continue
            target = os.path.join(self.paths.backups_dir, BACKUP_PREFIX + candidate)
            if os.path.exists(target):
                continue
            return candidate
        return (base + timedelta(seconds=step)).strftime("%Y%m%d-%H%M%S")

    def _log(self, message, *args):
        if self.logger is not None:
            self.logger.info(message, *args)

    def _warn(self, message, *args):
        if self.logger is not None:
            self.logger.warning(message, *args)


def describe(meta, version_id):
    """给 status/batches_versions.json 用：返回 (by, summary, at)。"""
    info = (meta.get("versions") or {}).get(version_id) or {}
    by = info.get("by") if info.get("by") in ("agent", "manual") else "manual"
    summary = info.get("summary") or "历史备份"
    return by, summary, info.get("at")
