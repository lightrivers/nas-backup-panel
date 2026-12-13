"""二期：打包规则的校验、应用、回滚，以及共享挂载 / 不备份 / 跳过包。

本模块只做「读写文件 + 调命令」，不碰 Agent 的主循环和状态缓存：
- 校验（§3.2）：结构、包名、条目、shares、重叠、已上传包不可变、新增条目必须存在；
- `pack.py plan`：草稿写到 packer 目录（owner 同原文件、0600），退出码 0 才算通过；
- 应用/回滚：先备份当前 batches.json 到 backups/（id 必须最新），再原子替换；
- set_share_mounted：只改 nasbackup/compose.yaml 里 packer 的 volumes 行，
  改后 `docker compose config -q` 校验，失败自动还原；
- set_excluded / skip_package：写 state/excluded.json、state/skipped.json；
- 挑包（三期用）：按顺序跳过已上传/在 outbox/跳过/路径失效的包。

所有方法返回 {"status": done|rejected|failed, "message": str, "extra": {...}}，
由 bc_requests 写回执；audit.jsonl 由 bc_requests 统一写（at 用回执 finished_at，
方便 log_tail 的 audit 去重）。
"""
from __future__ import annotations

import glob
import json
import os
import re
import tempfile
from datetime import datetime, timedelta

from bc_util import (TZ, ensure_dir, iso, json_text, now as util_now, read_json,
                     redact_lines, write_json_if_changed)
import bc_versions

BACKUP_PREFIX = bc_versions.BACKUP_PREFIX          # "batches.json."
COMPOSE_PREFIX = "compose.yaml."
BACKUP_KEEP = 30                                    # 历史版本各保留 30 份（约定 §1）
PACKAGE_RE = re.compile(r"^(full|inc)-[a-z0-9][a-z0-9-]*$")
VERSION_RE = re.compile(r"^\d{8}-\d{6}$")
PACKAGE_MAX_LEN = 64
ENTRY_MAX_LEN = 512
PLAN_TIMEOUT = 600
DRY_RUN_TIMEOUT = 300
COMPOSE_TIMEOUT = 120
PLAN_CONTAINER_DRAFT = "/secrets/packer/batches.draft.json"
DRAFT_FILENAME = "batches.draft.json"


# ---------------------------------------------------------------------------
# 基础校验（§3.2）
# ---------------------------------------------------------------------------


def _is_str(value):
    return isinstance(value, str)


def _path_problem(value, label="条目"):
    """相对路径规则：/ 分隔、不以 / 开头、无 .. . 空段、无反斜杠、≤512。"""
    if not isinstance(value, str):
        return "%s必须是字符串" % label
    if not value or not value.strip():
        return "%s不能为空" % label
    if len(value) > ENTRY_MAX_LEN:
        return "%s太长（最多 %d 个字符）：%s" % (label, ENTRY_MAX_LEN, value[:40])
    if any(ord(ch) < 32 for ch in value):
        return "%s含有控制字符" % label
    if "\\" in value:
        return "%s不能包含反斜杠：%s" % (label, value)
    if value.startswith("/"):
        return "%s不能以 / 开头：%s" % (label, value)
    for part in value.split("/"):
        if part in ("", ".", ".."):
            return "%s含有空段或 . / ..：%s" % (label, value)
    return None


def _package_problem(value, label="包名"):
    if not isinstance(value, str):
        return "%s必须是字符串" % label
    if len(value) > PACKAGE_MAX_LEN:
        return "%s太长（最多 %d 个字符）" % (label, PACKAGE_MAX_LEN)
    if not PACKAGE_RE.match(value):
        return "%s不合法：%r（应形如 full-photo-01）" % (label, value)
    return None


def _share_problem(value, label="共享名"):
    if not isinstance(value, str):
        return "%s必须是字符串" % label
    if not value.strip():
        return "%s不能为空" % label
    if len(value) > 64:
        return "%s太长（最多 64 个字符）" % label
    if "/" in value or "\\" in value or ":" in value or value in (".", ".."):
        return "%s不能包含斜杠或冒号" % label
    if any(ord(ch) < 32 for ch in value):
        return "%s含有控制字符" % label
    return None


def _entry_overlap(a, b):
    if a == b:
        return True
    return a.startswith(b + "/") or b.startswith(a + "/")


# 给 bc_requests 做参数校验用的公开别名。
package_problem = _package_problem
path_problem = _path_problem
share_problem = _share_problem


def static_problems(batches):
    """只检查对象自身的结构/格式/重叠，不读磁盘。返回问题字符串列表。"""
    if not isinstance(batches, dict):
        return ["batches 必须是 JSON 对象"]
    problems = []
    shares = batches.get("shares")
    share_set = []
    if not isinstance(shares, list):
        problems.append("batches.shares 必须是数组")
        shares = []
    else:
        seen = set()
        for item in shares:
            problem = _share_problem(item, "batches.shares 里的共享名")
            if problem:
                problems.append(problem)
                continue
            if item in seen:
                problems.append("batches.shares 里共享名重复：%s" % item)
                continue
            seen.add(item)
            share_set.append(item)

    full = batches.get("full")
    if not isinstance(full, dict):
        problems.append("batches.full 必须是对象（包名 → 条目数组）")
        return problems

    all_entries = []
    for name, entries in full.items():
        problem = _package_problem(name)
        if problem:
            problems.append(problem)
            continue
        if not isinstance(entries, list):
            problems.append("包 %s 的条目必须是数组" % name)
            continue
        seen_entries = set()
        for entry in entries:
            problem = _path_problem(entry, "包 %s 的条目" % name)
            if problem:
                problems.append(problem)
                continue
            first = entry.split("/", 1)[0]
            if first not in share_set:
                problems.append(
                    "包 %s 的条目 %s 不在 shares 里（第一段必须是共享名）" % (name, entry))
            if entry in seen_entries:
                problems.append("包 %s 里条目重复：%s" % (name, entry))
                continue
            seen_entries.add(entry)
            all_entries.append((name, entry))

    for index in range(len(all_entries)):
        name_a, entry_a = all_entries[index]
        for other in range(index + 1, len(all_entries)):
            name_b, entry_b = all_entries[other]
            if _entry_overlap(entry_a, entry_b):
                where = ("包 %s 内部" % name_a if name_a == name_b
                         else "包 %s 和 %s 之间" % (name_a, name_b))
                problems.append("%s条目不重叠失败：%s 与 %s"
                                % (where, entry_a, entry_b))
    return problems


def read_uploaded(path):
    """uploaded.jsonl → {包名: 记录}。"""
    result = {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except ValueError:
                    continue
                if isinstance(item, dict) and item.get("package"):
                    result[str(item["package"])] = item
    except OSError:
        return {}
    return result


def read_name_set(path, key):
    data = read_json(path, None)
    if isinstance(data, list):
        return {str(item) for item in data}
    if isinstance(data, dict):
        value = data.get(key)
        if isinstance(value, list):
            return {str(item) for item in value}
    return set()


def delta_problems(batches, current, uploaded_names, volume_dir):
    """与应用对象相关的检查：已上传包不可变、新增条目路径必须存在。"""
    problems = []
    full = batches.get("full") if isinstance(batches, dict) else None
    if not isinstance(full, dict):
        return problems
    current_full = (current or {}).get("full") if isinstance(current, dict) else {}
    if not isinstance(current_full, dict):
        current_full = {}

    # 1) 已上传（uploaded.jsonl）的包：名字和条目都不能改、不能删。
    for name in sorted(uploaded_names):
        old_entries = current_full.get(name)
        if old_entries is None:
            continue  # 当前 batches 里本来就没有（历史遗留），不去管
        if name not in full:
            problems.append("已上传的包 %s 不能删除" % name)
            continue
        new_entries = full.get(name)
        if not isinstance(new_entries, list) or list(new_entries) != list(old_entries):
            problems.append("已上传的包 %s 的条目不能修改或重排" % name)

    # 2) 新增条目（相对当前 batches）的路径必须存在。
    for name, entries in full.items():
        if not isinstance(entries, list):
            continue
        old_entries = current_full.get(name) or []
        old_set = set(old_entries)
        for entry in entries:
            if not isinstance(entry, str) or entry in old_set:
                continue
            problem = _path_problem(entry)
            if problem:
                continue  # 格式问题已在 static_problems 里报过
            target = os.path.join(volume_dir, *entry.split("/"))
            if not os.path.exists(target):
                problems.append("包 %s 的新条目路径不存在：%s" % (name, entry))
    return problems


def diff_summary(current, new):
    """用一句中文说明这次改了什么（版本历史显示用）。"""
    if not isinstance(new, dict):
        return "更新打包规则"
    if not isinstance(current, dict):
        return "更新打包规则"
    cur_full = current.get("full") if isinstance(current.get("full"), dict) else {}
    new_full = new.get("full") if isinstance(new.get("full"), dict) else {}
    parts = []
    for name in new_full:
        if name not in cur_full:
            parts.append("新增包 %s" % name)
    for name in cur_full:
        if name not in new_full:
            parts.append("删除包 %s" % name)
    for name in new_full:
        if name not in cur_full:
            continue
        old_entries = cur_full.get(name) or []
        new_entries = new_full.get(name) or []
        old_set = set(old_entries)
        new_set = set(new_entries)
        added = len([entry for entry in new_entries if entry not in old_set])
        removed = len([entry for entry in old_entries if entry not in new_set])
        if added:
            parts.append("%s 增 %d 项" % (name, added))
        if removed:
            parts.append("%s 删 %d 项" % (name, removed))
    if (list(cur_full) != list(new_full)) and set(cur_full) == set(new_full):
        parts.append("调整包顺序")
    old_shares = current.get("shares") if isinstance(current.get("shares"), list) else []
    new_shares = new.get("shares") if isinstance(new.get("shares"), list) else []
    for share in new_shares:
        if share not in old_shares:
            parts.append("加共享 %s" % share)
    for share in old_shares:
        if share not in new_shares:
            parts.append("移除共享 %s" % share)
    text = "；".join(parts[:8])
    return (text or "规则无变化")[:120]


# ---------------------------------------------------------------------------
# 版本号 / 备份
# ---------------------------------------------------------------------------


def existing_ids(directory, prefix):
    ids = set()
    for path in glob.glob(os.path.join(directory, prefix + "*")):
        suffix = os.path.basename(path)[len(prefix):]
        if VERSION_RE.match(suffix):
            ids.add(suffix)
    return ids


def next_version_id(paths, when):
    """生成严格大于现有所有 batches 版本的新 id（B 用 max(id) 当当前版本）。"""
    taken = existing_ids(paths.backups_dir, BACKUP_PREFIX)
    floor = max(taken) if taken else None
    base = when.astimezone(TZ).replace(microsecond=0)
    if floor is not None:
        # 本机时钟落后于已有版本时，从现有最大版本往后找，保证 id 仍然最新。
        try:
            floor_dt = datetime.strptime(floor, "%Y%m%d-%H%M%S").replace(tzinfo=TZ)
        except ValueError:
            floor_dt = None
        if floor_dt is not None and base <= floor_dt:
            base = floor_dt
    for offset in range(0, 7 * 24 * 3600):
        candidate = (base + timedelta(seconds=offset)).strftime("%Y%m%d-%H%M%S")
        if candidate in taken:
            continue
        if floor is not None and candidate <= floor:
            continue
        return candidate
    raise OSError("生成 batches 版本号失败（现有版本太新）")


def current_version_id(paths):
    """当前版本 id = backups 里最大的 batches 版本号（与 B 的口径一致）。"""
    ids = existing_ids(paths.backups_dir, BACKUP_PREFIX)
    return max(ids) if ids else None


def _next_plain_id(directory, prefix, when):
    taken = existing_ids(directory, prefix)
    base = when.astimezone(TZ).replace(microsecond=0)
    for offset in range(0, 24 * 3600):
        candidate = (base + timedelta(seconds=offset)).strftime("%Y%m%d-%H%M%S")
        if candidate not in taken:
            return candidate
    raise OSError("生成备份版本号失败")


def _stat_owner(path):
    try:
        st = os.stat(path)
    except OSError:
        return None, None
    return getattr(st, "st_uid", None), getattr(st, "st_gid", None)


def _stat_mode(path, default=0o644):
    try:
        return os.stat(path).st_mode & 0o777
    except OSError:
        return default


def _write_owned_text(path, text, uid=None, gid=None, mode=0o600):
    """原子写并尽量保持 owner（Windows 上 chown 不存在，跳过）。"""
    directory = os.path.dirname(os.path.abspath(path)) or "."
    ensure_dir(directory)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        if uid is not None and hasattr(os, "chown"):
            try:
                os.chown(tmp, uid, gid if gid is not None else -1)
            except OSError:
                pass
        os.replace(tmp, path)
        try:
            os.chmod(path, mode)
        except OSError:
            pass
    except BaseException:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def _write_owned_bytes(path, data, uid=None, gid=None, mode=0o600):
    directory = os.path.dirname(os.path.abspath(path)) or "."
    ensure_dir(directory)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        if uid is not None and hasattr(os, "chown"):
            try:
                os.chown(tmp, uid, gid if gid is not None else -1)
            except OSError:
                pass
        os.replace(tmp, path)
        try:
            os.chmod(path, mode)
        except OSError:
            pass
    except BaseException:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def _copy_bytes(path):
    with open(path, "rb") as fh:
        return fh.read()


# ---------------------------------------------------------------------------
# compose.yaml 里 packer 的 volumes（纯文本，只增删一行）
# ---------------------------------------------------------------------------


class ComposeLayout:
    def __init__(self, lines, start, end, volumes_index, volumes_indent,
                 volume_lines, newline):
        self.lines = lines
        self.start = start
        self.end = end
        self.volumes_index = volumes_index
        self.volumes_indent = volumes_indent
        self.volume_lines = volume_lines
        self.newline = newline


def _indent_of(line):
    stripped = line.lstrip(" ")
    return len(line) - len(stripped)


def parse_packer_volumes(text):
    """返回 ComposeLayout；找不到 packer 服务或 volumes 时抛 ValueError。"""
    lines = text.splitlines(True)
    newline = "\r\n" if "\r\n" in text else "\n"
    start = None
    for index, line in enumerate(lines):
        if line.rstrip("\r\n") == "  packer:":
            start = index
            break
    if start is None:
        raise ValueError("compose.yaml 里没有 packer 服务")
    end = len(lines)
    for index in range(start + 1, len(lines)):
        stripped = lines[index].strip()
        if not stripped or stripped.startswith("#"):
            continue
        if _indent_of(lines[index]) <= 2:
            end = index
            break
    volumes_index = None
    volumes_indent = None
    for index in range(start + 1, end):
        if lines[index].strip() == "volumes:":
            volumes_index = index
            volumes_indent = _indent_of(lines[index])
            break
    if volumes_index is None:
        raise ValueError("compose.yaml 的 packer 服务没有 volumes")
    volume_lines = []
    index = volumes_index + 1
    while index < end:
        stripped = lines[index].strip()
        if not stripped or stripped.startswith("#"):
            index += 1
            continue
        if _indent_of(lines[index]) <= volumes_indent:
            break
        if not stripped.startswith("- "):
            break
        volume_lines.append(index)
        index += 1
    return ComposeLayout(lines, start, end, volumes_index, volumes_indent,
                         volume_lines, newline)


def _volume_entry(line):
    stripped = line.strip()
    if not stripped.startswith("- "):
        return None
    return stripped[2:].strip()


def packer_volume_entries(text):
    layout = parse_packer_volumes(text)
    return [_volume_entry(layout.lines[index]) for index in layout.volume_lines]


def edit_packer_volume(text, expected, mounted):
    """在 packer 的 volumes 里加/删一行 `expected`。

    返回 (新文本, 是否改动, 错误信息或 None)。只动这一行，不重排其他内容。
    """
    try:
        layout = parse_packer_volumes(text)
    except ValueError as exc:
        return text, False, str(exc)
    entries = [(index, _volume_entry(layout.lines[index]))
               for index in layout.volume_lines]
    if mounted:
        for _index, entry in entries:
            if entry == expected:
                return text, False, None  # 已经挂载，幂等
        host = expected.rsplit(":", 2)[0]  # 宿主机路径（含 Windows 盘符时不能用 split）
        for _index, entry in entries:
            if entry and (entry == host or entry.startswith(host + ":")):
                return text, False, "共享已以别的形式挂载：%s" % entry
        if layout.volume_lines:
            last = layout.lines[layout.volume_lines[-1]]
            indent = last[:len(last) - len(last.lstrip(" "))]
            position = layout.volume_lines[-1] + 1
        else:
            indent = " " * (layout.volumes_indent + 2)
            position = layout.volumes_index + 1
        layout.lines.insert(position, indent + "- " + expected + layout.newline)
        return "".join(layout.lines), True, None

    for index, entry in entries:
        if entry == expected:
            del layout.lines[index]
            return "".join(layout.lines), True, None
    return text, False, None  # 本来就没有，幂等


# ---------------------------------------------------------------------------
# 挑包（三期用；overview 也复用）
# ---------------------------------------------------------------------------


def pack_candidate(packages, auto_skip_bad_package=True, outbox_pending=None,
                   max_pending=None):
    """按 packages 顺序挑下一个能打的包。

    跳过 uploaded / in_outbox / packing / uploading；`skipped` 永远跳过；
    `path_missing` 在 auto_skip_bad_package 为真时跳过（三期默认），否则可作为
    候选（一期看板上的“会打哪个”）。
    outbox_pending / max_pending 都给了且 outbox 已满时直接返回原因（三期节奏）。
    返回 (包名或 None, 被跳过的包名列表, 原因或 None)。
    """
    skipped = []
    if (outbox_pending is not None and max_pending is not None
            and outbox_pending >= max_pending):
        return None, skipped, "outbox 已有 %d 个待传包（上限 %d）" % (
            outbox_pending, max_pending)
    for item in packages:
        state = item.get("state")
        if state in ("uploaded", "in_outbox", "packing", "uploading"):
            continue
        if state == "skipped":
            skipped.append(item["name"])
            continue
        if state == "path_missing":
            skipped.append(item["name"])
            if auto_skip_bad_package:
                continue
            return item["name"], skipped, None
        if state in ("to_pack", "failed"):
            return item["name"], skipped, None
    if skipped:
        return None, skipped, "剩余包源路径失效"
    return None, skipped, "没有待打包的包"


# ---------------------------------------------------------------------------
# 业务动作
# ---------------------------------------------------------------------------


def _summarize_problems(problems, limit=3):
    """回执 message 里只列前几条，完整列表放在 extra.problems。"""
    text = "；".join(problems[:limit])
    if len(problems) > limit:
        text += "（共 %d 个问题）" % len(problems)
    return text


class BatchesOps:
    """二期动作的实现；使用方只关心返回的 dict。"""

    def __init__(self, cfg, paths, runner, logger=None, now_fn=util_now,
                 running_services=None, pack_running=None,
                 on_batches_changed=None, on_excluded_changed=None,
                 on_skip_changed=None, tree_scan=None):
        self.cfg = cfg
        self.paths = paths
        self.runner = runner
        self.logger = logger
        self.now_fn = now_fn
        self.running_services = running_services
        self.pack_running = pack_running
        self.on_batches_changed = on_batches_changed
        self.on_excluded_changed = on_excluded_changed
        self.on_skip_changed = on_skip_changed
        self.tree_scan = tree_scan

    # -- 公共小工具 -----------------------------------------------------
    @property
    def batches_path(self):
        return os.path.join(self.cfg.packer_dir, "batches.json")

    @property
    def compose_path(self):
        return os.path.join(self.cfg.nasbackup_dir, "compose.yaml")

    def _current_batches(self):
        return read_json(self.batches_path, None)

    def _uploaded(self):
        return read_uploaded(os.path.join(self.cfg.staging_state_dir, "uploaded.jsonl"))

    def current_version(self):
        return current_version_id(self.paths)

    def _pack_busy(self):
        if self.pack_running is not None:
            try:
                if self.pack_running():
                    return "打包正在进行，稍后再试"
            except Exception:  # noqa: BLE001 - 判断失败时继续看 docker ps
                pass
        if self.running_services is not None:
            try:
                services = self.running_services() or {}
            except Exception:  # noqa: BLE001 - 查不到就当没在跑，后续命令仍会失败
                services = {}
            if services.get("packer"):
                return "打包正在进行，稍后再试"
        return None

    def _refresh_batches(self):
        self._safe_refresh(self.on_batches_changed)
        self._safe_refresh(self.tree_scan)

    def _safe_refresh(self, fn):
        if fn is None:
            return
        try:
            fn()
        except Exception:  # noqa: BLE001 - 状态刷新失败不能影响已完成的写操作
            if self.logger is not None:
                self.logger.exception("刷新状态失败")

    def _problems(self, batches, current=None, uploaded=None):
        problems = static_problems(batches)
        if problems:
            return problems
        if current is None:
            current = self._current_batches()
        if uploaded is None:
            uploaded = self._uploaded()
        problems.extend(delta_problems(batches, current, set(uploaded), self.cfg.volume_dir))
        return problems

    # -- 打包前校验（未上传的包逐个 dry-run） ---------------------------
    def dry_run_check(self, batches):
        """对每个未上传的包跑一次 `pack.py full --dry-run --allow-pending`。

        不能用 `pack.py plan`：它会检查**所有**包（含已上传的 photo-01~03），那些包
        的源路径在照片整理后大量失效，plan 在现网永远失败。已上传的包只校验"内容与
        当前一致"（delta_problems 已经覆盖），不再查路径。

        返回 (问题列表, 输出尾巴, 实际跑了几个包)。全部退出 0 才算通过。
        """
        uploaded = set(self._uploaded())
        full = batches.get("full") if isinstance(batches.get("full"), dict) else {}
        names = [name for name in full if name not in uploaded]
        if not names:
            return [], "", 0
        uid, gid = _stat_owner(self.batches_path)
        draft = os.path.join(self.cfg.packer_dir, DRAFT_FILENAME)
        try:
            _write_owned_text(draft, json_text(batches) + "\n", uid, gid, mode=0o600)
        except OSError as exc:
            return ["写草稿 %s 失败：%s" % (draft, exc)], "", 0
        problems = []
        output = ""
        checked = 0
        try:
            for name in names:
                args = [self.cfg.docker_bin(), "compose", "run", "--rm", "-T",
                        "packer", "python3", "/app/pack.py", "full", "--dry-run",
                        "--allow-pending", "--batches", PLAN_CONTAINER_DRAFT, name]
                result = self.runner.run(args, cwd=self.cfg.nasbackup_dir,
                                         timeout=DRY_RUN_TIMEOUT)
                output = "\n".join(redact_lines(result.text().splitlines()[-50:]))
                checked += 1
                if result.timed_out:
                    problems.append("包 %s 的 dry-run 超时（%d 秒）"
                                    % (name, DRY_RUN_TIMEOUT))
                    break
                if not result.ok:
                    problems.append("包 %s 的 dry-run 校验失败（退出码 %s）"
                                    % (name, result.rc))
                    break
        finally:
            try:
                os.remove(draft)
            except OSError:
                pass
        return problems, output, checked

    # -- validate -------------------------------------------------------
    def validate_batches(self, batches):
        if not isinstance(batches, dict):
            return _rejected("batches 必须是对象")
        problems = self._problems(batches)
        if problems:
            return _rejected("校验未通过：%s" % _summarize_problems(problems),
                             problems=problems)
        run_problems, output, checked = self.dry_run_check(batches)
        if run_problems:
            return _rejected("；".join(run_problems), problems=run_problems,
                             output=output)
        packages = batches.get("full") if isinstance(batches.get("full"), dict) else {}
        entries = sum(len(value) for value in packages.values() if isinstance(value, list))
        if checked:
            message = ("校验通过：%d 个包、%d 个条目；%d 个待打包包 dry-run 通过"
                       % (len(packages), entries, checked))
        else:
            message = "校验通过：没有需要打包的包（其余都已上传）"
        return _done(message, problems=[], output=output)

    # -- apply ----------------------------------------------------------
    def apply_batches(self, batches, base_version):
        current = self._current_batches()
        if not isinstance(current, dict):
            return _rejected("没有找到 batches.json，不能应用")
        busy = self._pack_busy()
        if busy:
            return _rejected(busy)
        version = current_version_id(self.paths)
        if base_version != version:
            return _rejected("版本已变化（当前 %s），请刷新后重试" % (version or "无版本"),
                             problems=["base_version=%s, current=%s"
                                       % (base_version, version)])
        problems = self._problems(batches, current=current)
        if problems:
            return _rejected("校验未通过：%s" % _summarize_problems(problems),
                             problems=problems)
        run_problems, output, _checked = self.dry_run_check(batches)
        if run_problems:
            return _rejected("；".join(run_problems), problems=run_problems,
                             output=output)
        summary = diff_summary(current, batches)
        try:
            new_id = self._backup_batches(summary, by="agent")
            self._write_batches(batches, current)
        except OSError as exc:
            return _failed("应用失败：%s" % exc)
        self._refresh_batches()
        self._log("已应用打包规则，版本 %s（%s）", new_id, summary)
        packages = batches.get("full") if isinstance(batches.get("full"), dict) else {}
        return _done("已应用打包规则：%s（%d 个包，新版本 %s）"
                     % (summary, len(packages), new_id),
                     version=new_id, summary=summary, output=output)

    # -- rollback -------------------------------------------------------
    def rollback_batches(self, version):
        if not isinstance(version, str) or not VERSION_RE.match(version):
            return _rejected("版本号格式应为 YYYYMMDD-HHMMSS")
        target = os.path.join(self.paths.backups_dir, BACKUP_PREFIX + version)
        if not os.path.isfile(target):
            return _rejected("没有这个版本：%s" % version)
        try:
            raw = _copy_bytes(target)
            batches = json.loads(raw.decode("utf-8"))
        except (OSError, ValueError, UnicodeDecodeError) as exc:
            return _rejected("版本文件读不了或已损坏：%s" % exc)
        if not isinstance(batches, dict):
            return _rejected("版本文件不是 JSON 对象")
        busy = self._pack_busy()
        if busy:
            return _rejected(busy)
        current = self._current_batches()
        problems = self._problems(batches, current=current)
        if problems:
            return _rejected("该版本不能回滚：%s" % _summarize_problems(problems),
                             problems=problems)
        run_problems, output, _checked = self.dry_run_check(batches)
        if run_problems:
            return _rejected("；".join(run_problems), problems=run_problems,
                             output=output)
        summary = "回滚到 %s" % version
        try:
            new_id = self._backup_batches(summary, by="manual")
            self._write_batches_bytes(raw, current)
        except OSError as exc:
            return _failed("回滚失败：%s" % exc)
        self._refresh_batches()
        self._log("已回滚到版本 %s，当前版本 %s", version, new_id)
        return _done("已回滚到 %s（新版本 %s）" % (version, new_id),
                     version=new_id, summary=summary, output=output)

    # -- set_share_mounted ---------------------------------------------
    def set_share_mounted(self, share, mounted):
        problem = _share_problem(share)
        if problem:
            return _rejected(problem)
        busy = self._pack_busy()
        if busy:
            return _rejected(busy)
        current = self._current_batches()
        if not isinstance(current, dict):
            return _rejected("没有找到 batches.json，不能修改共享")
        try:
            with open(self.compose_path, "r", encoding="utf-8", newline="") as fh:
                compose_text = fh.read()
        except OSError as exc:
            return _rejected("读不到 %s：%s" % (self.compose_path, exc))
        expected = "%s:/data/%s:ro" % (
            self.cfg.volume_dir.replace("\\", "/").rstrip("/") + "/" + share, share)
        new_text, changed, error = edit_packer_volume(compose_text, expected, mounted)
        if error:
            return _rejected(error)

        shares = current.get("shares") if isinstance(current.get("shares"), list) else []
        shares = [str(item) for item in shares]
        if mounted:
            if not os.path.isdir(os.path.join(self.cfg.volume_dir, share)):
                return _rejected("共享目录不存在：%s" % share)
            new_shares = shares if share in shares else shares + [share]
        else:
            new_shares = [item for item in shares if item != share]
        new_batches = dict(current)
        new_batches["shares"] = new_shares
        if not changed and new_shares == shares:
            return _done("共享 %s 已经是%s状态" % (share, "挂载" if mounted else "未挂载"))

        problems = self._problems(new_batches, current=current)
        if problems:
            return _rejected("不能%s共享 %s：%s" % ("挂载" if mounted else "移除", share,
                                                 problems[0]),
                             problems=problems)

        summary = ("加共享 %s" if mounted else "移除共享 %s") % share
        compose_backup_id = None
        try:
            compose_backup_id = self._backup_compose()
        except OSError as exc:
            return _failed("备份 compose.yaml 失败：%s" % exc)
        compose_uid, compose_gid = _stat_owner(self.compose_path)
        compose_mode = _stat_mode(self.compose_path)
        try:
            _write_owned_text(self.compose_path, new_text, compose_uid, compose_gid,
                              mode=compose_mode)
            result = self.runner.run(
                [self.cfg.docker_bin(), "compose", "config", "-q"],
                cwd=self.cfg.nasbackup_dir, timeout=COMPOSE_TIMEOUT)
            if not result.ok:
                detail = "\n".join(redact_lines(result.text().strip().splitlines()[-5:]))
                self._restore_compose(compose_text)
                return _failed("docker compose config 校验失败：%s" % (detail or result.rc))
            new_id = self._backup_batches(summary, by="agent")
            self._write_batches(new_batches, current)
        except OSError as exc:
            self._restore_compose(compose_text)
            return _failed("修改共享失败：%s" % exc)
        self._refresh_batches()
        self._log("共享 %s %s，当前版本 %s", share, "已挂载" if mounted else "已移除", new_id)
        return _done("共享 %s 已%s（compose 备份 %s，新版本 %s）"
                     % (share, "挂载" if mounted else "移除", compose_backup_id, new_id),
                     version=new_id, compose_backup=compose_backup_id, summary=summary)

    # -- set_excluded ---------------------------------------------------
    def set_excluded(self, path, excluded):
        problem = _path_problem(path, "路径")
        if problem:
            return _rejected(problem)
        path = path.strip()
        state_path = os.path.join(self.paths.state_dir, "excluded.json")
        values = read_name_set(state_path, "paths")
        if excluded:
            values.add(path)
        else:
            values.discard(path)
        payload = {"paths": sorted(values)}
        write_json_if_changed(state_path, payload)
        self._safe_refresh(self.on_excluded_changed)
        self._safe_refresh(self.tree_scan)
        self._log("%s不备份：%s", "标记" if excluded else "取消", path)
        return _done("已%s不备份：%s" % ("标记" if excluded else "取消标记", path))

    # -- skip_package ---------------------------------------------------
    def skip_package(self, package, skip):
        problem = _package_problem(package)
        if problem:
            return _rejected(problem)
        current = self._current_batches()
        known = set()
        if isinstance(current, dict):
            for section in ("full", "inc"):
                block = current.get(section)
                if isinstance(block, dict):
                    known.update(str(name) for name in block)
        known.update(self._uploaded())
        if package not in known:
            return _rejected("没有这个包：%s" % package)
        state_path = os.path.join(self.paths.state_dir, "skipped.json")
        values = read_name_set(state_path, "packages")
        if skip:
            values.add(package)
        else:
            values.discard(package)
        write_json_if_changed(state_path, {"packages": sorted(values)})
        self._safe_refresh(self.on_skip_changed)
        self._log("%s包 %s", "跳过" if skip else "取消跳过", package)
        return _done("已%s包 %s" % ("跳过" if skip else "取消跳过", package))

    # -- 文件操作 -------------------------------------------------------
    def _backup_batches(self, summary, by):
        when = self.now_fn()
        version_id = next_version_id(self.paths, when)
        target = os.path.join(self.paths.backups_dir, BACKUP_PREFIX + version_id)
        data = _copy_bytes(self.batches_path)
        _write_owned_bytes(target, data, *_stat_owner(self.batches_path), mode=0o644)
        meta = bc_versions.load_meta(self.paths)
        meta["versions"][version_id] = {
            "by": by if by in ("agent", "manual") else "manual",
            "summary": summary,
            "at": iso(when),
        }
        self._prune_backups(BACKUP_PREFIX, meta=meta)
        write_json_if_changed(bc_versions.meta_path(self.paths), meta)
        return version_id

    def _write_batches(self, batches, current):
        uid, gid = _stat_owner(self.batches_path)
        _write_owned_text(self.batches_path, json_text(batches) + "\n", uid, gid,
                          mode=0o600)

    def _write_batches_bytes(self, raw, current):
        uid, gid = _stat_owner(self.batches_path)
        _write_owned_bytes(self.batches_path, raw, uid, gid, mode=0o600)

    def _backup_compose(self):
        when = self.now_fn()
        version_id = _next_plain_id(self.paths.backups_dir, COMPOSE_PREFIX, when)
        target = os.path.join(self.paths.backups_dir, COMPOSE_PREFIX + version_id)
        data = _copy_bytes(self.compose_path)
        uid, gid = _stat_owner(self.compose_path)
        _write_owned_bytes(target, data, uid, gid, mode=0o644)
        self._prune_backups(COMPOSE_PREFIX)
        return version_id

    def _prune_backups(self, prefix, meta=None):
        """每类历史版本只留最近 30 份（按 id 排序，删最旧的）。"""
        ids = sorted(existing_ids(self.paths.backups_dir, prefix))
        removed = ids[:-BACKUP_KEEP] if len(ids) > BACKUP_KEEP else []
        for old in removed:
            try:
                os.remove(os.path.join(self.paths.backups_dir, prefix + old))
            except OSError:
                continue
            if meta is not None:
                meta.get("versions", {}).pop(old, None)
        return removed

    def _restore_compose(self, text):
        try:
            uid, gid = _stat_owner(self.compose_path)
            _write_owned_text(self.compose_path, text, uid, gid,
                              mode=_stat_mode(self.compose_path))
        except OSError:
            if self.logger is not None:
                self.logger.exception("还原 compose.yaml 失败")

    # -- 日志 -----------------------------------------------------------
    def _log(self, message, *args):
        if self.logger is not None:
            self.logger.info(message, *args)


# ---------------------------------------------------------------------------
# 返回结构
# ---------------------------------------------------------------------------


def _done(message, **extra):
    return {"status": "done", "message": message, "extra": extra}


def _rejected(message, **extra):
    return {"status": "rejected", "message": message, "extra": extra}


def _failed(message, **extra):
    return {"status": "failed", "message": message, "extra": extra}
