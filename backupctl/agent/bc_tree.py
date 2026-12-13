"""共享目录树扫描、覆盖检查、失效路径与候选。

规则见接口约定 §2.5：
- 共享 = /volume1 下一级目录，排除 @*、#* 和 config.system_dirs。
- 树只展开 partial 节点的子节点；covered/uncovered/excluded 的 children 为 null。
  每个共享的第一层子目录总是列出。
- 跳过 pack.py 也会跳过的目录名（大小不计入）。
- 单次扫描超过 30 分钟中止（抛 TreeScanTimeout，由调用方告警）。
"""
from __future__ import annotations

import os
import time

from bc_util import TZ, iso, now as util_now

SKIP_DIR_NAMES = ("@eaDir", "#recycle", "#snapshot", "@tmp", "_restore_tmp", "_待定")
SKIP_DIR_PREFIXES = ("_failed_",)


class TreeScanTimeout(Exception):
    pass


def _is_skipped_dir(name):
    if name in SKIP_DIR_NAMES:
        return True
    return any(name.startswith(prefix) for prefix in SKIP_DIR_PREFIXES)


def _join_rel(*parts):
    return "/".join(part.strip("/") for part in parts if part)


def _abs(root, rel):
    return os.path.join(root, *rel.split("/")) if rel else root


class TreeScanner:
    def __init__(self, cfg, entries, uploaded_packages, mounted_shares,
                 excluded_paths, now_fn=util_now, runner=None, logger=None,
                 deadline_seconds=1800, nice=True, inc_estimator=None):
        self.cfg = cfg
        self.volume = cfg.volume_dir
        self.now_fn = now_fn
        self.runner = runner
        self.logger = logger
        self.deadline_seconds = deadline_seconds
        self.deadline = None
        self.nice = nice
        # 四期：月度增量估算（鸭子类型，只要有 add(share, ctime, size)）。
        # 目录树本来就要 stat 每个文件，顺手用同一个 stat 累加，不额外扫盘。
        self.inc_estimator = inc_estimator
        # entries: [{"package":..., "entry":...}]；uploaded_packages: 已上传包名集合
        self.entries = entries
        self.uploaded = set(uploaded_packages)
        self.mounted_shares = set(mounted_shares or [])
        self.excluded = [path.strip("/") for path in (excluded_paths or []) if path]
        self.entry_packages = {}
        for item in entries:
            entry = item["entry"].strip("/")
            self.entry_packages.setdefault(entry, [])
            if item["package"] not in self.entry_packages[entry]:
                self.entry_packages[entry].append(item["package"])
        self.entry_paths = sorted(self.entry_packages)
        self.entry_set = set(self.entry_paths)
        self.entry_sizes = {}   # 条目 -> (bytes, files)，文件/目录都精确记录
        self._stats = {}
        self._wanted = {}       # basename -> [missing entry records]
        self._candidates = {}   # basename -> [rel paths]
        self.missing = []
        self._tick = 0
        self._check_every = 200

    # --- 公共入口 -----------------------------------------------------
    def scan(self):
        started = time.time()
        self.deadline = started + self.deadline_seconds
        self._lower_priority()
        shares = self._list_shares()
        self._prepare_missing(shares)
        share_nodes = []
        for name in shares:
            abs_path = os.path.join(self.volume, name)
            node = self._walk_share(name, abs_path)
            share_nodes.append(node)
        uncovered = self._collect_uncovered(share_nodes)
        result = {
            "schema": 1,
            "generated_at": iso(self.now_fn()),
            "scan_seconds": int(time.time() - started),
            "shares": share_nodes,
            "missing_entries": self.missing,
            "uncovered": uncovered,
        }
        return result, self._stats

    def stats(self):
        return dict(self._stats)

    def entry_stats(self):
        """batches 条目（文件或目录）的精确 (bytes, files)；没扫到的条目不在里面。"""
        return dict(self.entry_sizes)

    # --- 覆盖判定 -----------------------------------------------------
    def coverage_for(self, rel):
        """返回 (coverage, 包名列表)。"""
        if not rel:
            return "partial", []
        if rel in self.entry_packages:
            return "covered", list(self.entry_packages[rel])
        if self._has_ancestor_entry(rel):
            return "covered", []
        if self._has_descendant_entry(rel):
            return "partial", []
        if self._is_excluded(rel):
            return "excluded", []
        return "uncovered", []

    def _has_ancestor_entry(self, rel):
        parts = rel.split("/")
        for index in range(1, len(parts)):
            if "/".join(parts[:index]) in self.entry_packages:
                return True
        return False

    def _has_descendant_entry(self, rel):
        prefix = rel + "/"
        for entry in self.entry_paths:
            if entry.startswith(prefix):
                return True
        return False

    def _is_excluded(self, rel):
        for path in self.excluded:
            if rel == path or rel.startswith(path + "/"):
                return True
        return False

    # --- 扫描 ---------------------------------------------------------
    def _list_shares(self):
        system = set(self.cfg.raw.get("system_dirs") or [])
        names = []
        try:
            entries = sorted(os.scandir(self.volume), key=lambda entry: entry.name)
        except OSError:
            return []
        for entry in entries:
            try:
                if not entry.is_dir(follow_symlinks=False):
                    continue
            except OSError:
                continue
            name = entry.name
            if name.startswith("@") or name.startswith("#"):
                continue
            if name in system:
                continue
            names.append(name)
        return names

    def _prepare_missing(self, shares):
        """先查未上传包的条目是否存在，记下要找的名字；候选在扫描时顺手收集。"""
        for item in self.entries:
            package = item["package"]
            entry = item["entry"].strip("/")
            if not entry or package in self.uploaded:
                continue
            if os.path.exists(_abs(self.volume, entry)):
                continue
            share = entry.split("/")[0]
            record = {"package": package, "entry": entry, "candidates": []}
            self.missing.append(record)
            basename = entry.rsplit("/", 1)[-1]
            self._wanted.setdefault(share, {}).setdefault(basename, []).append(record)
            self._candidates.setdefault(basename, [])

    def _walk_share(self, name, abs_path):
        coverage, packages = self.coverage_for(name)
        node = self._walk_node(name, abs_path, depth=0, expand_always=True, share=name)
        result = {
            "name": name,
            "mounted_in_packer": name in self.mounted_shares,
            "excluded_by_user": self._is_excluded(name),
            "bytes": node["bytes"],
            "files": node["files"],
            "coverage": coverage,
            "children": node["children"],
        }
        self._stats[name] = (node["bytes"], node["files"])
        return result

    def _walk_node(self, rel, abs_path, depth, expand_always, share):
        self._bump()
        own_bytes = 0
        own_files = 0
        subdirs = []
        try:
            entries = list(os.scandir(abs_path))
        except OSError:
            entries = []
        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    if _is_skipped_dir(entry.name):
                        continue
                    subdirs.append(entry)
                    self._note_candidate(share, depth + 1, _join_rel(rel, entry.name), entry.name)
                elif entry.is_file(follow_symlinks=False):
                    own_files += 1
                    file_rel = _join_rel(rel, entry.name)
                    try:
                        info = entry.stat(follow_symlinks=False)
                        size = info.st_size
                    except OSError:
                        info = None
                        size = None
                    if size is not None:
                        own_bytes += size
                        # 条目本身是文件时也要精确记下它的大小（树里不展示文件节点）
                        if file_rel in self.entry_set:
                            self._stats[file_rel] = (size, 1)
                            self.entry_sizes[file_rel] = (size, 1)
                        if self.inc_estimator is not None:
                            try:
                                self.inc_estimator.add(share, info.st_ctime, size)
                            except (AttributeError, TypeError, ValueError):
                                pass
                    self._note_candidate(share, depth + 1, file_rel, entry.name)
                    self._bump()
            except OSError:
                continue
        coverage, packages = self.coverage_for(rel)
        expand = expand_always or coverage == "partial"
        children = []
        total_bytes = own_bytes
        total_files = own_files
        for entry in sorted(subdirs, key=lambda item: item.name):
            child_rel = _join_rel(rel, entry.name)
            child = self._walk_node(child_rel, entry.path, depth + 1, False, share)
            total_bytes += child["bytes"]
            total_files += child["files"]
            if expand:
                children.append(child)
        if rel != share:
            self._stats[rel] = (total_bytes, total_files)
        if rel in self.entry_set:
            # 条目（目录）精确大小：不管这个节点是否展开，都记下来。
            self.entry_sizes[rel] = (total_bytes, total_files)
        node = {
            "path": rel,
            "bytes": total_bytes,
            "files": total_files,
            "coverage": coverage,
            "packages": packages,
            "children": children if expand else None,
        }
        if rel == share:
            node["name"] = share
        return node

    def _note_candidate(self, share, depth, rel, name):
        """记录与失效条目同名的目录/文件（同一共享内、深度 ≤ 8、最多 5 个）。"""
        wanted = self._wanted.get(share)
        if not wanted or name not in wanted or depth > 8:
            return
        paths = self._candidates.setdefault(name, [])
        if len(paths) >= 5:
            return
        if rel not in paths:
            paths.append(rel)

    def _collect_uncovered(self, share_nodes):
        uncovered = []
        share_uncovered = set()
        for node in share_nodes:
            if node["coverage"] == "uncovered" and not node["excluded_by_user"]:
                uncovered.append({"path": node["name"], "bytes": node["bytes"],
                                  "files": node["files"], "kind": "share"})
                share_uncovered.add(node["name"])
        # 已覆盖/部分覆盖的共享里，找第一层"整棵没进包"的目录
        def walk(node, share, parent_expandable):
            children = node.get("children") or []
            for child in children:
                if child["coverage"] == "uncovered" and not self._is_excluded(child["path"]):
                    uncovered.append({"path": child["path"], "bytes": child["bytes"],
                                      "files": child["files"], "kind": "dir"})
                elif child["coverage"] == "partial":
                    walk(child, share, True)
        for node in share_nodes:
            if node["name"] in share_uncovered:
                continue
            walk(node, node["name"], True)
        # 补候选（候选在缺失条目所在共享里找；路径替换成真实路径）
        for record in self.missing:
            candidates = self._pick_candidates(record["entry"])
            record["candidates"] = candidates[:5]
        return uncovered

    def _pick_candidates(self, missing_entry):
        basename = missing_entry.rsplit("/", 1)[-1]
        share = missing_entry.split("/")[0]
        found = []
        for path in self._candidates.get(basename, []):
            if path == missing_entry:
                continue
            if path.startswith(share + "/") or share == path:
                found.append(path)
        return found

    # --- 杂项 ---------------------------------------------------------
    def _bump(self):
        self._tick += 1
        if self._tick % self._check_every == 0:
            if self.deadline is not None and time.time() > self.deadline:
                raise TreeScanTimeout("树扫描超过 %d 秒，已中止" % self.deadline_seconds)

    def _lower_priority(self):
        if not self.nice:
            return
        try:
            os.nice(19)
        except (AttributeError, OSError):
            pass
        if self.runner is not None and os.name == "posix":
            try:
                self.runner.run(["ionice", "-c3", "-p", str(os.getpid())], timeout=10)
            except Exception:  # noqa: BLE001 - 低优先级只是尽力而为
                pass


def flatten_stats(tree):
    """把 tree.json 的 shares 展平成 {path: (bytes, files)}，重启后估算包大小用。"""
    stats = {}

    def walk(node):
        path = node.get("path") or node.get("name")
        stats[path] = (node.get("bytes") or 0, node.get("files") or 0)
        for child in node.get("children") or []:
            walk(child)

    for share in tree.get("shares") or []:
        walk(share)
    return stats


def entry_size(stats, entry):
    """条目（文件或目录）的精确 (bytes, files)；没有精确值返回 None。

    不能用祖先目录的大小顶替：条目落在未展开节点下时祖先包含别的目录，
    会把 full-data-02 这种包估算成整棵共享的大小（NAS 上曾误估 2.6 TB）。
    """
    entry = entry.strip("/")
    value = stats.get(entry)
    return value if value is not None else None
