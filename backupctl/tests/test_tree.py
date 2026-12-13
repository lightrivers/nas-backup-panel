import json
import os
import tempfile
import unittest

import helpers

import bc_tree
import schema


def _entries_from_batches(layout):
    with open(os.path.join(layout["packer"], "batches.json"), "r", encoding="utf-8") as fh:
        batches = json.load(fh)
    entries = []
    for name, paths in batches["full"].items():
        for entry in paths:
            entries.append({"package": name, "entry": entry})
    return batches, entries


def _find_node(shares, path):
    def walk(node):
        if node.get("name") == path or node.get("path") == path:
            return node
        for child in node.get("children") or []:
            found = walk(child)
            if found is not None:
                return found
        return None

    for share in shares:
        found = walk(share)
        if found is not None:
            return found
    return None


class TreeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp()
        cls.layout = helpers.build_fake_nas(cls.tmp)
        cls.batches, cls.entries = _entries_from_batches(cls.layout)
        cls.cfg = helpers.write_config(cls.tmp, cls.layout)
        cls.uploaded = {"full-photo-01", "full-photo-02", "full-photo-03"}
        cls.scanner = bc_tree.TreeScanner(
            cls.cfg, cls.entries, cls.uploaded, cls.batches["shares"], [],
            now_fn=lambda: helpers.FIXED_NOW, runner=helpers.FakeRunner(), nice=False)
        cls.tree, cls.stats = cls.scanner.scan()

    @classmethod
    def tearDownClass(cls):
        import shutil
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_schema(self):
        schema.tree(self.tree)

    def test_shares_list(self):
        names = [share["name"] for share in self.tree["shares"]]
        self.assertIn("photo", names)
        self.assertIn("ideas", names)
        self.assertIn("homes", names)
        self.assertNotIn("docker", names)
        self.assertNotIn("backup_staging", names)
        self.assertNotIn("#recycle", names)

    def test_share_coverage(self):
        photo = _find_node(self.tree["shares"], "photo")
        self.assertEqual(photo["coverage"], "partial")
        self.assertIsNotNone(photo["children"])
        self.assertTrue(photo["mounted_in_packer"])
        game = _find_node(self.tree["shares"], "ideas")
        self.assertEqual(game["coverage"], "uncovered")
        self.assertFalse(game["mounted_in_packer"])

    def test_children_rules(self):
        shw = _find_node(self.tree["shares"], "photo/album_a")
        self.assertEqual(shw["coverage"], "covered")
        self.assertIsNone(shw["children"])
        photo = _find_node(self.tree["shares"], "photo")
        first_level = [child["path"] for child in photo["children"]]
        self.assertIn("photo/album_a", first_level)
        self.assertIn("photo/gallery", first_level)

    def test_missing_and_candidates(self):
        missing = self.tree["missing_entries"]
        self.assertTrue(any(item["package"] == "full-photo-04" for item in missing))
        record = [item for item in missing
                  if item["entry"] == "photo/gallery/2020-2024_archive/20200721_trip"][0]
        self.assertIn("photo/gallery/2020/20200721_trip", record["candidates"])

    def test_uploaded_packages_not_missing(self):
        for item in self.tree["missing_entries"]:
            self.assertNotIn(item["package"], self.uploaded)

    def test_uncovered(self):
        paths = [item["path"] for item in self.tree["uncovered"]]
        self.assertIn("ideas", paths)
        self.assertIn("homes", paths)
        self.assertIn("photo/gallery/2026_new", paths)
        kinds = {item["path"]: item["kind"] for item in self.tree["uncovered"]}
        self.assertEqual(kinds["photo/gallery/2026_new"], "dir")

    def test_skipped_dirs_not_counted(self):
        for path in self.stats:
            self.assertNotIn("@eaDir", path)
        photo = _find_node(self.tree["shares"], "photo")
        expected_bytes, expected_files = bc_tree_module_dir_size(
            os.path.join(self.layout["volume"], "photo"))
        self.assertEqual(photo["bytes"], expected_bytes)
        self.assertEqual(photo["files"], expected_files)
        self.assertLess(photo["bytes"], expected_bytes + 100000)

    def test_flatten_and_entry_size(self):
        flat = bc_tree.flatten_stats(self.tree)
        self.assertIn("photo/album_a", flat)
        self.assertEqual(flat["photo/album_a"], self.stats["photo/album_a"])
        size = bc_tree.entry_size(flat, "photo/album_a")
        self.assertEqual(size, flat["photo/album_a"])
        # 没有精确统计就是 None，不再拿祖先目录的大小顶替
        self.assertIsNone(bc_tree.entry_size(flat, "不存在/路径"))
        self.assertIsNone(bc_tree.entry_size(flat, "photo/Thumbs.db"))

    def test_file_entry_has_exact_size(self):
        entry = "photo/Thumbs.db"
        self.assertIn(entry, [item["entry"] for item in self.entries])
        expected = os.path.getsize(os.path.join(self.layout["volume"], "photo",
                                                "Thumbs.db"))
        sizes = self.scanner.entry_stats()
        self.assertEqual(sizes[entry], (expected, 1))
        self.assertEqual(bc_tree.entry_size(self.stats, entry), (expected, 1))
        # 不再把 photo 整棵共享的大小当成这个文件
        self.assertLess(expected, self.stats["photo"][0])

    def test_every_entry_has_exact_stats(self):
        sizes = self.scanner.entry_stats()
        for item in self.entries:
            entry = item["entry"]
            target = os.path.join(self.layout["volume"], *entry.split("/"))
            if not os.path.exists(target):
                self.assertNotIn(entry, sizes, entry)  # 失效路径没有统计
                continue
            self.assertIn(entry, sizes, entry)
            if os.path.isfile(target):
                self.assertEqual(sizes[entry][1], 1, entry)
            else:
                self.assertGreaterEqual(sizes[entry][1], 0, entry)

    def test_entry_size_not_ancestor(self):
        # 未展开目录下的一个普通子路径，没有精确统计 → None
        node = _find_node(self.tree["shares"], "photo/gallery/2020-2024_archive")
        self.assertIsNotNone(node)
        self.assertIsNone(bc_tree.entry_size(self.stats,
                                             "photo/gallery/2020-2024_archive/sample.jpg"))

    def test_full_data_02_estimate_is_exact_sum(self):
        """full-data-02 多数条目是courses 下的文件：估算必须等于逐条目精确和。"""
        entries = [item["entry"] for item in self.entries
                   if item["package"] == "full-data-02"]
        self.assertTrue(entries)
        expected = 0
        file_entries = 0
        for entry in entries:
            target = os.path.join(self.layout["volume"], *entry.split("/"))
            if os.path.isfile(target):
                expected += os.path.getsize(target)
                file_entries += 1
            elif os.path.isdir(target):
                expected += bc_tree_module_dir_size(target)[0]
        self.assertGreater(file_entries, 0, "full-data-02 应该有条目是文件")
        total_bytes = 0
        for entry in entries:
            size = bc_tree.entry_size(self.stats, entry)
            self.assertIsNotNone(size, entry)
            total_bytes += size[0]
        self.assertEqual(total_bytes, expected)
        # 不是整棵共享的大小（photo 那棵是几百 MB 级）
        self.assertLess(total_bytes, 10 ** 9)

    def test_excluded_share(self):
        scanner = bc_tree.TreeScanner(
            self.cfg, self.entries, self.uploaded, self.batches["shares"], ["ideas"],
            now_fn=lambda: helpers.FIXED_NOW, runner=helpers.FakeRunner(), nice=False)
        tree, _stats = scanner.scan()
        game = _find_node(tree["shares"], "ideas")
        self.assertEqual(game["coverage"], "excluded")
        self.assertTrue(game["excluded_by_user"])
        self.assertNotIn("ideas", [item["path"] for item in tree["uncovered"]])

    def test_timeout(self):
        scanner = bc_tree.TreeScanner(
            self.cfg, self.entries, self.uploaded, self.batches["shares"], [],
            now_fn=lambda: helpers.FIXED_NOW, runner=helpers.FakeRunner(), nice=False,
            deadline_seconds=-1)
        scanner._check_every = 1
        with self.assertRaises(bc_tree.TreeScanTimeout):
            scanner.scan()

    def test_uncovered_dir_children_null(self):
        node = _find_node(self.tree["shares"], "photo/gallery/2026_new")
        self.assertEqual(node["coverage"], "uncovered")
        self.assertIsNone(node["children"])


def bc_tree_module_dir_size(path):
    skip = ("@eaDir", "#recycle", "#snapshot", "@tmp", "_restore_tmp", "_待定")
    from bc_util import dir_size
    return dir_size(path, skip_names=skip)


if __name__ == "__main__":
    unittest.main()
