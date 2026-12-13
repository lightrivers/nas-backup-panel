"""二期纯逻辑：batches 校验、差异摘要、版本号、挑包。"""
import os
import tempfile
import unittest
from datetime import datetime

import helpers

import bc_batches
from bc_util import TZ

FIXED = datetime(2026, 11, 23, 14, 0, 0, tzinfo=TZ)


def good_batches():
    return {
        "shares": ["photo", "study"],
        "full": {
            "full-photo-01": ["photo/album_a", "photo/gallery"],
            "full-data-02": ["study/courses"],
        },
    }


class StaticValidationTests(unittest.TestCase):
    def test_good(self):
        self.assertEqual(bc_batches.static_problems(good_batches()), [])

    def test_bad_container(self):
        self.assertTrue(bc_batches.static_problems([]))
        self.assertTrue(bc_batches.static_problems(None))

    def test_shares(self):
        bad = good_batches()
        del bad["shares"]
        self.assertIn("shares", bc_batches.static_problems(bad)[0])
        bad["shares"] = ["photo", "photo"]
        self.assertTrue(any("重复" in item for item in bc_batches.static_problems(bad)))
        bad["shares"] = ["photo", "a/b"]
        self.assertTrue(any("斜杠" in item for item in bc_batches.static_problems(bad)))
        bad["shares"] = ["photo", 5]
        self.assertTrue(bc_batches.static_problems(bad))

    def test_package_names(self):
        for name in ("photo-01", "full-Photo-01", "full-", "full-a" * 20):
            bad = good_batches()
            bad["full"][name] = ["photo/album_a"]
            self.assertTrue(bc_batches.static_problems(bad), name)

    def test_entries(self):
        cases = [
            "/photo/album_a",
            "photo//album_a",
            "photo/../x",
            "photo/.",
            "photo\\album_a",
            "",
            "a" * 513,
            "Document/x",  # 第一段不在 shares
        ]
        for entry in cases:
            bad = good_batches()
            bad["full"]["full-photo-01"] = [entry]
            self.assertTrue(bc_batches.static_problems(bad), entry)

    def test_duplicate_and_overlap(self):
        bad = good_batches()
        bad["full"]["full-photo-01"] = ["photo/album_a", "photo/album_a"]
        self.assertTrue(any("重复" in item for item in bc_batches.static_problems(bad)))
        bad["full"]["full-photo-01"] = ["photo", "photo/album_a"]
        self.assertTrue(any("重叠" in item for item in bc_batches.static_problems(bad)))
        bad = good_batches()
        bad["full"]["full-data-02"] = ["photo/album_a/sub"]
        self.assertTrue(any("重叠" in item for item in bc_batches.static_problems(bad)))


class DeltaValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))
        self.volume = os.path.join(self.tmp, "volume1")
        self.layout = helpers.build_fake_nas(self.tmp)

    def test_uploaded_package_cannot_change_or_disappear(self):
        current = {
            "shares": ["photo"],
            "full": {"full-photo-01": ["photo/album_a"], "full-data-02": ["photo/gallery"]},
        }
        uploaded = {"full-photo-01"}
        bad = {
            "shares": ["photo"],
            "full": {"full-photo-01": ["photo/album_a", "photo/gallery"], "full-data-02": ["photo/gallery"]},
        }
        problems = bc_batches.delta_problems(bad, current, uploaded, self.volume)
        self.assertTrue(any("不能修改" in item for item in problems))
        bad = {"shares": ["photo"], "full": {"full-data-02": ["photo/gallery"]}}
        problems = bc_batches.delta_problems(bad, current, uploaded, self.volume)
        self.assertTrue(any("不能删除" in item for item in problems))

    def test_new_entry_must_exist_but_old_may_vanish(self):
        current = {
            "shares": ["photo"],
            "full": {"full-photo-05": ["photo/不存在的老目录"]},
        }
        same = {
            "shares": ["photo"],
            "full": {"full-photo-05": ["photo/不存在的老目录"]},
        }
        self.assertEqual(
            bc_batches.delta_problems(same, current, set(), self.volume), [])
        added_missing = {
            "shares": ["photo"],
            "full": {"full-photo-05": ["photo/不存在的老目录", "photo/也不存在"]},
        }
        problems = bc_batches.delta_problems(added_missing, current, set(), self.volume)
        self.assertTrue(any("不存在" in item for item in problems))
        added_ok = {
            "shares": ["photo"],
            "full": {"full-photo-05": ["photo/不存在的老目录", "photo/gallery"]},
        }
        self.assertEqual(
            bc_batches.delta_problems(added_ok, current, set(), self.volume), [])

    def test_new_package_entries_checked(self):
        current = {"shares": ["photo"], "full": {}}
        new = {"shares": ["photo"], "full": {"full-new-01": ["photo/gallery"]}}
        self.assertEqual(bc_batches.delta_problems(new, current, set(), self.volume), [])
        new["full"]["full-new-01"] = ["photo/没有这个"]
        self.assertTrue(bc_batches.delta_problems(new, current, set(), self.volume))


class DiffSummaryTests(unittest.TestCase):
    def test_no_change(self):
        current = good_batches()
        self.assertEqual(bc_batches.diff_summary(current, good_batches()), "规则无变化")

    def test_add_remove_entries(self):
        current = good_batches()
        new = good_batches()
        new["full"]["full-photo-01"] = ["photo/album_a"]
        summary = bc_batches.diff_summary(current, new)
        self.assertIn("full-photo-01 删 1 项", summary)
        new = good_batches()
        new["full"]["full-photo-01"] = ["photo/album_a", "photo/gallery", "photo/videos"]
        self.assertIn("full-photo-01 增 1 项", bc_batches.diff_summary(current, new))

    def test_packages_and_shares_and_order(self):
        current = good_batches()
        new = good_batches()
        new["full"]["full-new-01"] = ["photo/new_dir"]
        self.assertIn("新增包 full-new-01", bc_batches.diff_summary(current, new))
        new = good_batches()
        del new["full"]["full-data-02"]
        self.assertIn("删除包 full-data-02", bc_batches.diff_summary(current, new))
        new = good_batches()
        new["shares"] = ["photo", "study", "ideas"]
        self.assertIn("加共享 ideas", bc_batches.diff_summary(current, new))
        new["shares"] = ["photo"]
        self.assertIn("移除共享 study", bc_batches.diff_summary(current, new))
        new = good_batches()
        names = list(new["full"])
        new["full"] = {name: new["full"][name] for name in reversed(names)}
        self.assertIn("调整包顺序", bc_batches.diff_summary(current, new))

    def test_summary_truncated(self):
        current = {"shares": ["photo"], "full": {}}
        new = {"shares": ["photo"], "full": {}}
        for index in range(20):
            new["full"]["full-package-%02d" % index] = ["photo/a"]
        summary = bc_batches.diff_summary(current, new)
        self.assertLessEqual(len(summary), 120)


class VersionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))
        self.layout = helpers.build_fake_nas(self.tmp)
        import backupctl
        self.paths = backupctl.AgentPaths(self.layout["backupctl"])
        self.paths.ensure()

    def _touch(self, version):
        path = os.path.join(self.paths.backups_dir, "batches.json." + version)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("{}")

    def test_current_version_is_max(self):
        self.assertIsNone(bc_batches.current_version_id(self.paths))
        self._touch("20260101-000000")
        self._touch("20261123-120000")
        self._touch("20260202-000000")
        self.assertEqual(bc_batches.current_version_id(self.paths), "20261123-120000")

    def test_next_version_is_strictly_newer(self):
        self._touch("20261123-140000")
        self._touch("20261123-140001")
        version = bc_batches.next_version_id(self.paths, FIXED)
        self.assertEqual(version, "20261123-140002")
        self.assertGreater(version, "20261123-140001")
        # 时间退回过去也必须比现有版本新
        old = datetime(2026, 1, 1, 0, 0, 0, tzinfo=TZ)
        version2 = bc_batches.next_version_id(self.paths, old)
        self.assertGreater(version2, "20261123-140001")

    def test_compose_backup_id(self):
        self._touch("20260101-000000")
        self.assertEqual(bc_batches._next_plain_id(
            self.paths.backups_dir, "compose.yaml.", FIXED), "20261123-140000")
        with open(os.path.join(self.paths.backups_dir,
                               "compose.yaml.20261123-140000"), "w") as fh:
            fh.write("x")
        self.assertEqual(bc_batches._next_plain_id(
            self.paths.backups_dir, "compose.yaml.", FIXED), "20261123-140001")


class ComposeEditTests(unittest.TestCase):
    TEXT = (
        "services:\n"
        "  packer:\n"
        "    image: x\n"
        "    volumes:\n"
        "      - /volume1/photo:/data/photo:ro\n"
        "      - /volume1/docker/packer:/secrets/packer\n"
        "    security_opt:\n"
        "      - no-new-privileges\n"
        "  uploader:\n"
        "    volumes:\n"
        "      - /volume1/outbox:/outbox\n"
    )

    def test_add_line_only_in_packer(self):
        new, changed, error = bc_batches.edit_packer_volume(
            self.TEXT, "/volume1/homes:/data/homes:ro", True)
        self.assertTrue(changed)
        self.assertIsNone(error)
        self.assertIn("      - /volume1/homes:/data/homes:ro\n", new)
        # uploader 的 volumes 没被动过
        self.assertEqual(new.count("- /volume1/outbox:/outbox"), 1)
        # 位置在 packer volumes 的最后一行之后、security_opt 之前
        index = new.index("/volume1/homes")
        self.assertLess(index, new.index("security_opt"))

    def test_add_idempotent(self):
        new, changed, error = bc_batches.edit_packer_volume(
            self.TEXT, "/volume1/photo:/data/photo:ro", True)
        self.assertFalse(changed)
        self.assertIsNone(error)
        self.assertEqual(new, self.TEXT)

    def test_add_conflicting_mount(self):
        new, changed, error = bc_batches.edit_packer_volume(
            self.TEXT, "/volume1/photo:/data/other:ro", True)
        self.assertFalse(changed)
        self.assertIn("别的形式", error)

    def test_remove_line(self):
        new, changed, error = bc_batches.edit_packer_volume(
            self.TEXT, "/volume1/photo:/data/photo:ro", False)
        self.assertTrue(changed)
        self.assertIsNone(error)
        self.assertNotIn("/volume1/photo:", new)
        self.assertIn("/volume1/docker/packer:", new)
        self.assertIn("/volume1/outbox:", new)

    def test_remove_absent(self):
        new, changed, error = bc_batches.edit_packer_volume(
            self.TEXT, "/volume1/homes:/data/homes:ro", False)
        self.assertFalse(changed)
        self.assertIsNone(error)
        self.assertEqual(new, self.TEXT)

    def test_missing_packer_or_volumes(self):
        _new, changed, error = bc_batches.edit_packer_volume(
            "services:\n  uploader:\n    volumes:\n      - a\n", "x", True)
        self.assertFalse(changed)
        self.assertIn("packer", error)
        _new, changed, error = bc_batches.edit_packer_volume(
            "services:\n  packer:\n    image: x\n", "x", True)
        self.assertFalse(changed)
        self.assertIn("volumes", error)

    def test_crlf_preserved(self):
        text = self.TEXT.replace("\n", "\r\n")
        new, changed, _error = bc_batches.edit_packer_volume(
            text, "/volume1/homes:/data/homes:ro", True)
        self.assertTrue(changed)
        self.assertIn("      - /volume1/homes:/data/homes:ro\r\n", new)


class PackCandidateTests(unittest.TestCase):
    def packages(self, states):
        return [{"name": "pkg-%d" % index, "state": state}
                for index, state in enumerate(states)]

    def test_order_and_normal(self):
        packages = self.packages(["uploaded", "in_outbox", "to_pack", "to_pack"])
        name, skipped, reason = bc_batches.pack_candidate(packages)
        self.assertEqual(name, "pkg-2")
        self.assertEqual(skipped, [])
        self.assertIsNone(reason)

    def test_skip_states(self):
        packages = self.packages(
            ["uploaded", "packing", "uploading", "skipped", "to_pack"])
        name, skipped, _reason = bc_batches.pack_candidate(packages)
        self.assertEqual(name, "pkg-4")
        self.assertEqual(skipped, ["pkg-3"])

    def test_path_missing_auto_skip(self):
        packages = self.packages(["path_missing", "to_pack"])
        name, skipped, _reason = bc_batches.pack_candidate(packages, True)
        self.assertEqual(name, "pkg-1")
        self.assertEqual(skipped, ["pkg-0"])
        name, skipped, reason = bc_batches.pack_candidate(packages, False)
        self.assertEqual(name, "pkg-0")  # 一期看板显示“会打这个（可能失败）”
        self.assertEqual(skipped, ["pkg-0"])
        self.assertIsNone(reason)

    def test_failed_is_candidate(self):
        packages = self.packages(["failed"])
        self.assertEqual(bc_batches.pack_candidate(packages)[0], "pkg-0")

    def test_nothing_left(self):
        name, skipped, reason = bc_batches.pack_candidate(
            self.packages(["uploaded", "skipped", "path_missing"]))
        self.assertIsNone(name)
        self.assertEqual(skipped, ["pkg-1", "pkg-2"])
        self.assertIn("路径失效", reason)
        name, _skipped, reason = bc_batches.pack_candidate(
            self.packages(["uploaded"]))
        self.assertIsNone(name)
        self.assertIn("没有待打包", reason)

    def test_outbox_limit(self):
        packages = self.packages(["to_pack"])
        name, _skipped, reason = bc_batches.pack_candidate(
            packages, True, outbox_pending=2, max_pending=2)
        self.assertIsNone(name)
        self.assertIn("上限 2", reason)
        name, _skipped, _reason = bc_batches.pack_candidate(
            packages, True, outbox_pending=1, max_pending=2)
        self.assertEqual(name, "pkg-0")


if __name__ == "__main__":
    unittest.main()
