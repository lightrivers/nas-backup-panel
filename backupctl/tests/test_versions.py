import os
import shutil
import tempfile
import unittest
from datetime import datetime

import helpers

import bc_versions
from bc_util import TZ, iso, read_json


class BatchesVersionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.layout = helpers.build_fake_nas(self.tmp)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _versions(self, paths):
        return read_json(os.path.join(paths.status_dir, "batches_versions.json"))["versions"]

    def _backup_bytes(self, paths, version_id):
        path = os.path.join(paths.backups_dir, "batches.json." + version_id)
        with open(path, "rb") as fh:
            return fh.read()

    def test_initial_version_created_once(self):
        agent, _runner, paths = helpers.make_agent(self.layout)
        errors = agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(errors, [])
        versions = self._versions(paths)
        self.assertEqual(len(versions), 1)
        version = versions[0]
        self.assertEqual(version["id"], "20261123-140000")
        self.assertEqual(version["by"], "agent")
        self.assertEqual(version["summary"], "初始版本")
        source = os.path.join(self.layout["packer"], "batches.json")
        with open(source, "rb") as fh:
            original = fh.read()
        self.assertEqual(version["bytes"], len(original))
        self.assertEqual(self._backup_bytes(paths, version["id"]), original)
        # 再跑一次不会重复存
        agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(len(self._versions(paths)), 1)
        backup_files = [name for name in os.listdir(paths.backups_dir)
                        if name.startswith("batches.json.")]
        self.assertEqual(len(backup_files), 1)

    def test_import_bak_once_with_older_id(self):
        agent, _runner, paths = helpers.make_agent(self.layout)
        agent.run_once(skip_tree=True, notify=False)
        bak = os.path.join(self.layout["packer"], "batches.json.bak-20261123")
        content = b'{"shares": [], "full": {"full-old": ["photo/old"]}}\n'
        with open(bak, "wb") as fh:
            fh.write(content)
        stamp = datetime(2026, 11, 23, 14, 0, 0, tzinfo=TZ).timestamp()
        os.utime(bak, (stamp, stamp))
        agent.run_once(skip_tree=True, notify=False)
        versions = self._versions(paths)
        self.assertEqual(len(versions), 2)
        imported = [item for item in versions if item["summary"] == "11-23 目录整理前"]
        self.assertEqual(len(imported), 1)
        self.assertEqual(imported[0]["by"], "manual")
        # 和初始版本同一秒 → 往前退一秒，保证"当前版本"仍是初始版本（B 用最大 id）
        self.assertEqual(imported[0]["id"], "20261123-135959")
        self.assertGreater(max(item["id"] for item in versions), imported[0]["id"])
        self.assertEqual(self._backup_bytes(paths, imported[0]["id"]), content)
        # 第三次不重复导入
        agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(len(self._versions(paths)), 2)

    def test_restart_does_not_duplicate(self):
        agent, _runner, paths = helpers.make_agent(self.layout)
        agent.run_once(skip_tree=True, notify=False)
        bak = os.path.join(self.layout["packer"], "batches.json.bak-20261123")
        with open(bak, "wb") as fh:
            fh.write(b'{"old": true}\n')
        agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(len(self._versions(paths)), 2)
        # 重启：新 Agent 实例，元数据在 state 里
        agent2, _runner2, paths2 = helpers.make_agent(self.layout)
        agent2.run_once(skip_tree=True, notify=False)
        self.assertEqual(len(self._versions(paths2)), 2)
        meta = bc_versions.load_meta(paths2)
        self.assertTrue(meta.get("initial_created"))
        self.assertIn("batches.json.bak-20261123", meta.get("imported"))

    def test_no_batches_no_initial(self):
        os.remove(os.path.join(self.layout["packer"], "batches.json"))
        agent, _runner, paths = helpers.make_agent(self.layout)
        errors = agent.run_once(skip_tree=True, notify=False)
        self.assertEqual(errors, [])
        self.assertEqual(self._versions(paths), [])
        self.assertFalse(os.path.exists(paths.backups_dir) and
                         any(name.startswith("batches.json.")
                             for name in os.listdir(paths.backups_dir)))


if __name__ == "__main__":
    unittest.main()
