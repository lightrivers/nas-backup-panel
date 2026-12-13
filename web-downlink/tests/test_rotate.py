import datetime as dt
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
import traffic  # noqa: E402


def _cfg(url):
    return {"url": url, "enabled": True, "max_rate_mbps": 0, "type": "bilibili", "label": url, "ready": True}


class ChooseSpreadTest(unittest.TestCase):
    def test_spreads_across_videos(self):
        reg = traffic.SourceRegistry()
        urls = [f"bili://BVa/{i}" for i in range(1, 6)] + ["bili://BVb/1", "bili://BVc/1"]
        reg.update([_cfg(u) for u in urls], {})
        now = dt.datetime.now()
        picked = [reg.choose(now) for _ in range(3)]
        groups = {traffic.SourceRegistry._group_key(s) for s in picked}
        self.assertEqual(groups, {"bili://BVa", "bili://BVb", "bili://BVc"})

    def test_release_frees_slot(self):
        reg = traffic.SourceRegistry()
        reg.update([_cfg("bili://BVa/1")], {})
        s = reg.choose(dt.datetime.now())
        self.assertEqual(s.active, 1)
        reg.release(s)
        self.assertEqual(s.active, 0)


if __name__ == "__main__":
    unittest.main()
