import os
import tempfile
import unittest
from datetime import datetime

import helpers

import bc_util


class UtilTests(unittest.TestCase):
    def test_iso_format_and_parse(self):
        dt = datetime(2026, 11, 23, 1, 0, 0, tzinfo=bc_util.TZ)
        text = bc_util.iso(dt)
        self.assertEqual(text, "2026-11-23T01:00:00+08:00")
        parsed = bc_util.parse_iso(text)
        self.assertEqual(parsed, dt)
        utc = bc_util.parse_iso("2026-11-21T22:52:28+00:00")
        self.assertEqual(bc_util.iso(utc), "2026-11-22T06:52:28+08:00")
        self.assertEqual(bc_util.parse_iso("2026-11-22T06:52:28Z"),
                         bc_util.parse_iso("2026-11-22T06:52:28+00:00"))
        self.assertIsNone(bc_util.parse_iso("不是时间"))

    def test_hhmm(self):
        self.assertEqual(bc_util.parse_hhmm("19:30"), (19, 30))
        self.assertEqual(bc_util.parse_hhmm("1:05"), (1, 5))
        self.assertIsNone(bc_util.parse_hhmm("24:00"))
        self.assertIsNone(bc_util.parse_hhmm("abc"))

    def test_atomic_write_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "a.json")
            bc_util.atomic_write_json(path, {"b": 1, "中文": "值"})
            self.assertEqual(bc_util.read_json(path), {"b": 1, "中文": "值"})
            leftovers = [name for name in os.listdir(tmp) if name.startswith(".tmp")]
            self.assertEqual(leftovers, [])
            if os.name == "posix":
                self.assertEqual(os.stat(path).st_mode & 0o777, 0o644)

    def test_write_json_if_changed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "x.json")
            self.assertTrue(bc_util.write_json_if_changed(path, {"a": 1}))
            stamp = os.stat(path).st_mtime_ns
            self.assertFalse(bc_util.write_json_if_changed(path, {"a": 1}))
            self.assertEqual(os.stat(path).st_mtime_ns, stamp)

    def test_redact_lines(self):
        lines = [
            "normal line",
            "GET https://example.com/api?name=1&x=2",
            "cookie=SECRET",
            "Authorization: Bearer xyz",
            "password: 123",
            "passwd=1",
            "client_secret=2",
            "https://example.com/cb?token=abc",
            "full-photo-02.7z.001: Copied (new)",
        ]
        out = bc_util.redact_lines(lines)
        self.assertEqual(out, [
            "normal line",
            "GET https://example.com/api?…",
            "full-photo-02.7z.001: Copied (new)",
        ])

    def test_tail_lines(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "log.txt")
            with open(path, "w", encoding="utf-8") as fh:
                for index in range(1000):
                    fh.write("line-%d\n" % index)
            tail = bc_util.tail_lines(path, 3)
            self.assertEqual(tail, ["line-997", "line-998", "line-999"])
            self.assertEqual(bc_util.tail_lines(os.path.join(tmp, "nope"), 3), [])

    def test_human_bytes(self):
        self.assertEqual(bc_util.human_bytes(0), "0 B")
        self.assertEqual(bc_util.human_bytes(1024 ** 3), "1.0 GiB")


if __name__ == "__main__":
    unittest.main()
