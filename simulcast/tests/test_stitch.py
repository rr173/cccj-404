"""纯函数单元测试：拼接摘要、分页游标、租约令牌（不启动任何进程）。

运行：python3 -m unittest tests.test_stitch -v
"""

import unittest

from sim.protocol import (issue_lease_token, make_cursor, parse_cursor,
                          verify_lease_token)
from sim.stitch import build_summary, paginate

PARAS = [
    {"id": "p1", "channel": "C", "seq": 1, "text": "aaaa", "status": "APPROVED"},
    {"id": "p2", "channel": "C", "seq": 2, "text": "bbbb", "status": "APPROVED"},
    {"id": "p3", "channel": "C", "seq": 3, "text": "cccc", "status": "REHEARSAL"},
    {"id": "x1", "channel": "D", "seq": 1, "text": "dddd", "status": "APPROVED"},
]


class StitchTests(unittest.TestCase):
    def test_rehearsal_excluded(self):
        s = build_summary("C", PARAS, set(), version=1)
        self.assertEqual(s["text"], "aaaa bbbb")
        self.assertEqual(s["paragraphs"], ["p1", "p2"])

    def test_channel_isolation(self):
        s = build_summary("D", PARAS, set(), version=1)
        self.assertEqual(s["text"], "dddd")

    def test_revocation_removes_and_reversions(self):
        s1 = build_summary("C", PARAS, set(), version=1)
        s2 = build_summary("C", PARAS, {"p2"}, version=2)
        self.assertEqual(s2["text"], "aaaa")
        self.assertNotEqual(s1["version"], s2["version"])

    def test_pagination_and_stale_cursor(self):
        s1 = build_summary("C", PARAS, set(), version=1)
        first = paginate(s1, None, page_size=4)
        self.assertEqual(first["page"], "aaaa")
        self.assertFalse(first["eof"])
        second = paginate(s1, first["next_cursor"], page_size=4)
        self.assertEqual(second["page"], " bbb")
        # 撤回重拼 -> 版本变化 -> 旧游标失效
        s2 = build_summary("C", PARAS, {"p2"}, version=2)
        stale = paginate(s2, first["next_cursor"], page_size=4)
        self.assertEqual(stale["error"], "STALE_CURSOR")
        self.assertEqual(stale["current_version"], 2)

    def test_bad_cursor_rejected(self):
        s = build_summary("C", PARAS, set(), version=1)
        self.assertEqual(paginate(s, "not-a-token")["error"], "BAD_CURSOR")

    def test_cursor_roundtrip(self):
        cur = make_cursor("C", 7, 42)
        self.assertEqual(parse_cursor(cur), {"c": "C", "v": 7, "o": 42})

    def test_full_pagination_eof(self):
        s = build_summary("C", PARAS, set(), version=1)  # "aaaa bbbb" len=9
        page = paginate(s, None, page_size=9)
        self.assertTrue(page["eof"])
        again = paginate(s, page["next_cursor"], page_size=9)
        self.assertEqual(again["page"], "")


class LeaseTokenTests(unittest.TestCase):
    def test_valid_token(self):
        secret = b"master-derived-epoch-key"
        tok = issue_lease_token(secret, "edge-1", "C", epoch=3,
                                issued_at=10, expire_at=18)
        claims = verify_lease_token(secret, tok)
        self.assertEqual(claims["c"], "C")
        self.assertEqual(claims["e"], "edge-1")
        self.assertEqual(claims["ep"], 3)
        self.assertEqual(claims["exp"], 18)

    def test_tampered_token_fails(self):
        secret = b"k1"
        tok = issue_lease_token(secret, "edge-1", "C", 1, 0, 5)
        self.assertIsNone(verify_lease_token(b"k2", tok))
        body, sig = tok.split(".")
        self.assertIsNone(verify_lease_token(secret, body + "." + sig[:-2] + "AA"))
        self.assertIsNone(verify_lease_token(secret, "garbage.token"))


if __name__ == "__main__":
    unittest.main()
