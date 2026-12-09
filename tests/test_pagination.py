import base64
import json
import tempfile
import unittest
from pathlib import Path

from hookrelay.store import Store


class PaginationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "events.db")
        with self.store.connect() as db:
            db.executemany("INSERT INTO events VALUES(?,?,?)", [(f"e-{i:03}", 100, b"{}") for i in range(23)])

    def test_equal_timestamps_traverse_every_row_once(self):
        ids, cursor = [], None
        while True:
            page = self.store.page(3, cursor)
            ids.extend(row["id"] for row in page["events"])
            cursor = page["next_cursor"]
            if cursor is None:
                break
        self.assertEqual(ids, [f"e-{i:03}" for i in range(23)])

    def test_newer_insert_and_deleted_boundary_do_not_repeat_rows(self):
        first = self.store.page(3)
        with self.store.connect() as db:
            db.execute("INSERT INTO events VALUES('new',101,?)", (b"{}",))
            db.execute("DELETE FROM events WHERE id='e-002'")
        second = self.store.page(200, first["next_cursor"])
        self.assertEqual([r["id"] for r in second["events"]], [f"e-{i:03}" for i in range(3, 23)])
        self.assertIsNone(second["next_cursor"])

    def test_invalid_cursors_and_limits(self):
        bad = ["", "!", "a" * 513, "abc"]
        for value in (None, {}, [1, float("nan"), "x"], [2, 1, "x"], [1, 1, "bad id"], [1, True, "x"]):
            bad.append(base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("="))
        for cursor in bad:
            with self.subTest(cursor=cursor), self.assertRaises(ValueError):
                self.store.page(cursor=cursor)
        for limit in (0, 201, "3"):
            with self.assertRaises(ValueError):
                self.store.page(limit)
