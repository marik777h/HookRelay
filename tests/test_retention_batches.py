import concurrent.futures
import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from hookrelay.cli import main
from hookrelay.store import Store


class RetentionBatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.db"
        self.store = Store(self.path)
        with self.store.connect() as db:
            db.executemany("INSERT INTO events VALUES(?,?,?)", [(name, 100, b"{}") for name in ("a", "b", "c")])
            db.execute("INSERT INTO events VALUES('boundary',101,?)", (b"{}",))
        self.store.record_delivery("a", "http://localhost/", status=200)

    def test_preview_batches_ties_and_cascading_cleanup(self):
        self.assertEqual(self.store.prune(101, batch_size=2), 2)
        self.assertEqual(len(self.store.list()), 4)
        self.assertEqual(self.store.prune(101, dry_run=False, batch_size=2), 2)
        self.assertEqual([r["id"] for r in self.store.list()], ["boundary", "c"])
        self.assertEqual(self.store.deliveries("a"), [])
        reopened = Store(self.path)
        self.assertEqual(reopened.prune(101, dry_run=False, batch_size=2), 1)
        self.assertEqual(reopened.prune(101, dry_run=False), 0)
        self.assertIsNotNone(reopened.get("boundary"))

    def test_capture_during_cleanup_preserves_new_events(self):
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            prune = pool.submit(self.store.prune, 101, False, batch_size=2)
            capture = pool.submit(self.store.capture, "new", b"{}")
        self.assertEqual(prune.result(), 2)
        try:
            created = capture.result()
        except sqlite3.OperationalError as error:
            # Slow filesystems can exceed SQLite's bounded writer wait.
            self.assertIn("locked", str(error))
            created = self.store.capture("new", b"{}")
        self.assertTrue(created)
        self.assertIsNotNone(self.store.get("new"))

    def test_invalid_cutoffs_and_batch_sizes_do_not_delete(self):
        for value in (float("nan"), float("inf"), True, "101", 10 ** 400):
            with self.subTest(value=type(value).__name__), self.assertRaises(ValueError):
                self.store.prune(value, dry_run=False)
        for size in (0, 1001, True, 1.5):
            with self.assertRaises(ValueError):
                self.store.prune(101, dry_run=False, batch_size=size)
        self.assertEqual(len(self.store.list()), 4)

    def test_cli_reports_one_batch_and_defaults_to_preview(self):
        for apply in (False, True):
            output = io.StringIO()
            args = ["--db", str(self.path), "prune", "--older-than-hours", "1", "--batch-size", "1"]
            if apply:
                args.append("--apply")
            with contextlib.redirect_stdout(output):
                self.assertEqual(main(args), 0)
            self.assertEqual(json.loads(output.getvalue()), {"events": 1, "deleted": apply})
        self.assertEqual(len(self.store.list()), 3)
