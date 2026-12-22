import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hookrelay.store import Store


class RetentionFlagTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "events.db")
        with self.store.connect() as db:
            db.execute("INSERT INTO events VALUES(?,?,?)", ("old", 100, b'{"original": true}'))
            db.execute("INSERT INTO events VALUES(?,?,?)", ("boundary", 101, b"{}"))
        self.store.record_delivery("old", "http://localhost/", status=200)

    def test_false_like_arguments_cannot_delete_events_or_delivery_history(self):
        original = self.store.get("old")
        deliveries = self.store.deliveries("old")
        for flag in (None, 0, 0.0, "", [], {}, (), 1, "false", "true"):
            with self.subTest(flag=flag):
                with patch.object(self.store, "connect", side_effect=AssertionError("database opened")):
                    with self.assertRaisesRegex(ValueError, "dry_run must be a boolean"):
                        self.store.prune(101, dry_run=flag)
                self.assertEqual(self.store.get("old"), original)
                self.assertEqual(self.store.deliveries("old"), deliveries)

    def test_default_and_true_preview_but_explicit_false_cascades_deletion(self):
        self.assertEqual(self.store.prune(101), 1)
        self.assertEqual(self.store.prune(101, True), 1)
        self.assertIsNotNone(self.store.get("old"))
        self.assertEqual(len(self.store.deliveries("old")), 1)
        self.assertEqual(self.store.prune(101, False), 1)
        self.assertIsNone(self.store.get("old"))
        self.assertEqual(self.store.deliveries("old"), [])
        self.assertIsNotNone(self.store.get("boundary"))
