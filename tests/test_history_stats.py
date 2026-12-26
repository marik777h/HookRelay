import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hookrelay.store import Store


class HistoryStatsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.db"
        self.store = Store(self.path)

    def test_empty_stats_and_cli_json_without_secrets_or_tracebacks(self):
        expected = {
            "events": {"count": 0, "body_bytes": 0, "oldest_received_at": None, "newest_received_at": None},
            "deliveries": {"count": 0, "http_2xx": 0, "http_non_2xx": 0, "transport_errors": 0, "unclassified": 0},
        }
        self.assertEqual(self.store.stats(), expected)
        self.store.capture("private-id", b'{"private-payload":true}')
        self.store.record_delivery("private-id", "http://private-target/", error="private-error")
        result = subprocess.run([sys.executable, "-m", "hookrelay", "--db", str(self.path), "stats"],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertEqual(json.loads(result.stdout), self.store.stats())
        self.assertNotIn("private", result.stdout)

    def test_exact_byte_totals_disjoint_outcomes_and_cascading_retention(self):
        first_body = '{ "private": "é" }\n'.encode()
        with self.store.connect() as db:
            db.executemany("INSERT INTO events VALUES(?,?,?)", [
                ("private-first", 100, first_body), ("private-last", 102, b"\xff\x00\x01"),
            ])
        for status, error in ((200, None), (299, "private-error"), (302, None),
                              (500, None), (None, "private-error"), (None, None)):
            self.store.record_delivery("private-first", "http://private-target/", status=status, error=error)
        with patch("hookrelay.store.json.loads", side_effect=AssertionError("body decoded")):
            result = self.store.stats()
        self.assertEqual(result["events"], {"count": 2, "body_bytes": len(first_body) + 3,
                                           "oldest_received_at": 100, "newest_received_at": 102})
        self.assertEqual(result["deliveries"], {"count": 6, "http_2xx": 2, "http_non_2xx": 2,
                                               "transport_errors": 1, "unclassified": 1})
        self.assertEqual(sum(value for name, value in result["deliveries"].items() if name != "count"), 6)
        self.assertNotIn("private", json.dumps(result))
        self.store.prune(101, dry_run=False)
        after = self.store.stats()
        self.assertEqual(after["events"], {"count": 1, "body_bytes": 3,
                                          "oldest_received_at": 102, "newest_received_at": 102})
        self.assertTrue(all(value == 0 for value in after["deliveries"].values()))

    def test_uncommitted_events_and_deliveries_are_invisible_until_commit(self):
        before = self.store.stats()
        with self.store.connect() as writer:
            writer.execute("BEGIN IMMEDIATE")
            writer.execute("INSERT INTO events VALUES(?,?,?)", ("pending", 100, b"{}"))
            writer.execute("INSERT INTO deliveries(event_id,attempted_at,target,status) VALUES(?,?,?,?)",
                           ("pending", 101, "http://private-target/", 201))
            self.assertEqual(self.store.stats(), before)
        after = self.store.stats()
        self.assertEqual(after["events"]["count"], 1)
        self.assertEqual(after["deliveries"]["count"], 1)
        self.assertEqual(after["deliveries"]["http_2xx"], 1)
