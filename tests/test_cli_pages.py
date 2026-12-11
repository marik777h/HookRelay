import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from hookrelay.store import Store


class CliPageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.db"
        self.store = Store(self.path)

    def run_cli(self, *args):
        return subprocess.run([sys.executable, "-m", "hookrelay", "--db", str(self.path), *args],
                              capture_output=True, text=True, timeout=30)

    def test_follow_cursor_across_processes_with_timestamp_ties(self):
        with self.store.connect() as db:
            db.executemany("INSERT INTO events VALUES(?,?,?)", [(name, 100, b"{}") for name in ("a", "b", "c")])
        first = self.run_cli("page", "--limit", "2")
        self.assertEqual(first.returncode, 0, first.stderr)
        page = json.loads(first.stdout)
        self.assertEqual([row["id"] for row in page["events"]], ["a", "b"])
        second = self.run_cli("page", "--cursor", page["next_cursor"], "--limit", "2")
        self.assertEqual(second.returncode, 0, second.stderr)
        page = json.loads(second.stdout)
        self.assertEqual([row["id"] for row in page["events"]], ["c"])
        self.assertIsNone(page["next_cursor"])
        self.assertEqual(len(self.store.list()), 3)

    def test_invalid_page_arguments_fail_without_stdout_or_traceback(self):
        for args in (("--cursor", "!"), ("--cursor", ""), ("--limit", "0"), ("--limit", "201")):
            with self.subTest(args=args):
                result = self.run_cli("page", *args)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, "")
                self.assertIn("error:", result.stderr)
                self.assertNotIn("Traceback", result.stderr)

    def test_empty_page_and_legacy_list_output(self):
        self.assertEqual(json.loads(self.run_cli("page").stdout), {"events": [], "next_cursor": None})
        self.assertEqual(json.loads(self.run_cli("list").stdout), [])
