import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hookrelay.cli import main
from hookrelay.store import Store


class BackupTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.db"
        self.target = Path(self.tmp.name) / "backup.db"
        self.store = Store(self.path)

    def test_backup_copies_committed_wal_events_and_delivery_history(self):
        with self.store.connect() as keeper:
            keeper.execute("PRAGMA wal_autocheckpoint=0")
            keeper.execute("BEGIN")
            keeper.execute("SELECT COUNT(*) FROM events").fetchone()
            self.store.capture("demo", b'{ "exact":true }\n')
            self.store.record_delivery("demo", "http://localhost/", status=204)
            self.assertTrue(Path(str(self.path) + "-wal").exists())
            self.store.backup(self.target)
        with contextlib.closing(sqlite3.connect(self.target)) as db:
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        reopened = Store(self.target)
        self.assertEqual(reopened.get("demo"), self.store.get("demo"))
        self.assertEqual(reopened.deliveries("demo"), self.store.deliveries("demo"))
        self.store.capture("later", b"{}")
        self.assertIsNone(reopened.get("later"))
        self.assertEqual(list(reopened.export())[0]["id"], "demo")

    def test_existing_files_and_source_are_never_overwritten(self):
        self.store.capture("demo", b"{}")
        self.target.write_bytes(b"keep-existing")
        for path in (self.target, self.path):
            with self.subTest(path=path.name), self.assertRaises(FileExistsError):
                self.store.backup(path)
        self.assertEqual(self.target.read_bytes(), b"keep-existing")
        self.assertIsNotNone(self.store.get("demo"))

    def test_failed_backup_removes_only_new_partial_file(self):
        with patch.object(self.store, "connect", side_effect=sqlite3.OperationalError("test failure")):
            with self.assertRaises(sqlite3.OperationalError):
                self.store.backup(self.target)
        self.assertFalse(self.target.exists())

    def test_cli_success_and_no_clobber_exit(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(main(["--db", str(self.path), "backup", str(self.target)]), 0)
        self.assertEqual(json.loads(output.getvalue()), {"backup": str(self.target), "created": True})
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors), self.assertRaises(SystemExit) as result:
            main(["--db", str(self.path), "backup", str(self.target)])
        self.assertEqual(result.exception.code, 2)
        self.assertNotIn("Traceback", errors.getvalue())
