import base64
import contextlib
import io
import json
import tempfile
import time
import unittest
from pathlib import Path

from hookrelay.cli import main
from hookrelay.store import Store


class ExportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.db"
        self.store = Store(self.path)

    def test_exact_bytes_and_equal_timestamp_rows_across_batches(self):
        bodies = {}
        with self.store.connect() as db:
            for i in range(205):
                event_id = f"evt-{i:03}"
                bodies[event_id] = (' {"name":"caf\u00e9", "n":%d}\n' % i).encode()
                db.execute("INSERT INTO events VALUES(?,?,?)", (event_id, 1000, bodies[event_id]))
        rows = list(self.store.export(batch_size=7))
        self.assertEqual([r["id"] for r in rows], sorted(bodies))
        for row in rows:
            self.assertEqual(base64.b64decode(row["body_base64"]), bodies[row["id"]])

    def test_snapshot_excludes_new_rows_and_survives_concurrent_prune(self):
        for event_id in ("a", "b", "c"):
            self.store.capture(event_id, b"{}")
        snapshot = self.store.export(batch_size=1)
        first = next(snapshot)
        self.addCleanup(snapshot.close)
        self.store.capture("new", b"{}")
        self.store.prune(time.time() + 1, dry_run=False)
        self.assertEqual({r["id"] for r in [first, *snapshot]}, {"a", "b", "c"})
        self.assertEqual(list(self.store.export()), [])

    def test_cli_exports_only_valid_ndjson(self):
        self.store.capture("demo", b'{ "exact": true }\n')
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(main(["--db", str(self.path), "export"]), 0)
        records = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(len(records), 1)
        self.assertEqual(base64.b64decode(records[0]["body_base64"]), b'{ "exact": true }\n')

    def test_empty_export_and_invalid_batches(self):
        self.assertEqual(list(self.store.export()), [])
        for size in (0, -1, 201, "10"):
            with self.subTest(size=size), self.assertRaises(ValueError):
                list(self.store.export(batch_size=size))
