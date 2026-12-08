import base64
import json
import sqlite3
import time
from contextlib import contextmanager


class Conflict(ValueError):
    pass


class CapacityError(ValueError):
    pass


class Store:
    def __init__(self, path, max_events=10000):
        if max_events < 1:
            raise ValueError("max_events must be positive")
        self.path = str(path)
        self.max_events = max_events
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS events (
                    id TEXT PRIMARY KEY, received_at REAL NOT NULL,
                    body BLOB NOT NULL
                );
                CREATE INDEX IF NOT EXISTS events_received ON events(received_at);
                CREATE TABLE IF NOT EXISTS deliveries (
                    id INTEGER PRIMARY KEY, event_id TEXT NOT NULL,
                    attempted_at REAL NOT NULL, target TEXT NOT NULL,
                    status INTEGER, error TEXT,
                    FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE
                );
            """)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        try:
            with db:
                yield db
        finally:
            db.close()

    def capture(self, event_id, body):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT body FROM events WHERE id=?", (event_id,)).fetchone()
            if existing:
                if existing["body"] != body:
                    raise Conflict("event ID already has different content")
                return False
            if db.execute("SELECT COUNT(*) FROM events").fetchone()[0] >= self.max_events:
                raise CapacityError("event capacity reached; prune old events")
            db.execute("INSERT INTO events VALUES (?, ?, ?)", (event_id, time.time(), body))
            return True

    def get(self, event_id):
        with self.connect() as db:
            row = db.execute("SELECT * FROM events WHERE id=?", (event_id,)).fetchone()
            return dict(row) if row else None

    def list(self, limit=50, before=None):
        if not 1 <= limit <= 200:
            raise ValueError("limit must be between 1 and 200")
        with self.connect() as db:
            rows = db.execute(
                "SELECT id, received_at, length(body) AS bytes FROM events "
                "WHERE (? IS NULL OR received_at < ?) ORDER BY received_at DESC, id LIMIT ?",
                (before, before, limit),
            ).fetchall()
            return [dict(row) for row in rows]

    def record_delivery(self, event_id, target, status=None, error=None):
        with self.connect() as db:
            db.execute(
                "INSERT INTO deliveries(event_id, attempted_at, target, status, error) VALUES(?,?,?,?,?)",
                (event_id, time.time(), target, status, error),
            )

    def export(self, batch_size=100):
        """Yield an exact-byte snapshot without materializing the event history."""
        if not isinstance(batch_size, int) or not 1 <= batch_size <= 200:
            raise ValueError("batch_size must be between 1 and 200")
        with self.connect() as db:
            db.execute("BEGIN")
            cursor = db.execute("SELECT id, received_at, body FROM events ORDER BY received_at, id")
            while True:
                rows = cursor.fetchmany(batch_size)
                if not rows:
                    break
                for row in rows:
                    yield {"id": row["id"], "received_at": row["received_at"],
                           "body_base64": base64.b64encode(row["body"]).decode("ascii")}

    def deliveries(self, event_id):
        with self.connect() as db:
            return [dict(r) for r in db.execute(
                "SELECT * FROM deliveries WHERE event_id=? ORDER BY id DESC LIMIT 200", (event_id,)
            )]

    def prune(self, before, dry_run=True):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            count = db.execute("SELECT COUNT(*) FROM events WHERE received_at < ?", (before,)).fetchone()[0]
            if not dry_run:
                db.execute("DELETE FROM events WHERE received_at < ?", (before,))
            return count


def event_json(event):
    return {"id": event["id"], "received_at": event["received_at"],
            "payload": json.loads(event["body"])}
