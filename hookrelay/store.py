import base64
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import time
from contextlib import contextmanager


class Conflict(ValueError):
    pass


class CapacityError(ValueError):
    pass


class Store:
    def __init__(self, path, max_events=10000):
        if type(max_events) is not int or max_events < 1:
            raise ValueError("max_events must be a positive integer")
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
                CREATE INDEX IF NOT EXISTS events_page ON events(received_at DESC, id ASC);
                CREATE TABLE IF NOT EXISTS deliveries (
                    id INTEGER PRIMARY KEY, event_id TEXT NOT NULL,
                    attempted_at REAL NOT NULL, target TEXT NOT NULL,
                    status INTEGER, error TEXT,
                    FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE
                );
                CREATE INDEX IF NOT EXISTS deliveries_event ON deliveries(event_id);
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

    def page(self, limit=50, cursor=None):
        if not isinstance(limit, int) or not 1 <= limit <= 200:
            raise ValueError("limit must be between 1 and 200")
        boundary = None
        if cursor is not None:
            try:
                if not isinstance(cursor, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,512}", cursor):
                    raise ValueError()
                boundary = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
                if (not isinstance(boundary, list) or len(boundary) != 3 or boundary[0] != 1
                        or type(boundary[1]) not in (int, float) or not math.isfinite(boundary[1])
                        or not isinstance(boundary[2], str)
                        or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", boundary[2])):
                    raise ValueError()
            except (ValueError, TypeError, UnicodeError, OverflowError):
                raise ValueError("invalid event cursor") from None
        with self.connect() as db:
            sql = "SELECT id, received_at, length(body) AS bytes FROM events"
            params = []
            if boundary is not None:
                sql += " WHERE received_at < ? OR (received_at = ? AND id > ?)"
                params = [boundary[1], boundary[1], boundary[2]]
            rows = db.execute(sql + " ORDER BY received_at DESC, id ASC LIMIT ?", (*params, limit + 1)).fetchall()
        events = [dict(row) for row in rows[:limit]]
        next_cursor = None
        if len(rows) > limit:
            last = events[-1]
            value = json.dumps([1, last["received_at"], last["id"]], separators=(",", ":")).encode()
            next_cursor = base64.urlsafe_b64encode(value).decode().rstrip("=")
        return {"events": events, "next_cursor": next_cursor}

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

    def stats(self):
        """Aggregate retained metadata in one read snapshot without fetching bodies."""
        with self.connect() as db:
            row = db.execute("""
                WITH event_stats AS (
                    SELECT COUNT(*) AS events, COALESCE(SUM(length(body)), 0) AS body_bytes,
                        MIN(received_at) AS oldest_received_at, MAX(received_at) AS newest_received_at
                    FROM events
                ), delivery_stats AS (
                    SELECT COUNT(*) AS deliveries,
                        COUNT(CASE WHEN status BETWEEN 200 AND 299 THEN 1 END) AS http_2xx,
                        COUNT(CASE WHEN status IS NOT NULL AND (status < 200 OR status > 299)
                            THEN 1 END) AS http_non_2xx,
                        COUNT(CASE WHEN status IS NULL AND error IS NOT NULL THEN 1 END) AS transport_errors,
                        COUNT(CASE WHEN status IS NULL AND error IS NULL THEN 1 END) AS unclassified
                    FROM deliveries
                )
                SELECT * FROM event_stats CROSS JOIN delivery_stats
            """).fetchone()
        return {
            "events": {"count": row["events"], "body_bytes": row["body_bytes"],
                       "oldest_received_at": row["oldest_received_at"], "newest_received_at": row["newest_received_at"]},
            "deliveries": {"count": row["deliveries"], "http_2xx": row["http_2xx"],
                           "http_non_2xx": row["http_non_2xx"], "transport_errors": row["transport_errors"],
                           "unclassified": row["unclassified"]},
        }

    def backup(self, destination):
        """Copy committed SQLite state, including WAL, to a new database file."""
        target = Path(destination)
        # Exclusive creation protects existing files, including the source database.
        descriptor = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        identity = os.fstat(descriptor)
        os.close(descriptor)
        try:
            with self.connect() as source:
                output = sqlite3.connect(target)
                try:
                    source.backup(output, pages=128, sleep=0.01)
                finally:
                    output.close()
        except BaseException:
            # Only remove the partial file created by this invocation.
            try:
                current = target.stat()
                if (current.st_dev, current.st_ino) == (identity.st_dev, identity.st_ino):
                    target.unlink()
            except FileNotFoundError:
                pass
            raise

    def prune(self, before, dry_run=True, *, batch_size=500):
        if type(dry_run) is not bool:
            raise ValueError("dry_run must be a boolean")
        if type(batch_size) is not int or not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        try:
            valid_cutoff = type(before) in (int, float) and math.isfinite(before)
        except OverflowError:
            valid_cutoff = False
        if not valid_cutoff:
            raise ValueError("before must be a finite timestamp")
        before = float(before)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("SELECT id FROM events WHERE received_at < ? ORDER BY received_at,id LIMIT ?",
                              (before, batch_size)).fetchall()
            if not dry_run:
                db.executemany("DELETE FROM events WHERE id=?", ((row["id"],) for row in rows))
            return len(rows)


def event_json(event):
    return {"id": event["id"], "received_at": event["received_at"],
            "payload": json.loads(event["body"])}
