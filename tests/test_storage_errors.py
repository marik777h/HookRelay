import http.client
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from hookrelay.server import make_server, signature
from hookrelay.store import Store


class StorageErrorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.tmp.name) / "events.db")
        self.secret, self.token = "long-signing-secret", "long-read-token-here"
        self.server = make_server(self.store, self.secret, self.token, port=0)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
        self.tmp.cleanup()

    def request(self, method="POST", path="/webhooks", authenticated=True):
        body = b"{}"
        stamp = str(int(time.time()))
        headers = {"Content-Type": "application/json", "X-Event-ID": "demo",
                   "X-Webhook-Timestamp": stamp,
                   "X-Webhook-Signature": signature(self.secret, stamp, body, "demo")}
        if authenticated:
            headers["Authorization"] = "Bearer " + self.token
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=15)
        try:
            conn.request(method, path, body=body if method == "POST" else None, headers=headers)
            response = conn.getresponse()
            return response.status, dict(response.getheaders()), json.loads(response.read())
        finally:
            conn.close()

    def test_busy_extended_and_locked_errors_are_retryable_then_recover(self):
        for code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_BUSY | (2 << 8)):
            error = sqlite3.OperationalError("private database path")
            error.sqlite_errorcode = code
            with self.subTest(code=code), patch.object(self.store, "capture", side_effect=error):
                status, headers, body = self.request()
                self.assertEqual(status, 503)
                self.assertEqual(headers["Retry-After"], "1")
                self.assertNotIn("private", json.dumps(body))
        self.assertEqual(self.store.list(), [])
        self.assertEqual(self.request()[0], 201)
        self.assertEqual(self.request()[0], 200)

    def test_read_errors_are_json_and_preserve_authentication(self):
        error = sqlite3.DatabaseError("private schema details")
        for path, operation in (("/events", "page"), ("/events?before=100", "list"), ("/events/demo", "get")):
            with self.subTest(path=path), patch.object(self.store, operation, side_effect=error):
                status, headers, body = self.request("GET", path)
                self.assertEqual(status, 500)
                self.assertNotIn("Retry-After", headers)
                self.assertEqual(body, {"error": "storage unavailable"})
                self.assertEqual(self.request("GET", path, authenticated=False)[0], 401)
        self.assertEqual(self.request("GET", "/events")[0], 200)

    def test_busy_reads_have_retry_header_and_health_remains_liveness_only(self):
        error = sqlite3.OperationalError("busy")
        error.sqlite_errorcode = sqlite3.SQLITE_BUSY
        with patch.object(self.store, "page", side_effect=error):
            self.assertEqual(self.request("GET", "/events")[0], 503)
            self.assertEqual(self.request("GET", "/health", authenticated=False)[0], 200)
