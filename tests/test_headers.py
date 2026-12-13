import http.client
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from hookrelay.server import make_server, signature
from hookrelay.store import Store


class HeaderTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.tmp.name) / "events.db")
        self.secret = "a-long-test-signing-secret"
        self.token = "a-long-test-read-token"
        self.server = make_server(self.store, self.secret, self.token, port=0)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
        self.tmp.cleanup()

    def request(self, duplicate=None, stamp=None, method="POST", send_body=True):
        stamp = str(int(time.time())) if stamp is None else stamp
        body = b"{}"
        headers = [("Content-Type", "application/json"), ("Content-Length", "2"),
                   ("X-Event-ID", "demo"), ("X-Webhook-Timestamp", stamp),
                   ("X-Webhook-Signature", signature(self.secret, stamp, body, "demo"))]
        if method == "GET":
            headers = [("Authorization", "Bearer " + self.token)]
        if duplicate:
            name, value = next((name, value) for name, value in headers if name == duplicate)
            headers.append((name.lower(), value))
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            conn.putrequest(method, "/webhooks" if method == "POST" else "/events")
            for name, value in headers:
                conn.putheader(name, value)
            conn.endheaders(body if method == "POST" and send_body else None)
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        finally:
            conn.close()

    def test_duplicate_security_and_content_headers_are_rejected(self):
        for header in ("X-Event-ID", "X-Webhook-Timestamp", "X-Webhook-Signature", "Content-Type", "Content-Length"):
            with self.subTest(header=header):
                self.assertEqual(self.request(duplicate=header, send_body=False)[0], 400)
        self.assertEqual(self.store.list(), [])
        self.assertEqual(self.request()[0], 201)

    def test_large_and_noncanonical_timestamps_return_json_error(self):
        for stamp in ("9" * 4000, "1" * 13, "+123", "1_234", "-1"):
            with self.subTest(length=len(stamp)):
                status, body = self.request(stamp=stamp, send_body=False)
                self.assertEqual(status, 401)
                self.assertIn("timestamp", body["error"])
        self.assertEqual(self.store.list(), [])

    def test_duplicate_read_authorization_is_rejected(self):
        self.assertEqual(self.request(method="GET", duplicate="Authorization")[0], 400)
        self.assertEqual(self.request(method="GET")[0], 200)
