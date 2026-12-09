import concurrent.futures
import http.client
import json
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from hookrelay.replay import replay
from hookrelay.server import make_server, signature
from hookrelay.store import CapacityError, Conflict, Store

SECRET = "test-secret-with-at-least-16-chars"
TOKEN = "test-read-token-with-16-chars"


class WorkbenchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.tmp.name) / "test.db", max_events=3)
        self.server = make_server(self.store, SECRET, TOKEN, port=0, max_bytes=1024)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
        self.tmp.cleanup()

    def request(self, method="POST", path="/webhooks", body=b'{"ok":true}', event_id="evt-1", stamp=None, extra=None):
        stamp = str(int(time.time())) if stamp is None else str(stamp)
        headers = {"Content-Type": "application/json", "X-Event-ID": event_id,
                   "X-Webhook-Timestamp": stamp,
                   "X-Webhook-Signature": signature(SECRET, stamp, body, event_id)}
        headers.update(extra or {})
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            conn.request(method, path, body=body if method == "POST" else None, headers=headers)
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        finally:
            conn.close()

    def test_exact_bytes_and_idempotent_capture_survive_reopening(self):
        body = b'{ "message": "hello" }\n'
        self.assertEqual(self.request(body=body)[0], 201)
        self.assertEqual(self.request(body=body)[0], 200)
        reopened = Store(self.store.path)
        self.assertEqual(reopened.get("evt-1")["body"], body)
        self.assertEqual(len(reopened.list()), 1)

    def test_conflicting_event_id_is_not_overwritten(self):
        self.request()
        self.assertEqual(self.request(body=b'{"other":1}')[0], 409)
        self.assertEqual(self.store.get("evt-1")["body"], b'{"ok":true}')

    def test_bad_signature_and_changed_event_id_are_rejected(self):
        self.assertEqual(self.request(extra={"X-Webhook-Signature": "sha256=bad"})[0], 401)
        self.assertEqual(self.request(extra={"X-Webhook-Signature": "caf\u00e9"})[0], 401)
        stamp = str(int(time.time()))
        self.assertEqual(self.request(stamp=stamp, event_id="changed", extra={
            "X-Webhook-Signature": signature(SECRET, stamp, b'{"ok":true}', "original")})[0], 401)
        self.assertEqual(self.store.list(), [])

    def test_stale_and_future_timestamps_are_rejected(self):
        for stamp in (int(time.time()) - 1000, int(time.time()) + 1000, "bad"):
            with self.subTest(stamp=stamp):
                self.assertEqual(self.request(stamp=stamp)[0], 401)

    def test_payload_validation(self):
        for body in (b'{broken', b'\xff', b'{"x":NaN}', b'{"x":1e999}'):
            with self.subTest(body=body):
                self.assertEqual(self.request(body=body)[0], 400)
        self.assertEqual(self.request(body=b" " * 1025)[0], 413)
        self.assertEqual(self.request(extra={"Content-Type": "text/plain"})[0], 415)
        self.assertEqual(self.request(event_id="has spaces")[0], 400)

    def test_read_authentication_and_pagination(self):
        self.request()
        self.assertEqual(self.request(method="GET", path="/events")[0], 401)
        self.assertEqual(self.request(method="GET", path="/events", extra={"Authorization": "Bearer caf\u00e9"})[0], 401)
        auth = {"Authorization": "Bearer " + TOKEN}
        status, data = self.request(method="GET", path="/events?limit=1", extra=auth)
        self.assertEqual(status, 200)
        self.assertEqual(data["events"][0]["id"], "evt-1")
        status, data = self.request(method="GET", path="/events/evt-1", extra=auth)
        self.assertEqual(data["payload"], {"ok": True})
        self.assertEqual(self.request(method="GET", path="/events/missing", extra=auth)[0], 404)
        self.assertIn("next_cursor", self.request(method="GET", path="/events", extra=auth)[1])
        for query in ("limit=0", "limit=201", "before=nan", "limit=bad", "cursor=",
                      "cursor=bad&before=100", "limit=1&limit=2", "cursor=!"):
            self.assertEqual(self.request(method="GET", path="/events?" + query, extra=auth)[0], 400)

    def test_storage_capacity_and_duplicates_at_capacity(self):
        for index in range(3):
            self.assertEqual(self.request(event_id=f"evt-{index}")[0], 201)
        self.assertEqual(self.request(event_id="evt-3")[0], 507)
        self.assertEqual(self.request(event_id="evt-2")[0], 200)

    def test_concurrent_duplicate_delivery_creates_one_row(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(lambda _: self.request()[0], range(6)))
        self.assertEqual(results.count(201), 1)
        self.assertEqual(results.count(200), 5)

    def test_replay_preserves_bytes_and_records_status(self):
        self.request()
        target = f"http://127.0.0.1:{self.server.server_port}/webhooks?token=redact"
        # Query strings do not match the ingest route, so the attempt is recorded as a 404.
        self.assertEqual(replay(self.store, "evt-1", target, SECRET), 404)
        self.assertNotIn("token=", self.store.deliveries("evt-1")[0]["target"])
        self.assertEqual(replay(self.store, "evt-1", target.split("?")[0], SECRET), 200)
        self.assertEqual(self.store.deliveries("evt-1")[0]["status"], 200)

    def test_replay_does_not_follow_redirects(self):
        self.request()
        calls = []

        class Redirect(BaseHTTPRequestHandler):
            def do_POST(self):
                calls.append(self.path)
                self.send_response(307)
                self.send_header("Location", "/secret-destination")
                self.end_headers()

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            self.assertEqual(replay(self.store, "evt-1", f"http://127.0.0.1:{server.server_port}/redirect", SECRET), 307)
            self.assertEqual(calls, ["/redirect"])
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_retention_dry_run_and_cascading_delivery_cleanup(self):
        self.request()
        self.store.record_delivery("evt-1", "http://localhost/", status=200)
        cutoff = time.time() + 1
        self.assertEqual(self.store.prune(cutoff), 1)
        self.assertIsNotNone(self.store.get("evt-1"))
        self.assertEqual(self.store.prune(cutoff, dry_run=False), 1)
        self.assertIsNone(self.store.get("evt-1"))
        self.assertEqual(self.store.deliveries("evt-1"), [])

    def test_configuration_and_replay_target_validation(self):
        with self.assertRaises(ValueError):
            make_server(self.store, "short", TOKEN, port=0)
        for target in ("file:///etc/passwd", "http://user:pass@localhost/", "http://localhost/#frag"):
            with self.subTest(target=target), self.assertRaises(ValueError):
                replay(self.store, "evt-1", target, SECRET)


if __name__ == "__main__":
    unittest.main()
