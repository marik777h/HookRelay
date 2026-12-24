import http.client
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from hookrelay.server import make_server, signature
from hookrelay.store import CapacityError, Store

SECRET = "configuration-test-signing-secret"
TOKEN = "configuration-test-reading-token"


class ConfigurationLimitTests(unittest.TestCase):
    def test_capacity_rejects_non_integer_values_before_opening_storage(self):
        for value in (True, False, None, "10", 1.5, 0, -1, float("nan"), float("inf")):
            with self.subTest(value=value):
                with patch.object(Store, "connect", side_effect=AssertionError("database opened")):
                    with self.assertRaises(ValueError):
                        Store("unused.db", max_events=value)

    def test_invalid_receiver_limits_never_bind_a_socket(self):
        invalid = [dict(max_bytes=value) for value in
                   (True, False, None, "10", 1.5, 0, -1, float("nan"), float("inf"), sys.maxsize + 1)]
        invalid += [dict(tolerance=value) for value in
                    (True, False, None, "300", 0, -1, 0.5, float("nan"), float("inf"), 10 ** 400)]
        with patch("hookrelay.server.ThreadingHTTPServer", side_effect=AssertionError("socket bound")):
            for kwargs in invalid:
                with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                    make_server(None, SECRET, TOKEN, port=0, **kwargs)

    def test_small_valid_limits_enforce_capacity_body_size_and_timestamp_window(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "events.db", max_events=1)
            server = make_server(store, SECRET, TOKEN, port=0, max_bytes=2, tolerance=1.5)
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                def send(event_id, stamp, body=b"{}"):
                    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
                    try:
                        connection.request("POST", "/webhooks", body=body, headers={
                            "Content-Type": "application/json", "X-Event-ID": event_id,
                            "X-Webhook-Timestamp": str(stamp),
                            "X-Webhook-Signature": signature(SECRET, stamp, body, event_id),
                        })
                        response = connection.getresponse()
                        data = json.loads(response.read())
                        return response.status, data
                    finally:
                        connection.close()

                with patch("hookrelay.server.time.time", return_value=1000):
                    self.assertEqual(send("stale", 998)[0], 401)
                    self.assertEqual(send("future", 1002)[0], 401)
                    self.assertEqual(send("large", 1000, b"[] ")[0], 413)
                    self.assertEqual(send("first", 999)[0], 201)
                    self.assertEqual(send("first", 999)[0], 200)
                    self.assertEqual(send("second", 1000)[0], 507)
                self.assertEqual(store.get("first")["body"], b"{}")
                with self.assertRaises(CapacityError):
                    store.capture("third", b"{}")
                self.assertEqual(len(store.list()), 1)
            finally:
                server.shutdown()
                thread.join()
                server.server_close()
