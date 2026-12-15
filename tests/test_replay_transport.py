import contextlib
import io
import os
import socketserver
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from hookrelay.cli import main
from hookrelay.replay import replay
from hookrelay.store import Store

SECRET = "replay-test-secret-long-enough"


class ReplayTransportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.db"
        self.store = Store(self.path)
        self.store.capture("demo", b"{}")

    def test_invalid_inputs_never_open_connection_or_log_delivery(self):
        with patch("hookrelay.replay.build_opener") as opener:
            for timeout in (0, -1, float("nan"), float("inf"), 301, True, "10"):
                with self.subTest(timeout=timeout), self.assertRaises(ValueError):
                    replay(self.store, "demo", "http://localhost/", SECRET, timeout=timeout)
            for target in ("http://localhost:bad/", "http://localhost:65536/", "http://local\nhost/", "http://localhost/a b", "http://localhost/\x7f"):
                with self.subTest(target=target), self.assertRaises(ValueError):
                    replay(self.store, "demo", target, SECRET)
            opener.assert_not_called()
        self.assertEqual(self.store.deliveries("demo"), [])

    def test_peer_closes_before_response_is_audited_without_sensitive_url(self):
        class ClosePeer(socketserver.BaseRequestHandler):
            def handle(self):
                self.request.recv(4096)
        with socketserver.TCPServer(("127.0.0.1", 0), ClosePeer) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                target = f"http://127.0.0.1:{server.server_address[1]}/?token=private"
                with self.assertRaisesRegex(RuntimeError, "replay connection failed"):
                    replay(self.store, "demo", target, SECRET, timeout=2)
            finally:
                server.shutdown()
                thread.join()
        delivery = self.store.deliveries("demo")[0]
        self.assertIsNone(delivery["status"])
        self.assertEqual(delivery["error"], "connection failed")
        self.assertNotIn("private", delivery["target"])

    def test_cli_passes_timeout_and_reports_invalid_timeout_cleanly(self):
        with patch.dict(os.environ, {"HOOKRELAY_REPLAY_SECRET": SECRET}):
            with patch("hookrelay.cli.replay", return_value=204) as send, contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(["--db", str(self.path), "replay", "demo", "http://localhost/", "--timeout", "2.5"]), 0)
                self.assertEqual(send.call_args.kwargs["timeout"], 2.5)
            errors = io.StringIO()
            with contextlib.redirect_stderr(errors), self.assertRaises(SystemExit) as result:
                main(["--db", str(self.path), "replay", "demo", "http://localhost/", "--timeout", "nan"])
            self.assertEqual(result.exception.code, 2)
            self.assertNotIn("Traceback", errors.getvalue())
