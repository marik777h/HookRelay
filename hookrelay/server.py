import hashlib
import hmac
import json
import math
import re
import sqlite3
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from .store import CapacityError, Conflict, event_json


def signature(secret, timestamp, body, event_id):
    message = str(timestamp).encode() + b"." + event_id.encode() + b"." + body
    return "sha256=" + hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


def strict_json(body):
    def invalid(value):
        raise ValueError("non-finite JSON number: " + value)
    def number(value):
        parsed = float(value)
        if not math.isfinite(parsed):
            raise ValueError("non-finite number")
        return parsed
    return json.loads(body.decode("utf-8"), parse_constant=invalid, parse_float=number)


def make_server(store, secret, token, host="127.0.0.1", port=8086, max_bytes=1048576, tolerance=300):
    if len(secret) < 16 or len(token) < 16:
        raise ValueError("signing secret and read token must each contain at least 16 characters")
    if type(max_bytes) is not int or not 1 <= max_bytes <= sys.maxsize:
        raise ValueError("max_bytes must be a positive integer within the platform read limit")
    try:
        valid_tolerance = type(tolerance) in (int, float) and math.isfinite(tolerance) and tolerance >= 1
    except OverflowError:
        valid_tolerance = False
    if not valid_tolerance:
        raise ValueError("tolerance must be finite and at least one second")

    class Handler(BaseHTTPRequestHandler):
        server_version = "HookRelay/0.1"

        def setup(self):
            super().setup()
            self.connection.settimeout(10)

        def log_message(self, fmt, *args):
            # Request paths may contain event identifiers. Do not retain them in logs.
            pass

        def reply(self, status, data):
            body = json.dumps(data, allow_nan=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if status == 503:
                self.send_header("Retry-After", "1")
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            self.with_storage_errors(self.handle_post)

        def with_storage_errors(self, operation):
            try:
                operation()
            except sqlite3.Error as error:
                code = getattr(error, "sqlite_errorcode", 0) or 0
                if code & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    self.reply(503, {"error": "storage busy; retry later"})
                else:
                    self.reply(500, {"error": "storage unavailable"})

        def handle_post(self):
            if self.path != "/webhooks":
                return self.reply(404, {"error": "not found"})
            if any(len(self.headers.get_all(name, [])) != 1 for name in (
                "X-Event-ID", "X-Webhook-Timestamp", "X-Webhook-Signature", "Content-Type"
            )):
                return self.reply(400, {"error": "a single value is required for each webhook header"})
            if self.headers.get("Transfer-Encoding") or len(self.headers.get_all("Content-Length", [])) != 1:
                return self.reply(400, {"error": "a single Content-Length is required"})
            try:
                size = int(self.headers["Content-Length"])
                if size < 0:
                    raise ValueError()
            except ValueError:
                return self.reply(400, {"error": "invalid Content-Length"})
            if size > max_bytes:
                return self.reply(413, {"error": "payload too large"})
            if self.headers.get_content_type() != "application/json":
                return self.reply(415, {"error": "application/json required"})
            event_id = self.headers.get("X-Event-ID", "")
            stamp = self.headers.get("X-Webhook-Timestamp", "")
            if not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", event_id):
                return self.reply(400, {"error": "invalid X-Event-ID"})
            try:
                if not re.fullmatch(r"[0-9]{1,12}", stamp):
                    raise ValueError()
                timestamp = int(stamp)
                if abs(time.time() - timestamp) > tolerance:
                    raise ValueError()
            except ValueError:
                return self.reply(401, {"error": "invalid or expired timestamp"})
            try:
                body = self.rfile.read(size)
            except TimeoutError:
                return self.reply(408, {"error": "body read timed out"})
            if len(body) != size:
                return self.reply(400, {"error": "incomplete body"})
            if not hmac.compare_digest(signature(secret, stamp, body, event_id).encode(), self.headers.get("X-Webhook-Signature", "").encode()):
                return self.reply(401, {"error": "invalid signature"})
            try:
                strict_json(body)
                created = store.capture(event_id, body)
            except (ValueError, UnicodeError, RecursionError) as error:
                if isinstance(error, Conflict):
                    return self.reply(409, {"error": str(error)})
                if isinstance(error, CapacityError):
                    return self.reply(507, {"error": str(error)})
                return self.reply(400, {"error": "invalid UTF-8 JSON"})
            self.reply(201 if created else 200, {"id": event_id, "duplicate": not created})

        def do_GET(self):
            self.with_storage_errors(self.handle_get)

        def handle_get(self):
            if self.path == "/health":
                return self.reply(200, {"status": "ok"})
            if len(self.headers.get_all("Authorization", [])) > 1:
                return self.reply(400, {"error": "a single Authorization header is required"})
            auth = self.headers.get("Authorization", "")
            if not hmac.compare_digest(auth.encode(), ("Bearer " + token).encode()):
                return self.reply(401, {"error": "read token required"})
            route = urlsplit(self.path)
            if route.path == "/events":
                try:
                    query = parse_qs(route.query, keep_blank_values=True)
                    if any(len(values) != 1 for values in query.values()):
                        raise ValueError()
                    if "cursor" in query and "before" in query:
                        raise ValueError()
                    limit = int(query.get("limit", ["50"])[0])
                    if "before" not in query:
                        return self.reply(200, store.page(limit, query.get("cursor", [None])[0]))
                    before = float(query["before"][0]) if "before" in query else None
                    if before is not None and not math.isfinite(before):
                        raise ValueError()
                    return self.reply(200, {"events": store.list(limit, before)})
                except ValueError:
                    return self.reply(400, {"error": "invalid pagination parameters"})
            if route.path.startswith("/events/"):
                event = store.get(unquote(route.path[len("/events/"):]))
                if event:
                    return self.reply(200, event_json(event))
            self.reply(404, {"error": "not found"})

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    return server
