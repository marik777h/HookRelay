import math
import time
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .server import signature


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def replay(store, event_id, target, secret, timeout=10):
    if not isinstance(target, str) or any(ord(char) <= 32 or ord(char) == 127 for char in target):
        raise ValueError("target must not contain whitespace or control characters")
    parsed = urlsplit(target)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError("target must be an HTTP(S) URL without credentials or fragment")
    try:
        parsed.port
    except ValueError:
        raise ValueError("target has an invalid port") from None
    if len(secret) < 16:
        raise ValueError("replay signing secret must contain at least 16 characters")
    if (type(timeout) not in (int, float) or not math.isfinite(timeout)
            or not 0 < timeout <= 300):
        raise ValueError("timeout must be finite and between 0 (exclusive) and 300 seconds")
    event = store.get(event_id)
    if event is None:
        raise ValueError("event not found")
    stamp = str(int(time.time()))
    req = Request(target, data=event["body"], method="POST", headers={
        "Content-Type": "application/json", "X-Event-ID": event_id,
        "X-Webhook-Timestamp": stamp,
        "X-Webhook-Signature": signature(secret, stamp, event["body"], event_id),
    })
    # Query strings can contain credentials. Do not store them in delivery history.
    display_target = parsed._replace(query="").geturl()
    try:
        with build_opener(NoRedirect()).open(req, timeout=timeout) as response:
            status = response.status
    except HTTPError as error:
        status = error.code
        error.close()
    except (URLError, OSError, HTTPException):
        store.record_delivery(event_id, display_target, error="connection failed")
        raise RuntimeError("replay connection failed") from None
    store.record_delivery(event_id, display_target, status=status)
    return status
