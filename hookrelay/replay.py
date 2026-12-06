import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .server import signature


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def replay(store, event_id, target, secret, timeout=10):
    parsed = urlsplit(target)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError("target must be an HTTP(S) URL without credentials or fragment")
    if len(secret) < 16:
        raise ValueError("replay signing secret must contain at least 16 characters")
    if timeout <= 0:
        raise ValueError("timeout must be positive")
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
    except (URLError, OSError):
        store.record_delivery(event_id, display_target, error="connection failed")
        raise RuntimeError("replay connection failed") from None
    store.record_delivery(event_id, display_target, status=status)
    return status
