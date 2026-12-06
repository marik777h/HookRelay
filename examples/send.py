"""Send a signed sample. Set HOOKRELAY_SECRET in this process's environment."""

import os
import sys
import time
from urllib.request import Request, urlopen

from hookrelay.server import signature


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8086/webhooks"
    body = b'{"type":"demo.created","data":{"value":42}}'
    stamp = str(int(time.time()))
    event_id = "demo-1"
    request = Request(target, data=body, headers={
        "Content-Type": "application/json", "X-Event-ID": event_id,
        "X-Webhook-Timestamp": stamp,
        "X-Webhook-Signature": signature(os.environ["HOOKRELAY_SECRET"], stamp, body, event_id),
    })
    with urlopen(request, timeout=10) as response:
        print(response.status, response.read().decode())
