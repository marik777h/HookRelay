import argparse
import json
import math
import os
import sqlite3
import time

from .replay import replay
from .server import make_server
from .store import Store, event_json


def main(argv=None):
    parser = argparse.ArgumentParser(description="Capture, inspect, and explicitly replay signed webhooks")
    parser.add_argument("--db", default="hookrelay.db")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--port", type=int, default=8086)
    serve.add_argument("--max-events", type=int, default=10000)
    serve.add_argument("--max-bytes", type=int, default=1048576)
    listing = commands.add_parser("list")
    listing.add_argument("--limit", type=int, default=50)
    page = commands.add_parser("page", help="navigate event history with an opaque cursor")
    page.add_argument("--limit", type=int, default=50)
    page.add_argument("--cursor", help="next_cursor from a previous page response")
    commands.add_parser("export", help="stream an exact-byte NDJSON snapshot to stdout")
    commands.add_parser("stats", help="summarize retained events and delivery outcomes without payloads")
    backup = commands.add_parser("backup", help="copy events and deliveries into a new SQLite database")
    backup.add_argument("destination", help="new file path; existing files are never overwritten")
    show = commands.add_parser("show")
    show.add_argument("id")
    retry = commands.add_parser("replay")
    retry.add_argument("id")
    retry.add_argument("target")
    retry.add_argument("--timeout", type=float, default=10, help="socket timeout in seconds (0 < timeout <= 300)")
    prune = commands.add_parser("prune")
    prune.add_argument("--older-than-hours", type=float, required=True)
    prune.add_argument("--apply", action="store_true", help="delete; default is dry run")
    prune.add_argument("--batch-size", type=int, default=500, help="maximum events in one batch (1–1000)")
    args = parser.parse_args(argv)
    try:
        store = Store(args.db, getattr(args, "max_events", 10000))
        if args.command == "serve":
            server = make_server(store, os.environ.get("HOOKRELAY_SECRET", ""),
                                 os.environ.get("HOOKRELAY_READ_TOKEN", ""), port=args.port,
                                 max_bytes=args.max_bytes)
            print(f"Listening on http://127.0.0.1:{server.server_port}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                server.server_close()
        elif args.command == "list":
            print(json.dumps(store.list(args.limit), indent=2))
        elif args.command == "page":
            print(json.dumps(store.page(args.limit, args.cursor), indent=2, allow_nan=False))
        elif args.command == "stats":
            print(json.dumps(store.stats(), indent=2, allow_nan=False))
        elif args.command == "export":
            for event in store.export():
                print(json.dumps(event, allow_nan=False))
        elif args.command == "backup":
            store.backup(args.destination)
            print(json.dumps({"backup": args.destination, "created": True}))
        elif args.command == "show":
            event = store.get(args.id)
            if event is None:
                raise ValueError("event not found")
            print(json.dumps({**event_json(event), "deliveries": store.deliveries(args.id)}, indent=2))
        elif args.command == "replay":
            status = replay(store, args.id, args.target, os.environ.get("HOOKRELAY_REPLAY_SECRET", ""), timeout=args.timeout)
            print(json.dumps({"status": status}))
            if not 200 <= status < 300:
                return 1
        elif args.command == "prune":
            if not math.isfinite(args.older_than_hours) or args.older_than_hours <= 0:
                raise ValueError("age must be a positive finite number")
            count = store.prune(time.time() - args.older_than_hours * 3600, dry_run=not args.apply,
                                batch_size=args.batch_size)
            print(json.dumps({"events": count, "deleted": args.apply}))
    except (ValueError, RuntimeError, OSError, sqlite3.Error) as error:
        parser.exit(2, f"error: {error}\n")
    return 0
