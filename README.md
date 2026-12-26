# HookRelay

A local webhook workbench: verify signed JSON deliveries, keep their exact bytes in SQLite, inspect them, and replay selected events to an explicitly chosen endpoint.

## Intended workflow

1. Run the receiver on loopback.
2. Send JSON with an event ID, a recent Unix timestamp, and an HMAC signature.
3. Inspect captured events using the CLI or authenticated read API.
4. Replay an event deliberately from the CLI; the receiver never forwards events automatically.

The protocol signs `timestamp + "." + event_id + "." + raw_body` using HMAC-SHA256. Duplicate IDs with identical bytes are acknowledged without storing another event; conflicting content is rejected. The default limits are 1 MiB per event and 10,000 retained events.

Python configuration validates limits before opening storage or binding a receiver socket. `Store(max_events=...)` requires a positive integer; `make_server(max_bytes=...)` requires a positive integer no greater than `sys.maxsize`, the platform read-size limit. Booleans and floating-point values are rejected for both counts. Timestamp `tolerance` accepts a finite ordinary integer or float of at least one second (default 300), excluding booleans. Invalid types, NaN and infinity raise `ValueError` rather than disabling a limit or failing during a request.

## Scope

HTTP storage failures return bounded JSON errors: SQLite busy/locked conditions produce `503` with `Retry-After: 1`; other SQLite failures produce `500` without database paths or SQL details. The SQLite writer can still wait up to its configured 10-second busy timeout before that response. Webhook senders should reuse the event ID and exact body when retrying, with a fresh timestamp/signature. A failed response does not prove that a write was not committed. `/health` is process liveness only and does not verify database availability. Python Store methods continue to raise SQLite exceptions directly.

Webhook requests require exactly one event ID, timestamp, signature, content type and content length header. Duplicate fields are rejected even when values match. Timestamp values must contain 1–12 ASCII decimal digits; stale/future timestamps are still subject to the normal tolerance check. The read API rejects repeated Authorization headers. These rules avoid ambiguous header interpretation and keep malformed timestamps from terminating a request handler.

Python 3.11+ and SQLite, with no third-party runtime dependencies. The built-in HTTP server is intended for local development behind loopback, not direct Internet exposure. Signatures use HookRelay's own protocol, not a provider-specific GitHub or Stripe signature scheme.

## Run

```sh
python -m pip install .
export HOOKRELAY_SECRET="$(python -c 'import secrets; print(secrets.token_hex(32))')"
export HOOKRELAY_READ_TOKEN="$(python -c 'import secrets; print(secrets.token_hex(32))')"
hookrelay serve
```

In PowerShell, use `$env:HOOKRELAY_SECRET = python -c "import secrets; print(secrets.token_hex(32))"` and the same form for `HOOKRELAY_READ_TOKEN`. Keep the signing secret in the sender's environment too. Secrets are never accepted as CLI arguments or persisted in the event database. Restrict database file access: captured payloads may contain sensitive application data.

Send a sample in another terminal with the same signing secret set:

```sh
python examples/send.py http://127.0.0.1:8086/webhooks
hookrelay list
hookrelay show demo-1
```

The read API is `GET /events?limit=50&before=<unix_time>` and `GET /events/<id>`, authenticated with `Authorization: Bearer <HOOKRELAY_READ_TOKEN>`. `GET /health` reveals only process liveness. Timestamp pagination excludes rows at the boundary; for exhaustive data extraction use `hookrelay export`. This first version has no browser UI or hosted service.

## Replay and retention

Run `hookrelay stats` or `Store.stats()` to inspect retained event count, total original body bytes, oldest/newest receive times and delivery outcome counts without displaying bodies, event IDs, targets or errors. Empty receive times are null and counts are zero. Delivery categories are disjoint: a recorded status of 200–299 is `http_2xx`, any other recorded status is `http_non_2xx`, a missing status with an error is `transport_errors`, and a record with neither is `unclassified`. A recorded status takes precedence if a manually inserted record also has an error.

One aggregate SQL statement reads events and deliveries from the same committed snapshot, without fetching or decoding bodies into Python. Counts cover only retained history, so pruning reduces them; they are not lifetime traffic, throughput or current receiver capacity. `body_bytes` excludes database indexes, delivery rows and SQLite free/WAL space. The query scans retained metadata and is intended for periodic operator inspection. The CLI opens the local database directly with its usual initialization; filesystem permissions govern access. No HTTP endpoint or replay is triggered.

The Python `dry_run` argument must be a boolean. Omitting it or passing `True` previews eligible events; only `False` deletes events and their delivery history. `None`, numeric values, strings and containers raise `ValueError` before opening a database connection. The CLI continues to require `--apply` for deletion.

Pruning processes one batch per call (default 500 events, configurable with `--batch-size` from 1 to 1000). The reported `events` count covers that batch, not the entire backlog. The Python `Store.prune(before, dry_run=True, batch_size=500)` returns the same batch count and requires a finite cutoff. Events are selected oldest-first, with event ID breaking timestamp ties, and cutoff comparison is strictly less-than. Repeat explicit apply calls until zero events remain eligible. Preview is still the default; the eligible set may change between preview and apply. Selection and cascading delivery deletion share one write transaction. An index on delivery event IDs avoids scanning all delivery history for every deleted event. The event count is bounded; total delivery rows and transaction duration are not bounded when an event has a large replay history. Concurrent writers can still exhaust SQLite's 10-second busy wait and receive a database-locked error; retry explicitly after the maintenance transaction finishes.

Replay accepts `--timeout SECONDS` (default 10, finite and greater than zero, maximum 300). The Python `replay(..., timeout=...)` argument has the same bounds. This is a socket-operation timeout, not a deadline for the entire command including database access. Invalid ports, whitespace/control characters in target URLs and invalid timeouts are rejected before opening a connection. Targets must use percent-encoding for spaces. A peer closing the connection without a valid HTTP response is recorded as a generic connection failure; CLI errors do not include destination query strings or protocol details. No transport retry occurs automatically because the receiver may already have processed the event.

```sh
export HOOKRELAY_REPLAY_SECRET="$HOOKRELAY_SECRET"
hookrelay replay demo-1 http://127.0.0.1:8086/webhooks
hookrelay prune --older-than-hours 168
hookrelay prune --older-than-hours 168 --apply
```

Replay sends the original body and ID with a fresh timestamp and target signing secret. It records HTTP status or connection failure, does not follow redirects, and never forwards the read token. Only choose targets you control: replay can cause real side effects. Destination query strings are omitted from delivery history. Retention defaults to a dry run and deletes delivery history with each event. Pruning ends that event's deduplication window. SQLite may retain freed pages; pruning is not secure erasure or an automatic disk-space reclaim.

## Verify

```sh
python -m unittest discover -s tests -v
```

Integration tests start real loopback servers and cover signature/body/ID binding, timestamp rejection, duplicate/conflicting deliveries, concurrent writes, storage caps, authenticated reads, replay, redirect refusal, and retention. CI runs on Linux and Windows with Python 3.11 and 3.13.

## Cursor pagination

The local CLI supports navigation without a running HTTP receiver:

```sh
hookrelay page --limit 20
hookrelay page --limit 20 --cursor CURSOR_FROM_PREVIOUS_RESPONSE
```

Each response is a JSON object with `events` and `next_cursor`. Copy a non-null cursor into the next call; stop when it is null. `list` continues to return its original single JSON array. Both commands read local files directly, so filesystem permissions govern access; the HTTP read token is not used. Cursor navigation works across separate processes but does not freeze concurrent changes. Use `export` for a consistent complete snapshot.

`GET /events` returns `events` and `next_cursor`. Pass the opaque `next_cursor` as the `cursor` query parameter to continue; null means the end. Limits remain 1 to 200. Cursors order by receive time descending and ID ascending, including timestamp ties. Invalid, empty, repeated or conflicting pagination parameters return HTTP 400. Legacy `before` remains available but cannot be combined with `cursor`.

Cursor pages are live reads, not a frozen snapshot: newer inserts ahead of the boundary are excluded from later pages, older inserts may appear, and deleted events disappear. Deleting the boundary event does not invalidate its cursor. For a consistent snapshot use export. Cursors are versioned navigation data, not authorization tokens; normal read authentication remains required.

## Next steps

- Provider-specific sender examples.
- Provider-specific verification adapters with published fixtures.
- Optional encrypted storage and an operator UI after a credential/session design.

The HTTP server is deliberately loopback-only. A production deployment requires a separate server, TLS, rate limiting, and operational review.

## Database backup

Run `hookrelay backup /path/to/new-backup.db` (or `Store.backup(destination)`) to copy committed events, exact bodies, delivery attempts and schema using SQLite's online backup API. WAL content is included; copying only the live `.db` file with ordinary filesystem tools can omit committed WAL changes. The destination must be a new file in an existing directory: existing files, including the source database, are never overwritten. The CLI reports success only after the backup connection closes. Handled failures remove the newly created partial destination; abrupt process termination can leave an incomplete file. Validate backups before relying on them.

The result is a consistent SQLite database, not an export stream, and can be opened with `hookrelay --db BACKUP.db list`. Later source writes do not update it. Active writers may prolong a backup; there is no hard total-duration deadline. Both source and destination may need SQLite sidecar access. Backup files contain sensitive payloads and destination history: restrict their directory access and handle retention yourself. New files request owner-only permissions on POSIX; Windows permissions follow directory ACLs. This does not encrypt data or back up environment-held signing secrets. Never restore by overwriting a running database.

## Exact-byte export

Run `hookrelay export > events.ndjson` (or `python -m hookrelay --db PATH export`). Stdout contains only newline-delimited JSON: one object per event with `id`, `received_at` and `body_base64`. Decode `body_base64` to recover the original bytes, including whitespace and UTF-8. Treat the output as sensitive data and restrict file access; nothing is redacted.

Export reads one SQLite snapshot, ordered by receive time and ID. It fetches at most 100 records at a time rather than loading the full history into Python memory. Each batch can still hold up to 100 maximum-size payloads. Events with equal timestamps are all included. Inserts or deletions after the first row is read do not change that snapshot. A slow export retains a read transaction and can prevent WAL truncation; finish or close the generator promptly. Output interrupted by a broken pipe or process termination is a partial export, not a backup. This exports events only, not delivery attempts or signing secrets, and does not provide an import command.

Cursor pagination and exact-byte export together address the two parts of issue #2. The legacy `before` mode still has its timestamp-boundary limitation.
