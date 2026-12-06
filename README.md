# HookRelay

A local webhook workbench: verify signed JSON deliveries, keep their exact bytes in SQLite, inspect them, and replay selected events to an explicitly chosen endpoint.

This is a new implementation started on December 6, 2026. It is not a restoration of the earlier unavailable HookRelay archive.

## Intended workflow

1. Run the receiver on loopback.
2. Send JSON with an event ID, a recent Unix timestamp, and an HMAC signature.
3. Inspect captured events using the CLI or authenticated read API.
4. Replay an event deliberately from the CLI; the receiver never forwards events automatically.

The protocol signs `timestamp + "." + raw_body` using HMAC-SHA256. Duplicate IDs with identical bytes are acknowledged without storing another event; conflicting content is rejected. Payload and storage limits prevent unbounded growth.

## Scope

Python 3.11+ and SQLite, with no third-party runtime dependencies. The built-in HTTP server is intended for local development behind loopback, not direct Internet exposure. Signatures use HookRelay's own protocol, not a provider-specific GitHub or Stripe signature scheme.

Implementation, installation instructions, and automated verification are introduced through a feature pull request. Authorship and commit timestamps reflect actual work; no historical activity is reconstructed.
