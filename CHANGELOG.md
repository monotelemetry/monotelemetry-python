# Changelog

## v0.0.2 (2026-12-28)

### Breaking changes

- Require Python 3.11 or later.
- Terminal output prints the event name and original field keys. Pass `show_source=True` to include source fields such as the caller location.
- Let `RecursionError` propagate through event delivery and logging. If a database worker exits unexpectedly, stop accepting events and wake callers waiting for a flush.

### Features and fixes

- Bind parameters and literal fields to synchronous and asynchronous functions with `@mtel.scope("file_id", channel="api")`.
- Write one event per line with `JSONSink`. Encode non-finite numbers as `null` and reject circular references without interrupting subsequent events.
- Skip oversized BigQuery rows without dropping neighboring rows.

## v0.0.1 (2026-12-27)

- Record events with `monotelemetry.event` and bind context with `monotelemetry.scope` across synchronous and asynchronous calls.
- Propagate W3C Baggage and Trace Context through HTTP and gRPC integrations.
- Send events to the terminal, databases or OpenTelemetry. Capture records from Python logging, Loguru and OpenTelemetry spans.
