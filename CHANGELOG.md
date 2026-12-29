# Changelog

## v0.0.3 (2026-12-30)

### Breaking changes

- Replace `monotelemetry.opentelemetry.TraceIdSink` with `monotelemetry.opentelemetry.SpanContextSink`. For incoming W3C headers, `monotelemetry.TraceIdSink` copies the trace ID only when both IDs are absent.
- Span capture emits one `span` event on completion. Update queries that use `span.started` or `span.ended`. Its `time` is the start time and `body.duration_s` is elapsed time in seconds.

### Features and fixes

- Fill missing `context.trace_id` and `context.span_id` from the active span. If either ID conflicts, keep both fields unchanged. With span capture enabled, events from the same emitter pick up these IDs automatically.
- Keep each OpenTelemetry span event’s name, timestamp and attributes, even when the span ends in a different scope.
- Add indexes and time-based layouts to the bundled ClickHouse, PostgreSQL and ScopeDB schemas. Existing tables require a separate migration.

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
