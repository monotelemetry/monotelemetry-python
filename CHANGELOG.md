# Changelog

## v0.0.1 (2026-12-27)

- Record events with `monotelemetry.event` and bind context with `monotelemetry.scope` across synchronous and asynchronous calls.
- Propagate W3C Baggage and Trace Context through HTTP and gRPC integrations.
- Send events to the terminal, databases or OpenTelemetry. Capture records from Python logging, Loguru and OpenTelemetry spans.
