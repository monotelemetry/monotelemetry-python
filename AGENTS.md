# Repository Guidelines

## Field and Header Precedence

- When adding fields to Context, Body or Source, fill only missing keys within that group. Preserve existing values, including `""`, `false`, `0` and `null` wherever the field type allows them.
- Explicit replacement may overwrite a value. A nested scope may shadow inherited keys. Keep the parent scope unchanged and restore its bindings when the nested scope ends.
- When a single input permits duplicate keys, keep the last valid value and its properties. Apply this rule while parsing the input, before merging it into existing fields.
- On extraction, preserve local Context values and their properties. On injection, preserve existing Baggage members and their properties and append only missing members.
- Match HTTP header names case-insensitively and Baggage member keys case-sensitively. If either `traceparent` or `tracestate` is present, inject neither.
- Test key conflicts, nested scope restoration and repeated injection. Injecting twice must leave the same members and properties as injecting once.

## Event Delivery Failures

- Report invalid configuration at setup. Handle delivery failures inside the SDK so application code can continue and other sinks can still receive events. Preserve errors from application code.
- Keep `event`, `flush` and `close` returning `None` on delivery failure. Use `_Isolate` around sink calls and `_warn` from `monotelemetry._core` for diagnostics.
- Use stderr as the only diagnostic channel for delivery failures. Never route diagnostics through application loggers or telemetry sinks. Keep successful retries silent and report a failed write only after any safe retries are exhausted.
- Identify the sink, failed operation and a safe reason. Distinguish encoding errors, oversized events, queue limits, closed sinks and write failures. Include the batch size when known. Never print event data, credentials, connection strings or raw driver errors.
- Limit repeated warnings to once per minute per sink and cause. Keep variable details such as batch size out of the rate limit key.
- Keep only the state needed to bound queues, drain pending writes and produce actionable diagnostics. Do not add cumulative delivery counters, public statistics, error callbacks or delivery status flags.
- Test observable behavior by checking stderr and subsequent deliveries. Cover redaction, rate limiting and recovery without inspecting internal counters.
