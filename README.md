# MonoTelemetry for Python

MonoTelemetry is an open event format. The Python SDK records what happens in your application and carries shared IDs through related work. You can follow one file across services or compare uploads across projects using the same events.

[**Python guide**](https://monotelemetry.io/docs/sdk/python) · [**PyPI**](https://pypi.org/project/monotelemetry/) · [**Event specification**](https://monotelemetry.io/docs/specification)

## Record related events

Use Python 3.11 or later. Install the SDK in a virtual environment.

```sh
python -m pip install monotelemetry
```

Save this as `main.py`.

```python
import monotelemetry as mtel

sink = mtel.TerminalSink()
with mtel.init("uploads", sink=sink):
    with mtel.scope(project_id="P7", file_id="F42"):
        mtel.event("file.uploaded", size_bytes=4096)
        mtel.event("file.indexed", pages=3)
```

Run `python main.py`. Look for `file.uploaded` and `file.indexed` in the terminal. Both lines should include `project_id="P7"` and `file_id="F42"`.

- **Body** describes one occurrence. Only the upload records `size_bytes` and only indexing records `pages`.
- **Source** describes where the event came from. The emitter supplies `service`. The terminal hides source fields by default.
- **Context** carries the IDs shared by both events. A `with mtel.scope(...)` block inherits the active IDs on entry and restores the previous values on exit.

## Carry IDs into an asyncio task

An asyncio task inherits the context active when you create it. The task keeps those IDs even when you await it after leaving the block.

Replace `main.py` with this example.

```python
import asyncio
import monotelemetry as mtel


async def index():
    mtel.event("file.indexed", pages=3)


async def main():
    with mtel.scope(project_id="P7", file_id="F42"):
        mtel.event("file.uploaded", size_bytes=4096)
        task = asyncio.create_task(index())
    await task


with mtel.init("uploads", sink=mtel.TerminalSink()):
    asyncio.run(main())
```

Run `python main.py` again. Both events should still carry `project_id="P7"` and `file_id="F42"`.

## Choose a destination

Pass a sink to `mtel.init` at startup. `TerminalSink` writes a summary to standard error. Use `mtel.JSONSink()` for [JSON Lines](https://monotelemetry.io/docs/sdk/python#json-lines) on standard output.

To store events, choose a [database sink](https://monotelemetry.io/docs/sdk/python#database-sinks). To create a missing table at startup, pass `auto_create_table=True` to its constructor.

The `with mtel.init(...)` block drains pending writes on exit. In a service, keep the returned emitter and call `app.close()` after active tasks finish and before closing the database client. Use `app.flush()` when more events will follow. Delivery failures go to standard error.

Use `mtel.Emitter` for an independent emitter. `with app.scope():` selects it for the block and keeps the existing IDs. See [custom emitters and routing](https://monotelemetry.io/docs/sdk/python#custom-emitters-and-routing) for filtering and sending events to multiple destinations.

## Integrations

Enable propagation only on [trusted routes and clients](https://monotelemetry.io/docs/context-propagation#trust-boundaries). The adapters carry shared IDs in W3C Baggage and forward incoming Trace Context.

- [HTTP and gRPC](https://monotelemetry.io/docs/sdk/python#http-and-grpc-propagation) — ASGI, WSGI, HTTPX, Requests and gRPC.
- [Database sinks](https://monotelemetry.io/docs/sdk/python#database-sinks) — BigQuery, ClickHouse, DuckDB, PostgreSQL, ScopeDB and Snowflake.
- [Log and span capture](https://monotelemetry.io/docs/sdk/python#log-and-span-capture) — logging, Loguru and OpenTelemetry spans.
- [OpenTelemetry export](https://monotelemetry.io/docs/sdk/python#opentelemetry-export) — use an existing logger provider or configure an OTLP exporter.

## Look up an API

In a Python shell, run `import monotelemetry as mtel` and then `help(mtel.scope)` to see the contract and a runnable example. Use `help(mtel.Emitter)` to inspect the methods on an independent emitter.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).
