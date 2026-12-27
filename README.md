# MonoTelemetry for Python

Record domain events in the [MonoTelemetry](https://monotelemetry.io) format. Bind IDs to a scope once so you can follow related events across tasks and services.

## Record your first event

Use Python 3.10 or later. In a virtual environment, install the SDK.

```sh
python -m pip install monotelemetry
```

Save this as `main.py`.

```python
import monotelemetry as mtel

sink = mtel.TerminalSink()
mtel.init("uploads", sink=sink)

with mtel.scope(project_id="P7", file_id="F42"):
    mtel.event("file.uploaded", size_bytes=4096)
```

Run `python main.py`. Look for `EVENT file.uploaded` and `size_bytes=4096` in your terminal. The scope supplies `project_id` and `file_id` to every event recorded inside it.

The [Python SDK guide](https://monotelemetry.io/docs/sdk/python) shows how to carry context across services and send events to a database or OpenTelemetry.
