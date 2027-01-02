import json
import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO, StringIO, TextIOWrapper

import monotelemetry as mtel


def test_json_lines_preserve_each_scope_and_flush_without_closing(tmp_path):
    path = tmp_path / "events.jsonl"
    with path.open("w", encoding="utf-8") as output:
        with mtel.Emitter("uploads", sink=mtel.JSONSink(output), workers=4) as app:
            app.event("worker.started")
            app.flush()
            assert json.loads(path.read_text())["body"] == {}

            def upload(index):
                with app.scope(file_id=str(index)):
                    mtel.event(
                        "file.uploaded", file_id="local", details=[None, False, f"图\n{index}"]
                    )

            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(upload, range(32)))
        assert not output.closed
        lines = path.read_text().splitlines()
        assert len(lines) == 33
        assert json.loads(lines[0])["context"] == {}
        events = [json.loads(line) for line in lines[1:]]
        assert {e["context"]["file_id"] for e in events} == {str(i) for i in range(32)}
        for event in events:
            assert set(event) == {"time", "name", "body", "source", "context"}
            assert event["source"]["workers"] == 4
            assert event["source"]["service"] == "uploads"
            assert event["body"]["file_id"] == "local"
            assert event["body"]["details"] == [None, False, "图\n" + event["context"]["file_id"]]


def test_json_stdout_flushes_captured_logs_before_shutdown(monkeypatch, capsys):
    pipe = BytesIO()
    monkeypatch.setattr(sys, "stdout", TextIOWrapper(pipe, encoding="utf-8"))
    with mtel.Emitter("uploads", sink=mtel.JSONSink()) as app, app.scope(file_id="F42"):
        mtel.LoggingHandler().emit(logging.makeLogRecord({"msg": "a\nb", "levelname": "WARNING"}))
        line = pipe.getvalue()
    assert not capsys.readouterr().err
    assert line.count(b"\n") == 1
    record = json.loads(line)
    assert record["name"] == "log"
    assert record["body"]["message"] == "a\nb"
    assert record["body"]["levelname"] == "WARNING"
    assert record["context"] == {"file_id": "F42"}


def test_nonfinite_numbers_become_null_without_changing_other_fields(capfd):
    output = StringIO()
    sinks = mtel.MultiSink(mtel.JSONSink(output), mtel.TerminalSink(color=False))
    samples = [1.5, {"score": float("inf")}, (float("-inf"), "NaN")]
    with mtel.Emitter(sink=sinks, limit=float("nan")) as app:
        app.event("measurement", samples=samples, ok=True)
    event = json.loads(output.getvalue())
    assert event["source"]["limit"] is None
    assert event["body"] == {"samples": [1.5, {"score": None}, [None, "NaN"]], "ok": True}
    assert samples[1]["score"] == float("inf")
    assert 'samples=[1.5,{"score":null},[null,"NaN"]]' in capfd.readouterr().err


def test_json_sink_isolates_failures_and_recovers(capfd):
    class Writer(StringIO):
        failures = 2

        def write(self, line):
            mtel.event("recursive.write")
            if self.failures:
                self.failures -= 1
                raise OSError("private reason")
            return super().write(line)

    output = Writer()
    records = []
    with (
        mtel.Emitter(sink=mtel.MultiSink(mtel.JSONSink(output), records.append)) as app,
        app.scope(),
    ):
        for _ in range(2):
            app.event("file.uploaded", details={("invalid",): 1})
            app.event("file.uploaded", label="private value")
        app.event("file.indexed")
    assert len(records) == 5
    rows = [json.loads(line) for line in output.getvalue().splitlines()]
    assert [row["body"] for row in rows] == [{"details": None}, {"label": "private value"}, {}]
    assert rows[-1]["name"] == "file.indexed"
    stderr = capfd.readouterr().err
    assert stderr.count("JSONSink write failed") == 1
    assert stderr.count("JSON encoding failed") == 1
    assert "private" not in stderr


def test_json_sink_nulls_cyclic_fields_but_allows_repeated_objects(capfd):
    output = StringIO()
    cycle = []
    cycle.append(cycle)
    shared = {"page": 1}
    with mtel.Emitter("files", sink=mtel.JSONSink(output), invalid=cycle) as app:
        app.event("invalid", details=cycle, ok=True)
        app.event("file.indexed", details=[shared, shared])
    assert "JSON encoding failed (ValueError)" in capfd.readouterr().err
    first, second = map(json.loads, output.getvalue().splitlines())
    assert first["body"] == {"details": None, "ok": True}
    assert first["source"]["invalid"] is None
    assert first["source"]["service"] == "files"
    assert second["body"]["details"] == [shared, shared]


def test_broken_string_conversion_is_limited_to_one_field(capfd):
    class Broken:
        def __str__(self):
            raise RuntimeError("private value")

    output = StringIO()
    with mtel.Emitter(
        sink=mtel.MultiSink(mtel.TerminalSink(color=False), mtel.JSONSink(output))
    ) as app:
        app.event("saved", label=Broken(), ok=True)
    assert json.loads(output.getvalue())["body"] == {"label": None, "ok": True}
    message = capfd.readouterr().err
    assert "saved label=null ok=true" in message
    assert "private value" not in message


def test_nonfinite_numbers_do_not_repeat_field_conversion():
    class Label:
        def __init__(self):
            self.calls = 0

        def __str__(self):
            self.calls += 1
            return "ready"

    output = StringIO()
    label = Label()
    with mtel.Emitter(sink=mtel.JSONSink(output)) as app:
        app.event("measurement", label=label, value=float("nan"))
    assert json.loads(output.getvalue())["body"] == {"label": "ready", "value": None}
    assert label.calls == 1
