import asyncio
import logging
import re
import shutil
import subprocess
import sys
from contextvars import copy_context
from pathlib import Path

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF

import monotelemetry as mtel
from monotelemetry.opentelemetry import SpanContextSink, SpanEventProcessor
from monotelemetry.tracecontext import TraceIdSink


def test_local_emitter_precedence_and_restoration(init_emitter):
    global_events, local, audit = [], [], []
    worker = mtel.Emitter("worker", sink=local.append)
    other = mtel.Emitter("audit", sink=audit.append)
    with mtel.scope(file_id="F42"):
        with worker.scope():
            assert mtel.inject_headers() == {"baggage": "file_id=F42"}
            mtel.event("start", emitter="sensor")
            init_emitter("default", sink=global_events.append)
            other.event("explicit")
            with pytest.raises(ValueError), other.scope(file_id="F43"):
                mtel.event("nested")
                raise ValueError
            mtel.event("done")
        mtel.event("default")

    assert [e["name"] for e in local] == ["start", "done"]
    assert local[0]["body"] == {"emitter": "sensor"}
    assert [e["name"] for e in audit] == ["explicit", "nested"]
    assert [e["name"] for e in global_events] == ["default"]
    assert audit[1]["context"] == {"file_id": "F43"}
    for record in [*global_events, *local, audit[0]]:
        assert record["context"] == {"file_id": "F42"}
        assert record["source"]["code_location"].startswith("test_emitter.py:")


def test_scope_inherits_on_entry_and_copy_context_keeps_submission_bindings():
    events = []
    uploader = mtel.Emitter("uploads", sink=events.append)
    indexer = mtel.Emitter("indexer", sink=events.append)
    with uploader.scope(project_id="P7"):
        file = mtel.scope(file_id="F42")
        job = indexer.scope(file_id="F42")
        saved = copy_context()

    with indexer.scope(project_id="P8"):
        with file:
            mtel.event("file.opened")
        saved.run(mtel.event, "file.uploaded")
    with uploader.scope(project_id="P9"), job:
        mtel.event("file.indexed")

    assert [(e["source"]["service"], e["context"]) for e in events] == [
        ("indexer", {"project_id": "P8", "file_id": "F42"}),
        ("uploads", {"project_id": "P7"}),
        ("indexer", {"project_id": "P9", "file_id": "F42"}),
    ]


def test_concurrent_emitters_keep_task_context():
    async def run(service):
        events = []
        app = mtel.Emitter(service, sink=events.append)

        async def child():
            await asyncio.sleep(0)
            mtel.event("child")

        with app.scope(file_id=service):
            task = asyncio.create_task(child())
            await asyncio.sleep(0)
            mtel.event("parent")
        await task
        assert len(events) == 2
        for event in events:
            assert event["source"]["service"] == service
            assert event["context"] == {"file_id": service}

    async def main():
        await asyncio.gather(run("one"), run("two"))

    asyncio.run(main())


def test_library_can_import_before_init_without_optional_packages(tmp_path):
    package = Path(mtel.__file__).parent
    shutil.copytree(package, tmp_path / "monotelemetry")
    fixtures = Path(__file__).parent / "fixtures"
    script = """
import sys
from importlib.util import find_spec

assert find_spec("opentelemetry") is None
sys.path[:0] = sys.argv[1:3]
from comments import post

post("before")
sys.path.insert(0, sys.argv[3])
import monotelemetry as mtel
from monotelemetry.tracecontext import TraceIdSink

events = []
mtel.init("api", sink=events.append)
with mtel.scope(post_id="P42"):
    with mtel.Emitter("job", sink=events.append).scope():
        post("C1")
    post("C2")
assert mtel.context() == {}
assert len(events) == 2
for record, service, comment in zip(events, ("job", "api"), ("C1", "C2")):
    assert record["source"]["component"] == "comments"
    assert record["source"]["service"] == service
    assert record["name"] == "comment.posted"
    assert record["context"] == {"post_id": "P42", "comment_id": comment}
"""
    result = subprocess.run(
        [sys.executable, "-IS", "-c", script, fixtures, tmp_path, package.parent],
        check=True,
        capture_output=True,
    )
    assert result.stdout == result.stderr == b""


def test_span_capture_works_without_the_logs_sdk():
    script = """
import sys

sys.modules["opentelemetry.sdk.logs"] = None
sys.modules["opentelemetry.sdk._logs"] = None

from monotelemetry.opentelemetry import SpanEventProcessor

SpanEventProcessor()
"""
    subprocess.run([sys.executable, "-c", script], check=True)


def test_span_uses_emitter_and_context_at_end():
    events, other = [], []
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    try:
        with mtel.Emitter("worker", sink=events.append).scope(file_id="F42", phase="start"):
            span = provider.get_tracer("worker").start_span("index")
            span.add_event("indexed")
            mtel.LoggingHandler().emit(logging.makeLogRecord({"msg": "hello"}))
        with mtel.Emitter("other", sink=other.append).scope(file_id="F43", user_id="U7"):
            assert [event["name"] for event in events] == ["log"]
            provider.force_flush()
            assert [event["name"] for event in events] == ["log"]
            span.set_attribute("count", 2)
            span.end()
            assert mtel.context() == {"file_id": "F43", "user_id": "U7"}
    finally:
        provider.shutdown()
    assert [e["name"] for e in events] == ["log"]
    assert [e["name"] for e in other] == ["span", "indexed"]
    assert events[0]["context"] == {"file_id": "F42", "phase": "start"}
    identity = span.get_span_context()
    for event in other:
        assert event["source"]["service"] == "other"
        assert event["context"] == {
            "file_id": "F43",
            "user_id": "U7",
            "trace_id": f"{identity.trace_id:032x}",
            "span_id": f"{identity.span_id:016x}",
        }
    assert other[0]["body"]["attributes"]["count"] == 2
    expected = int(span.get_span_context().trace_flags)
    assert other[0]["body"]["trace_flags"] == expected


def test_capture_route_keeps_current_ids_and_separates_same_named_events(monkeypatch):
    direct, captured = [], []
    provider = TracerProvider()
    logger = logging.getLogger("worker")
    monkeypatch.setattr(logger, "propagate", False)
    with mtel.Emitter("capture", sink=captured.append) as output:
        handler = mtel.LoggingHandler(logging.INFO, emitter=output)
        monkeypatch.setattr(logger, "handlers", [handler])
        provider.add_span_processor(SpanEventProcessor(emitter=output))
        try:
            with mtel.Emitter("app", sink=direct.append) as app, app.scope(file_id="F42"):
                logger.warning("done", extra={"event_name": "file.indexed"})
                with provider.get_tracer("worker").start_as_current_span("index") as span:
                    span.add_event("file.indexed")
                mtel.event("file.indexed")
        finally:
            handler.close()
            provider.shutdown()
        output.event("still.open")
    assert [event["name"] for event in direct] == ["file.indexed"]
    assert [event["name"] for event in captured] == [
        "file.indexed",
        "span",
        "file.indexed",
        "still.open",
    ]
    assert all(event["context"]["file_id"] == "F42" for event in captured[:3])
    assert all(event["source"]["service"] == "capture" for event in captured)


def test_span_resolves_default_at_end_and_ignores_sink_spans(init_emitter):
    events = []
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    tracer = provider.get_tracer("jobs")

    def capture(event):
        events.append((event["source"]["service"], event["body"]["span_name"]))
        tracer.start_span("write").end()

    try:
        first = tracer.start_span("first")
        with mtel.Emitter("worker", sink=capture).scope():
            unbound = tracer.start_span("unbound")
            fallback = tracer.start_span("fallback")
        unbound.end()
        init_emitter("default", sink=capture)
        first.end()
        fallback.end()
    finally:
        provider.shutdown()
    assert events == [("default", "first"), ("default", "fallback")]


@pytest.mark.parametrize("value", [42, True, None, [], {"id": 7}])
def test_rejects_non_string_context(value):
    with pytest.raises(TypeError), mtel.scope(user_id=value):
        pytest.fail("invalid context")


def test_sink_required_before_installing_an_emitter(capsys):
    for create in (mtel.init, mtel.Emitter):
        with pytest.raises(TypeError, match="sink"):
            create("comments")
        with pytest.raises(TypeError, match="sink"):
            create("comments", sink=None)

    records = []
    with mtel.Emitter(sink=records.append, node_id="N1") as local:
        local.event("ready")
    assert "service" not in records[0]["source"]
    assert records[0]["source"]["node_id"] == "N1"
    with mtel.init("comments", sink=records.append):
        mtel.event("posted")
    assert records[1]["source"]["service"] == "comments"
    assert capsys.readouterr().out == ""


def test_init_once_and_string_context():
    records = []
    with mtel.init("comments", sink=records.append):
        with pytest.raises(RuntimeError):
            mtel.init("other", sink=records.append)
        with mtel.scope(user_id="42"):
            mtel.event("posted", count=2)
    assert records[0]["source"]["service"] == "comments"
    assert records[0]["context"] == {"user_id": "42"}
    assert records[0]["body"] == {"count": 2}


def test_fanout_checks_names_before_building_and_filters_each_branch():
    formatted = []

    class Failure(Exception):
        def __str__(self):
            formatted.append(self.args[0])
            return self.args[0]

    plain, enriched, accepted = [], [], []
    sink = mtel.MultiSink(
        mtel.FilterSink.by_name(plain.append, lambda name: name == "sent"),
        TraceIdSink(
            mtel.FilterSink.by_name(
                mtel.FilterSink.by_event(enriched.append, lambda event: event["body"]["ok"]),
                lambda name: name == "sent",
            )
        ),
        mtel.FilterSink.by_name(accepted.append, lambda name: name == "posted"),
    )
    emitter = mtel.Emitter("app", sink=sink)
    with mtel.receive([("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")]):
        emitter.event("skipped", error=Failure("skipped"))
        assert not formatted
        emitter.event("posted", error=Failure("posted"))
        emitter.event("sent", ok=True)
        emitter.event("sent", ok=False)
    assert formatted and set(formatted) == {"posted"}
    assert len(accepted) == len(enriched) == 1
    assert len(plain) == 2
    assert plain[0]["context"] == {}
    assert enriched[0]["context"] == {"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"}


def test_failing_sink_does_not_mutate_or_interrupt_siblings():
    captured = []

    def fail(event):
        event["body"]["ids"].clear()
        raise RuntimeError("offline")

    mtel.Emitter("app", sink=mtel.MultiSink(fail, captured.append)).event("posted", ids=[1])
    assert captured[0]["body"] == {"ids": [1]}


@pytest.mark.parametrize(
    "error", [RecursionError, KeyboardInterrupt, SystemExit, asyncio.CancelledError]
)
def test_sink_propagates_control_flow_and_restores_delivery(error, monkeypatch):
    captured = []

    def fail(event):
        if event["name"] != "saved":
            raise error

    logger = logging.getLogger("worker")
    monkeypatch.setattr(logger, "handlers", [mtel.LoggingHandler()])
    monkeypatch.setattr(logger, "propagate", False)
    with mtel.Emitter(sink=mtel.MultiSink(fail, captured.append)) as app, app.scope():
        with pytest.raises(error):
            mtel.event("failed")
        with pytest.raises(error):
            logger.warning("retry")
        mtel.event("saved")
    assert [row["name"] for row in captured] == ["saved"]


def test_recursion_error_escapes_filters_and_cleanup():
    class Sink:
        def __call__(self, event):
            pytest.fail("the filter should run first")

        def flush(self):
            raise RecursionError("flush")

        def close(self):
            raise RecursionError("close")

    def accept(name):
        raise RecursionError("filter")

    sink = mtel.MultiSink(mtel.FilterSink.by_name(Sink(), accept))
    app = mtel.Emitter(sink=sink)
    with pytest.raises(RecursionError, match="filter"):
        sink.enabled("saved")
    with pytest.raises(RecursionError, match="filter"):
        app.event("saved")
    with pytest.raises(RecursionError, match="flush"):
        app.flush()
    with pytest.raises(RecursionError, match="close"):
        app.close()


def test_terminal_propagates_recursion_during_field_formatting():
    class Label:
        def __str__(self):
            raise RecursionError("label")

    with (
        mtel.Emitter(sink=mtel.TerminalSink()) as app,
        pytest.raises(RecursionError, match="label"),
    ):
        app.event("saved", label=Label())


def test_broken_filter_preserves_other_outputs(monkeypatch, caplog):
    def broken(*args):
        raise RuntimeError("offline")

    captured = []
    logger = logging.getLogger("worker")
    monkeypatch.setattr(logger, "handlers", [mtel.LoggingHandler()])
    monkeypatch.setattr(logger, "propagate", False)
    sink = mtel.MultiSink(mtel.FilterSink.by_name(broken, broken), broken, captured.append)
    with mtel.init("files", sink=sink):
        mtel.event("file.uploaded")
        logger.warning("retry")
    assert not caplog.records
    assert [row["name"] for row in captured] == ["file.uploaded", "log"]


def test_emitter_reports_callback_failures_once_and_keeps_draining(capfd, caplog):
    captured = []

    def unavailable(event):
        if event["name"] == "failed":
            raise OSError("private details")

    def enabled(name):
        if name == "rejected":
            raise ValueError("private details")
        return True

    app = mtel.Emitter(
        "worker",
        sink=mtel.MultiSink(mtel.FilterSink.by_name(unavailable, enabled), captured.append),
    )
    for _ in range(5):
        app.event("failed")
    message = capfd.readouterr().err
    assert message.count("unavailable delivery failed (OSError)") == 1
    assert "private details" not in message
    app.flush()
    assert not capfd.readouterr().err
    app.event("saved")
    app.flush()
    app.event("rejected")
    app.close()
    message = capfd.readouterr().err
    assert "ValueError" in message and "private details" not in message
    assert not caplog.records
    assert [item["name"] for item in captured] == ["failed"] * 5 + ["saved", "rejected"]


def test_multiple_sinks_report_errors_directly_without_logging(capfd, caplog):
    def first(event):
        raise ValueError()

    def second(event):
        raise PermissionError()

    app = mtel.Emitter(
        "test", sink=mtel.MultiSink(first, mtel.FilterSink.by_event(second, lambda _: True))
    )
    app.event("comment.posted")
    message = capfd.readouterr().err
    assert "first delivery failed (ValueError)" in message
    assert "FilterSink delivery failed (PermissionError)" in message
    assert not caplog.records
    app.close()


def test_terminal_keeps_repeated_names_and_log_fields(capsys):
    sink = mtel.TerminalSink(color=False)
    with mtel.Emitter("comments", sink=sink) as app, app.scope(post_id="P42"):
        mtel.event("comment.posted", post_id="local", note="a\nb")
        mtel.LoggingHandler().emit(
            logging.makeLogRecord(
                {
                    "name": "worker",
                    "msg": "delayed",
                    "levelname": "WARNING",
                    "levelno": 30,
                }
            )
        )
    captured = capsys.readouterr()
    assert not captured.out
    event, log = captured.err.splitlines()
    time, fields = event.split(" ", 1)
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", time)
    assert fields == 'comment.posted post_id="local" note="a\\nb" post_id="P42"'
    assert log.split(" ", 1)[1] == (
        'log message="delayed" levelname="WARNING" levelno=30 post_id="P42"'
    )


def test_terminal_lines_from_concurrent_publishers(capsys):
    from concurrent.futures import ThreadPoolExecutor
    from decimal import Decimal
    from uuid import UUID

    sink = mtel.TerminalSink(show_source=True)
    with mtel.Emitter("comments", sink=sink) as app:

        def publish(i):
            with app.scope(comment_id=f"C{i}"):
                mtel.event("comment.posted", author=UUID(int=i), weight=Decimal("0.125"))

        with ThreadPoolExecutor(max_workers=8) as workers:
            list(workers.map(publish, range(64)))
    rows = capsys.readouterr().err.splitlines()
    assert len(rows) == 64
    for row in rows:
        idx = int(row.split('comment_id="C')[1].rstrip('"'))
        assert f'author="{UUID(int=idx)}" weight="0.125"' in row
        assert ' service="comments"' in row


def test_only_wrapped_sinks_follow_unsampled_spans_without_changing_baggage():
    events = []
    plain = []
    provider = TracerProvider(sampler=ALWAYS_OFF)
    processor = SpanEventProcessor()
    provider.add_span_processor(processor)
    tracer = provider.get_tracer("storage")
    try:
        with (
            mtel.Emitter(sink=mtel.MultiSink(SpanContextSink(events.append), plain.append)) as app,
            app.scope(file_id="F42"),
            tracer.start_as_current_span("read") as parent,
        ):
            app.event("file.opened")
            with tracer.start_as_current_span("lookup") as child:
                mtel.event("cache.miss")
                with mtel.scope(trace_id="explicit"):
                    app.event("explicit")
                assert mtel.inject_headers() == {"baggage": "file_id=F42"}
            second = SpanEventProcessor()
            processor.shutdown()
            processor.shutdown()
            app.event("file.read")
            second.shutdown()
            app.event("detached")
    finally:
        provider.shutdown()

    outer = parent.get_span_context()
    inner = child.get_span_context()
    fields = {"file_id": "F42"}
    ids = {**fields, "trace_id": f"{outer.trace_id:032x}", "span_id": f"{outer.span_id:016x}"}
    assert inner.span_id != outer.span_id
    assert [event["context"] for event in events] == [
        ids,
        {**ids, "span_id": f"{inner.span_id:016x}"},
        {**fields, "trace_id": "explicit"},
        ids,
        ids,
    ]
    assert [event["context"] for event in plain] == [
        fields,
        fields,
        {**fields, "trace_id": "explicit"},
        fields,
        fields,
    ]


@pytest.mark.parametrize("multi", [False, True])
def test_map_isolates_the_caller_and_later_events(multi):
    rows = []
    labels = {"role": "uploader"}

    def redact(event):
        if event["name"] == "first":
            del event["source"]["labels"]["role"]
            del event["body"]["labels"]["role"]
        return event

    sink = mtel.MapSink(rows.append, redact)
    if multi:
        sink = mtel.MultiSink(sink, lambda event: None)
    with mtel.Emitter(labels=labels, sink=sink) as app:
        app.event("first", labels=labels)
        app.event("second", labels=labels)
    assert labels == {"role": "uploader"}
    for group in ("body", "source"):
        assert rows[0][group]["labels"] == {}
        assert rows[1][group]["labels"] == labels


def test_map_selects_by_transformed_name_and_drains_the_wrapped_sink():
    calls = []

    class Output:
        def __call__(self, event):
            calls.append(event["name"])

        def flush(self):
            calls.append("flush")

        def close(self):
            calls.append("close")

    output = mtel.FilterSink.by_name(Output(), lambda name: name == "public")
    sink = mtel.MapSink(output, lambda event: {**event, "name": event["body"]["alias"]})
    with mtel.Emitter(sink=sink) as app:
        app.event("internal", alias="public")
        app.event("public", alias="internal")
        app.flush()
    assert calls == ["public", "flush", "close"]


def test_custom_sink_errors_do_not_imply_database_failures(capfd):
    class CatalogException(Exception):
        pass

    def unavailable(event):
        raise CatalogException("branch does not exist")

    with mtel.Emitter(sink=unavailable) as app:
        app.event("file.saved")
    message = capfd.readouterr().err
    assert "unavailable delivery failed (CatalogException)" in message
    assert "does not exist" not in message
