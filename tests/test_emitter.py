import asyncio
import logging
import shutil
import subprocess
import sys
from contextvars import copy_context
from pathlib import Path

import pytest
from opentelemetry.sdk.trace import TracerProvider

import monotelemetry as mtel
from monotelemetry.opentelemetry import SpanEventProcessor


def test_local_emitter_precedence_and_restoration(monkeypatch):
    monkeypatch.setattr(mtel._core, "_default", None)
    global_events, local, audit = [], [], []
    worker = mtel.Emitter("worker", sink=local.append)
    other = mtel.Emitter("audit", sink=audit.append)
    with mtel.scope(file_id="F42"):
        with worker.scope():
            assert mtel.Propagation().inject_headers() == {"baggage": "file_id=F42"}
            mtel.event("start", emitter="sensor")
            mtel.init("default", sink=global_events.append)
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


def test_adapters_keep_emitter_when_span_ends_outside_scope():
    events, other = [], []
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    try:
        with mtel.Emitter("worker", sink=events.append).scope(file_id="F42"):
            span = provider.get_tracer("worker").start_span("index")
            mtel.LoggingHandler().emit(logging.makeLogRecord({"msg": "hello"}))
        with mtel.Emitter("other", sink=other.append).scope(file_id="F43"):
            assert [event["name"] for event in events] == ["log"]
            provider.force_flush()
            assert [event["name"] for event in events] == ["log"]
            span.set_attribute("count", 2)
            span.add_event("indexed")
            span.end()
    finally:
        provider.shutdown()
    assert not other
    assert [e["name"] for e in events] == ["log", "span.started", "indexed", "span.ended"]
    assert all(e["context"]["file_id"] == "F42" for e in events)
    assert "count" not in events[1]["body"]["attributes"]
    assert events[3]["body"]["attributes"]["count"] == 2
    expected = int(span.get_span_context().trace_flags)
    assert events[1]["body"]["trace_flags"] == events[3]["body"]["trace_flags"] == expected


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
    mtel.init("comments", sink=records.append)
    with pytest.raises(RuntimeError):
        mtel.init("other", sink=records.append)
    with mtel.scope(user_id="42"):
        mtel.event("posted", count=2)
    assert records[0]["source"]["service"] == "comments"
    assert records[0]["context"] == {"user_id": "42"}
    assert records[0]["body"] == {"count": 2}


def test_fanout_checks_names_before_building_and_filters_each_branch(monkeypatch):
    clock = []
    monkeypatch.setattr(mtel._core, "time_ns", lambda: clock.append(1) or 1)
    plain, enriched, accepted = [], [], []
    sink = mtel.MultiSink(
        mtel.FilterSink.by_name(plain.append, lambda name: name == "sent"),
        mtel.TraceIdSink(
            mtel.FilterSink.by_name(
                mtel.FilterSink.by_event(enriched.append, lambda event: event["body"]["ok"]),
                lambda name: name == "sent",
            )
        ),
        mtel.FilterSink.by_name(accepted.append, lambda name: name == "posted"),
    )
    emitter = mtel.Emitter("app", sink=sink)
    with mtel.Propagation().receive(
        [("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")]
    ):
        emitter.event("skipped")
        assert not clock
        emitter.event("posted")
        emitter.event("sent", ok=True)
        emitter.event("sent", ok=False)
    assert len(clock) == 3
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


def test_broken_filter_and_diagnostic_handler_preserve_other_outputs(monkeypatch):
    def broken(*args):
        raise RuntimeError("offline")

    diagnostics = logging.getLogger("monotelemetry._core")
    monkeypatch.setattr(diagnostics, "handlers", [logging.Handler()])
    monkeypatch.setattr(diagnostics.handlers[0], "emit", broken)
    captured = []
    mtel.init(
        "files",
        sink=mtel.MultiSink(mtel.FilterSink.by_name(broken, broken), broken, captured.append),
    )
    mtel.event("file.uploaded")
    logger = logging.getLogger("worker")
    monkeypatch.setattr(logger, "handlers", [mtel.LoggingHandler()])
    logger.warning("retry")
    assert [row["name"] for row in captured] == ["file.uploaded", "log"]


def test_log_capture_handles_formatter_errors(monkeypatch):
    class Invalid:
        def __str__(self):
            raise RuntimeError("format failed")

    captured = []
    mtel.init("files", sink=captured.append)
    logger = logging.getLogger("worker")
    monkeypatch.setattr(logger, "handlers", [mtel.LoggingHandler()])
    monkeypatch.setattr(logging, "raiseExceptions", False)
    logger.warning("upload %s", Invalid())
    logger.warning("done")
    assert [row["body"]["message"] for row in captured] == ["done"]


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


def test_terminal_distinguishes_domain_fields_and_log_levels(capsys):
    sink = mtel.TerminalSink(color=False)
    with mtel.Emitter("comments", sink=sink) as app, app.scope(post_id="P42"):
        mtel.event("comment.posted", level="user", note="a\nb")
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
    assert ' EVENT comment.posted level="user" note="a\\nb"' in event
    assert 'post_id="P42"' in event and "service=" not in event
    assert ' WARN  log message="delayed"' in log and "levelname=" not in log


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
        assert 'service="comments"' in row
