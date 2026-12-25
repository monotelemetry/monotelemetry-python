import asyncio
import logging

import pytest
from opentelemetry.sdk.trace import TracerProvider

import monotelemetry as mtel
from monotelemetry.tracing import SpanEventProcessor


def test_local_emitter_precedence_and_restoration(monkeypatch):
    monkeypatch.setattr(mtel._core, "_default", None)
    global_events, local, audit = [], [], []
    worker = mtel.Emitter("worker", sink=local.append)
    other = mtel.Emitter("audit", sink=audit.append)
    with mtel.scope(file_id="F42"):
        with worker.scope():
            assert mtel.Propagation("file_id", "emitter").inject() == "file_id=F42"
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
        assert record["source"]["location"].startswith("test_emitter.py:")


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


def test_adapters_keep_emitter_when_span_ends_outside_scope():
    events, other = [], []
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    try:
        with mtel.Emitter("worker", sink=events.append).scope(file_id="F42"):
            span = provider.get_tracer("worker").start_span("index")
            mtel.LoggingHandler().emit(logging.makeLogRecord({"msg": "hello"}))
        with mtel.Emitter("other", sink=other.append).scope(file_id="F43"):
            span.add_event("indexed")
            span.end()
    finally:
        provider.shutdown()
    assert not other
    assert [e["name"] for e in events] == ["span.started", "log", "indexed", "span.ended"]
    assert all(e["context"]["file_id"] == "F42" for e in events)
