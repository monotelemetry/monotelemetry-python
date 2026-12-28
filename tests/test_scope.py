import asyncio
import inspect

import pytest

import monotelemetry as mtel


def test_empty_context_keys_are_ignored_while_empty_values_shadow_parent_fields():
    @mtel.scope("", "file_id")
    def upload(file_id="", *, pages=None):
        mtel.event("file.uploaded", pages=pages)

    events = []
    with mtel.Emitter(sink=events.append) as app, app.scope(**{"": "ignored", "file_id": "outer"}):
        with mtel.scope(**{"": "ignored"}):
            upload()
        assert mtel.context() == {"file_id": "outer"}
    assert events[0]["context"] == {"file_id": ""}
    assert mtel.add_context(events[0], "", "ignored") is events[0]
    assert mtel.add_context(events[0], "file_id", "other")["context"] == {"file_id": ""}


def test_scope_decorator_method_binds_only_selected_parameters_to_the_local_emitter():
    class Indexer:
        @mtel.scope("project_id", "file_id")
        def index(self, project_id, /, pages, *, file_id="default"):
            mtel.event("file.indexed", page_count=pages)
            return pages

    events = []
    indexer = Indexer()
    with mtel.Emitter("indexer", sink=events.append) as app, app.scope(request_id="R1"):
        assert indexer.index("P7", 3) == 3
        assert indexer.index("P8", pages=5, file_id="F42") == 5
        assert mtel.context() == {"request_id": "R1"}

    assert [event["context"] for event in events] == [
        {"request_id": "R1", "project_id": "P7", "file_id": "default"},
        {"request_id": "R1", "project_id": "P8", "file_id": "F42"},
    ]
    assert all(e["source"]["code_location"].startswith("test_scope.py:") for e in events)


def test_scope_decorator_restores_shadowed_baggage_on_error():
    propagation = mtel.Propagation()

    @mtel.scope("file_id")
    def upload(file_id):
        assert propagation.inject_headers() == {"baggage": "file_id=F42,project_id=P7;shared"}
        raise OSError("save failed")

    headers = {"baggage": "file_id=outer;local,project_id=P7;shared"}
    with propagation.receive(headers):
        with pytest.raises(OSError, match="save failed"):
            upload(file_id="F42")
        assert propagation.inject_headers() == headers


def test_async_scope_inherits_on_execution_and_follows_child_tasks():
    async def main():
        ready = asyncio.Event()

        async def index():
            await ready.wait()
            return mtel.context()

        @mtel.scope("file_id", channel="api")
        async def upload(file_id: str):
            await asyncio.sleep(0)
            return asyncio.create_task(index())

        assert inspect.iscoroutinefunction(upload)
        assert inspect.signature(upload) == inspect.signature(upload.__wrapped__)
        pending = upload("F1")
        with mtel.scope(project_id="P7", file_id="outer"):
            tasks = await asyncio.gather(pending, upload(file_id="F2"))
            assert mtel.context() == {"project_id": "P7", "file_id": "outer"}
        ready.set()
        assert await asyncio.gather(*tasks) == [
            {"project_id": "P7", "file_id": "F1", "channel": "api"},
            {"project_id": "P7", "file_id": "F2", "channel": "api"},
        ]

    asyncio.run(main())


def test_cancelled_scope_covers_cleanup_and_restores_the_caller_in_the_same_task():
    @mtel.scope(channel="api")
    async def index():
        try:
            asyncio.get_running_loop().call_soon(asyncio.current_task().cancel)
            await asyncio.Future()
        finally:
            assert mtel.context() == {"channel": "api"}

    async def main():
        assert inspect.iscoroutinefunction(index)
        with mtel.scope(channel="outer"):
            with pytest.raises(asyncio.CancelledError):
                await index()
            assert mtel.context() == {"channel": "outer"}

    asyncio.run(main())


def test_scope_separates_parameter_names_from_explicit_fields():
    with mtel.scope(name="file", names="files", fields="all"):
        assert mtel.context() == {"name": "file", "names": "files", "fields": "all"}

    @mtel.scope("name", "channel", channel="api.v2")
    def upload(name, channel):
        return mtel.context()

    assert upload("file", "other") == {"name": "file", "channel": "api.v2"}


def test_static_scope_uses_literal_values_and_inherits_at_each_call():
    @mtel.scope(file_id="file.id", channel="api")
    def index(file):
        return mtel.context()

    for project_id in ("P7", "P8"):
        with mtel.scope(project_id=project_id, channel="outer"):
            assert index("F42") == {
                "project_id": project_id,
                "file_id": "file.id",
                "channel": "api",
            }
            assert mtel.context() == {"project_id": project_id, "channel": "outer"}


def test_scope_decorator_rejects_unknown_and_variadic_parameters_at_decoration():
    def upload(file_id, *parts, **options):
        pass

    for name in ("missing", "file_id.id", "parts", "options"):
        with pytest.raises(TypeError, match=name):
            mtel.scope(name)(upload)


def test_scope_decorator_rejects_non_string_fields_before_entering_the_function():
    @mtel.scope("file_id")
    def index(file_id):
        pytest.fail("unexpected call")

    with pytest.raises(TypeError, match="strings"):
        mtel.scope("file_id", channel=42)
    with mtel.scope(file_id="outer"):
        with pytest.raises(TypeError, match="strings"):
            index(42)
        assert mtel.context() == {"file_id": "outer"}


def test_scope_decorator_rejects_generators_before_iteration():
    def chunks(file_id):
        yield file_id

    async def stream(file_id):
        yield file_id

    for func in (chunks, stream):
        with pytest.raises(TypeError, match="generator"):
            mtel.scope("file_id")(func)
        with pytest.raises(TypeError, match="generator"):
            mtel.scope(channel="api")(func)
