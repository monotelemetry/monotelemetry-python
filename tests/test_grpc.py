import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import grpc
import pytest

import monotelemetry as mtel
from monotelemetry.grpc import (
    AsyncServerInterceptor,
    ClientInterceptor,
    ServerInterceptor,
    aio_client_interceptors,
)


def test_sync_grpc_scope(init_emitter):
    records = []
    init_emitter("notifications", sink=records.append)
    server = grpc.server(ThreadPoolExecutor(2), interceptors=[ServerInterceptor()])

    def notify(request, context):
        mtel.event("notification.sent", recipient_id=request.decode())
        return request

    def batch(requests, context):
        return b"".join(notify(req, context) for req in requests)

    def watch(request, context):
        yield notify(request, context)

    def chat(requests, context):
        for req in requests:
            yield notify(req, context)

    handlers = {
        "Notify": grpc.unary_unary_rpc_method_handler(notify),
        "Batch": grpc.stream_unary_rpc_method_handler(batch),
        "Watch": grpc.unary_stream_rpc_method_handler(watch),
        "Chat": grpc.stream_stream_rpc_method_handler(chat),
    }
    server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("Comments", handlers),))
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    try:
        with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
            client = grpc.intercept_channel(channel, ClientInterceptor())
            send = client.unary_unary("/Comments/Notify")
            with mtel.scope(user_id="U7", post_id="P42", project_id="C9"):
                metadata = (("opaque-bin", b"\xff"), ("baggage", "user_id=U9"))
                assert send(b"U2", metadata=metadata, timeout=5) == b"U2"
            with mtel.scope(user_id="U1"):
                assert client.stream_unary("/Comments/Batch")(iter([b"U2"]), timeout=5) == b"U2"
                assert list(client.unary_stream("/Comments/Watch")(b"U2", timeout=5)) == [b"U2"]
                assert list(client.stream_stream("/Comments/Chat")(iter([b"U2"]), timeout=5)) == [
                    b"U2"
                ]
            assert send(b"U5", timeout=5) == b"U5"
    finally:
        server.stop(0).wait()
    assert records[0]["context"] == {"user_id": "U9", "post_id": "P42", "project_id": "C9"}
    assert [r["context"] for r in records[1:4]] == [{"user_id": "U1"}] * 3
    assert records[4]["context"] == {}


def test_async_grpc_stream(init_emitter):
    records = []
    init_emitter("notifications", sink=records.append)

    async def run():
        server = grpc.aio.server(interceptors=[AsyncServerInterceptor()])

        async def notify(requests, context):
            async for request in requests:
                mtel.event("notification.sent", recipient_id=request.decode())
                yield request

        async def single(request, context):
            await asyncio.sleep(0)
            mtel.event("notification.sent", recipient_id=request.decode())
            return request

        async def watch(request, context):
            yield await single(request, context)

        async def batch(requests, context):
            return b"".join([await single(req, context) async for req in requests])

        handlers = {
            "Notify": grpc.stream_stream_rpc_method_handler(notify),
            "Single": grpc.unary_unary_rpc_method_handler(single),
            "Watch": grpc.unary_stream_rpc_method_handler(watch),
            "Batch": grpc.stream_unary_rpc_method_handler(batch),
        }
        server.add_generic_rpc_handlers(
            (grpc.method_handlers_generic_handler("Comments", handlers),)
        )
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            async with grpc.aio.insecure_channel(
                f"127.0.0.1:{port}", interceptors=aio_client_interceptors()
            ) as channel:
                send = channel.stream_stream("/Comments/Notify")
                with mtel.scope(comment_id="C9"):
                    responses = send(iter([b"U2", b"U5"]), timeout=5)
                    assert [value async for value in responses] == [b"U2", b"U5"]
                    assert (
                        await channel.stream_unary("/Comments/Batch")(iter([b"U5"]), timeout=5)
                        == b"U5"
                    )
                    stream = channel.unary_stream("/Comments/Watch")(b"U5", timeout=5)
                    assert [value async for value in stream] == [b"U5"]

                async def submit(comment):
                    with mtel.scope(comment_id=comment):
                        call = channel.unary_unary("/Comments/Single")
                        assert await call(comment.encode(), timeout=5) == comment.encode()

                await asyncio.gather(submit("C1"), submit("C2"))
        finally:
            await server.stop(0)

    asyncio.run(run())
    assert [r["context"] for r in records[:4]] == [{"comment_id": "C9"}] * 4
    assert sorted(r["context"]["comment_id"] for r in records[4:]) == ["C1", "C2"]
    for row in records[4:]:
        assert row["body"]["recipient_id"] == row["context"]["comment_id"]


def test_interceptor_scopes_dispatch_and_delayed_handlers_separately():
    server = ServerInterceptor()

    class Details(grpc.HandlerCallDetails):
        invocation_metadata = (("baggage", "user_id=U7"),)

    def dispatch(_):
        assert mtel.context() == {"user_id": "U7"}
        return grpc.unary_unary_rpc_method_handler(lambda *_: mtel.context())

    handler = server.intercept_service(dispatch, Details())
    assert mtel.context() == {}
    assert handler is not None
    assert handler.unary_unary(None, None) == {"user_id": "U7"}
    assert mtel.context() == {}


def test_sync_grpc_callbacks_keep_their_registration_scope():
    records = []
    started = Event()
    finished = {key: Event() for key in ("cancel", "ok")}

    def notify(request, context):
        key = request.decode()

        def done():
            mtel.event("delivery.ended", key=key)
            finished[key].set()

        with emitter.scope(job_id=key):
            assert context.add_callback(done)
        if key == "cancel":
            started.set()
            assert finished[key].wait(5)
        return request

    with mtel.Emitter("server", sink=records.append) as emitter, ThreadPoolExecutor(2) as pool:
        server = grpc.server(pool, interceptors=[ServerInterceptor()])
        handlers = {"Notify": grpc.unary_unary_rpc_method_handler(notify)}
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("Jobs", handlers),))
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
                client = grpc.intercept_channel(channel, ClientInterceptor())
                send = client.unary_unary("/Jobs/Notify")
                with mtel.scope(request_id="A"):
                    call = send.future(b"cancel", timeout=10)
                assert started.wait(5)
                with mtel.scope(request_id="B"):
                    assert send(b"ok", timeout=5) == b"ok"
                assert finished["ok"].wait(5)
                assert call.cancel()
                assert finished["cancel"].wait(5)
        finally:
            server.stop(0).wait()

    assert [row["context"] for row in records] == [
        {"request_id": "B", "job_id": "ok"},
        {"request_id": "A", "job_id": "cancel"},
    ]
    assert mtel.context() == {}


def test_async_grpc_done_callbacks_keep_their_registration_scope():
    records = []

    async def run():
        started = asyncio.Event()
        finished = {key: asyncio.Event() for key in ("cancel", "ok")}

        async def notify(request, context):
            key = request.decode()

            def done(call):
                mtel.event("delivery.ended", same_call=call is context)
                finished[key].set()

            with emitter.scope(job_id=key):
                context.add_done_callback(done)
            if key == "cancel":
                started.set()
                await finished[key].wait()
            return request

        server = grpc.aio.server(interceptors=[AsyncServerInterceptor()])
        handlers = {"Notify": grpc.unary_unary_rpc_method_handler(notify)}
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("Jobs", handlers),))
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            async with grpc.aio.insecure_channel(
                f"127.0.0.1:{port}", interceptors=aio_client_interceptors()
            ) as channel:
                send = channel.unary_unary("/Jobs/Notify")
                with mtel.scope(request_id="A"):
                    call = send(b"cancel", timeout=10)
                await asyncio.wait_for(started.wait(), 5)
                with mtel.scope(request_id="B"):
                    assert await send(b"ok", timeout=5) == b"ok"
                await asyncio.wait_for(finished["ok"].wait(), 5)
                assert call.cancel()
                await asyncio.wait_for(finished["cancel"].wait(), 5)
        finally:
            await server.stop(0)

    with mtel.Emitter("server", sink=records.append) as emitter:
        asyncio.run(run())

    assert [row["context"] for row in records] == [
        {"request_id": "B", "job_id": "ok"},
        {"request_id": "A", "job_id": "cancel"},
    ]
    assert all(row["body"]["same_call"] for row in records)
    assert mtel.context() == {}


@pytest.mark.parametrize("local_first", [True, False])
def test_local_interceptor_wins_for_overlapping_calls_in_either_order(local_first, init_emitter):
    class Local(grpc.ServerInterceptor):
        def intercept_service(self, continuation, details):
            handler = continuation(details)

            def run(request, context):
                with mtel.scope(project_id="local", worker_id=request.decode()):
                    return handler.unary_unary(request, context)

            return grpc.unary_unary_rpc_method_handler(run)

    records = []
    init_emitter("files", sink=records.append)
    chain = [Local(), ServerInterceptor()] if local_first else [ServerInterceptor(), Local()]
    started = Event()
    resume = Event()

    def upload(request, context):
        if request == b"A":
            started.set()
            assert resume.wait(5)
            mtel.event("file.rejected")
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "rejected")
        mtel.event("file.uploaded")
        return request

    with ThreadPoolExecutor(2) as pool:
        server = grpc.server(pool, interceptors=chain)
        handlers = {"Upload": grpc.unary_unary_rpc_method_handler(upload)}
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("Files", handlers),))
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
                send = channel.unary_unary("/Files/Upload")
                call = send.future(
                    b"A", metadata=(("baggage", "project_id=remote,file_id=F1"),), timeout=10
                )
                assert started.wait(5)
                assert (
                    send(b"B", metadata=(("baggage", "project_id=remote,file_id=F2"),), timeout=5)
                    == b"B"
                )
                resume.set()
                assert call.code() == grpc.StatusCode.INVALID_ARGUMENT
                assert send(b"C", timeout=5) == b"C"
        finally:
            resume.set()
            server.stop(0).wait()
    assert [(e["name"], e["context"]) for e in records] == [
        ("file.uploaded", {"project_id": "local", "worker_id": "B", "file_id": "F2"}),
        ("file.rejected", {"project_id": "local", "worker_id": "A", "file_id": "F1"}),
        ("file.uploaded", {"project_id": "local", "worker_id": "C"}),
    ]


def test_streams_restore_the_caller_between_messages_and_on_close():
    class Details(grpc.HandlerCallDetails):
        invocation_metadata = (("baggage", "id=stream"),)

    closed = []

    def stream(request, context):
        with mtel.scope(chunk="1"):
            try:
                yield mtel.context()
            finally:
                closed.append(mtel.context())

    handler = ServerInterceptor().intercept_service(
        lambda _: grpc.unary_stream_rpc_method_handler(stream), Details()
    )
    expected = {"id": "stream", "chunk": "1"}
    response = handler.unary_stream(None, None)
    assert next(response) == expected
    assert mtel.context() == {}
    response.close()

    async def run():
        async def messages(request, context):
            with mtel.scope(chunk="1"):
                try:
                    yield mtel.context()
                finally:
                    closed.append(mtel.context())

        async def select(_):
            return grpc.unary_stream_rpc_method_handler(messages)

        handler = await AsyncServerInterceptor().intercept_service(select, Details())
        response = handler.unary_stream(None, None)
        assert await anext(response) == expected
        assert mtel.context() == {}
        await asyncio.create_task(response.aclose())
        assert mtel.context() == {}

    asyncio.run(run())
    assert closed == [expected, expected]
    assert mtel.context() == {}


def test_disabled_trace_context_keeps_the_parent_bound_at_handler_entry():
    class Details(grpc.HandlerCallDetails):
        invocation_metadata = (("baggage", "id=stream"),)

    handler = ServerInterceptor(trace_context=False).intercept_service(
        lambda _: grpc.unary_unary_rpc_method_handler(lambda *_: mtel.inject_headers()), Details()
    )
    parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    with mtel.receive({"traceparent": parent}):
        assert handler.unary_unary(None, None) == {"baggage": "id=stream", "traceparent": parent}
