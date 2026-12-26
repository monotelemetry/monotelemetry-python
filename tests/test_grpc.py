import asyncio
from concurrent.futures import ThreadPoolExecutor

import grpc

import monotelemetry as mtel
from monotelemetry.grpc import (
    AsyncServerInterceptor,
    ClientInterceptor,
    ServerInterceptor,
    aio_client_interceptors,
)


def test_sync_grpc_scope():
    records = []
    mtel.init("notifications", sink=records.append)
    policy = mtel.Propagation()
    server = grpc.server(ThreadPoolExecutor(2), interceptors=[ServerInterceptor(policy)])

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
            client = grpc.intercept_channel(channel, ClientInterceptor(policy))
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


def test_async_grpc_stream():
    records = []
    mtel.init("notifications", sink=records.append)

    async def run():
        policy = mtel.Propagation()
        server = grpc.aio.server(interceptors=[AsyncServerInterceptor(policy)])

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
                f"127.0.0.1:{port}", interceptors=aio_client_interceptors(policy)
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
