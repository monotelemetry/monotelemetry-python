"""Install interceptors on trusted gRPC servers and channels."""

import asyncio
import inspect
from contextlib import aclosing
from contextvars import copy_context
from functools import partial, wraps

import grpc

from ._propagation import _bind, _header_updates, _incoming, _iterate


class _CallContext:
    def __init__(self, context):
        self._context = context

    def __getattr__(self, name):
        return getattr(self._context, name)


@grpc.ServicerContext.register
class _SyncContext(_CallContext):
    def add_callback(self, callback):
        return self._context.add_callback(partial(copy_context().run, callback))


@grpc.aio.ServicerContext.register
class _AsyncContext(_CallContext):
    def add_done_callback(self, callback):
        saved = copy_context()
        return self._context.add_done_callback(lambda _: saved.run(callback, self))


class _Protocols:
    def __init__(self, *, baggage: bool = True, trace_context: bool = True):
        """Choose which headers to handle. Both protocols default to enabled.

        >>> from monotelemetry.grpc import AsyncServerInterceptor, ClientInterceptor, ServerInterceptor
        >>> server = ServerInterceptor(trace_context=False)
        >>> async_server = AsyncServerInterceptor(trace_context=False)
        >>> client = ClientInterceptor(trace_context=False)
        """
        self._options = {"baggage": baggage, "trace_context": trace_context}


class _Server(_Protocols):
    def _wrap(self, handler, scope):
        if not isinstance(handler, grpc.RpcMethodHandler):
            return handler
        request = "stream" if handler.request_streaming else "unary"
        response = "stream" if handler.response_streaming else "unary"
        kind = f"{request}_{response}"
        call = getattr(handler, kind)
        factory = getattr(grpc, f"{kind}_rpc_method_handler")
        codecs = handler.request_deserializer, handler.response_serializer

        if inspect.isasyncgenfunction(call):

            @wraps(call)
            async def async_stream(request, context, *args, **kwargs):
                async def response():
                    with _bind(*scope):
                        stream = call(request, _AsyncContext(context), *args, **kwargs)
                        async with aclosing(stream):
                            async for item in stream:
                                yield item

                ctx = copy_context()
                stream = response()
                try:
                    while True:
                        try:
                            item = await asyncio.create_task(anext(stream), context=ctx)
                        except StopAsyncIteration:
                            return
                        yield item
                finally:
                    await asyncio.create_task(stream.aclose(), context=ctx)

            return factory(async_stream, *codecs)

        if inspect.iscoroutinefunction(call):

            @wraps(call)
            async def async_unary(request, context, *args, **kwargs):
                with _bind(*scope):
                    return await call(request, _AsyncContext(context), *args, **kwargs)

            return factory(async_unary, *codecs)

        if handler.response_streaming:

            @wraps(call)
            def stream(request, context, *args, **kwargs):
                def response():
                    with _bind(*scope):
                        yield from call(request, _SyncContext(context), *args, **kwargs)

                yield from _iterate(response())

            return factory(stream, *codecs)

        @wraps(call)
        def unary(request, context, *args, **kwargs):
            with _bind(*scope):
                return call(request, _SyncContext(context), *args, **kwargs)

        return factory(unary, *codecs)


class ServerInterceptor(_Server, grpc.ServerInterceptor):
    """Restore context for synchronous gRPC handlers and response iterators."""

    def intercept_service(self, continuation, handler_call_details):
        """Let gRPC wrap the selected handler with the incoming bindings.

        >>> import grpc
        >>> from concurrent.futures import ThreadPoolExecutor
        >>> from monotelemetry.grpc import ServerInterceptor
        >>> with ThreadPoolExecutor() as pool:
        ...     server = grpc.server(pool, interceptors=[ServerInterceptor()])
        ...     _ = server.stop(None)
        """
        scope = _incoming(handler_call_details.invocation_metadata or (), **self._options)
        with _bind(*scope):
            return self._wrap(continuation(handler_call_details), scope)


class AsyncServerInterceptor(_Server, grpc.aio.ServerInterceptor):
    """Restore context for asynchronous gRPC handlers and response iterators."""

    async def intercept_service(self, continuation, handler_call_details):
        """Let grpc.aio wrap the selected handler with the incoming bindings.

        >>> import asyncio, grpc
        >>> from monotelemetry.grpc import AsyncServerInterceptor
        >>> async def configure():
        ...     server = grpc.aio.server(interceptors=[AsyncServerInterceptor()])
        ...     await server.stop(None)
        >>> asyncio.run(configure())
        """
        scope = _incoming(handler_call_details.invocation_metadata or (), **self._options)
        with _bind(*scope):
            return self._wrap(await continuation(handler_call_details), scope)


class _Details(grpc.ClientCallDetails):
    def __init__(self, details, metadata):
        self._details = details
        self.metadata = metadata

    def __getattr__(self, name):
        return getattr(self._details, name)


class _Client(_Protocols):
    def _call(self, continuation, details, request):
        metadata = details.metadata or ()
        added = _header_updates(metadata, **self._options)
        if added:
            items = [(k, v) for k, v in metadata if k.lower() not in added]
            items.extend(added.items())
            if isinstance(details, grpc.aio.ClientCallDetails):
                details = grpc.aio.ClientCallDetails(
                    details.method,
                    details.timeout,
                    grpc.aio.Metadata(*items),
                    details.credentials,
                    details.wait_for_ready,
                )
            else:
                details = _Details(details, items)
        return continuation(details, request)


class ClientInterceptor(
    _Client,
    grpc.UnaryUnaryClientInterceptor,
    grpc.UnaryStreamClientInterceptor,
    grpc.StreamUnaryClientInterceptor,
    grpc.StreamStreamClientInterceptor,
):
    """Inject outgoing metadata for all synchronous RPC shapes."""

    def intercept_unary_unary(self, continuation, client_call_details, request):
        """Forward shared fields on an RPC with one request and one response.

        >>> import grpc
        >>> from monotelemetry.grpc import ClientInterceptor
        >>> creds = grpc.ssl_channel_credentials()
        >>> with grpc.secure_channel("index.internal:443", creds) as channel:
        ...     client = grpc.intercept_channel(channel, ClientInterceptor())
        ...     rpc = client.unary_unary("/files.Index/Run")
        """
        return self._call(continuation, client_call_details, request)

    def intercept_unary_stream(self, continuation, client_call_details, request):
        """Forward shared fields on an RPC with one request and a response stream.

        >>> import grpc
        >>> from monotelemetry.grpc import ClientInterceptor
        >>> creds = grpc.ssl_channel_credentials()
        >>> with grpc.secure_channel("index.internal:443", creds) as channel:
        ...     client = grpc.intercept_channel(channel, ClientInterceptor())
        ...     rpc = client.unary_stream("/files.Index/Run")
        """
        return self._call(continuation, client_call_details, request)

    def intercept_stream_unary(self, continuation, client_call_details, request_iterator):
        """Forward shared fields on an RPC with a request stream and one response.

        >>> import grpc
        >>> from monotelemetry.grpc import ClientInterceptor
        >>> creds = grpc.ssl_channel_credentials()
        >>> with grpc.secure_channel("index.internal:443", creds) as channel:
        ...     client = grpc.intercept_channel(channel, ClientInterceptor())
        ...     rpc = client.stream_unary("/files.Index/Run")
        """
        return self._call(continuation, client_call_details, request_iterator)

    def intercept_stream_stream(self, continuation, client_call_details, request_iterator):
        """Forward shared fields on an RPC with a request stream and a response stream.

        >>> import grpc
        >>> from monotelemetry.grpc import ClientInterceptor
        >>> creds = grpc.ssl_channel_credentials()
        >>> with grpc.secure_channel("index.internal:443", creds) as channel:
        ...     client = grpc.intercept_channel(channel, ClientInterceptor())
        ...     rpc = client.stream_stream("/files.Index/Run")
        """
        return self._call(continuation, client_call_details, request_iterator)


class _UnaryUnary(_Client, grpc.aio.UnaryUnaryClientInterceptor):
    async def intercept_unary_unary(self, continuation, client_call_details, request):
        return await self._call(continuation, client_call_details, request)


class _UnaryStream(_Client, grpc.aio.UnaryStreamClientInterceptor):
    async def intercept_unary_stream(self, continuation, client_call_details, request):
        return await self._call(continuation, client_call_details, request)


class _StreamUnary(_Client, grpc.aio.StreamUnaryClientInterceptor):
    async def intercept_stream_unary(self, continuation, client_call_details, request_iterator):
        return await self._call(continuation, client_call_details, request_iterator)


class _StreamStream(_Client, grpc.aio.StreamStreamClientInterceptor):
    async def intercept_stream_stream(self, continuation, client_call_details, request_iterator):
        return await self._call(continuation, client_call_details, request_iterator)


def aio_client_interceptors(
    *, baggage: bool = True, trace_context: bool = True
) -> list[grpc.aio.ClientInterceptor]:
    """Return the four client interceptors required to cover all grpc.aio RPC shapes.

    >>> import grpc
    >>> from monotelemetry.grpc import aio_client_interceptors
    >>> async def connect():
    ...     return grpc.aio.secure_channel(
    ...         "index.internal:443", grpc.ssl_channel_credentials(),
    ...         interceptors=aio_client_interceptors(),
    ...     )
    """
    return [
        cls(baggage=baggage, trace_context=trace_context)
        for cls in (_UnaryUnary, _UnaryStream, _StreamUnary, _StreamStream)
    ]
