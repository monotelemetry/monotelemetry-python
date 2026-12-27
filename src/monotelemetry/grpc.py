import inspect
from contextvars import copy_context
from functools import partial, wraps

import grpc

from .propagation import Propagation, _bind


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


class _Server:
    def __init__(self, propagation: Propagation | None = None):
        self.propagation = propagation or Propagation()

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
                with _bind(*scope):
                    async for item in call(request, _AsyncContext(context), *args, **kwargs):
                        yield item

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
                with _bind(*scope):
                    yield from call(request, _SyncContext(context), *args, **kwargs)

            return factory(stream, *codecs)

        @wraps(call)
        def unary(request, context, *args, **kwargs):
            with _bind(*scope):
                return call(request, _SyncContext(context), *args, **kwargs)

        return factory(unary, *codecs)


class ServerInterceptor(_Server, grpc.ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        scope = self.propagation._incoming(handler_call_details.invocation_metadata or ())
        with _bind(*scope):
            return self._wrap(continuation(handler_call_details), scope)


class AsyncServerInterceptor(_Server, grpc.aio.ServerInterceptor):
    async def intercept_service(self, continuation, handler_call_details):
        scope = self.propagation._incoming(handler_call_details.invocation_metadata or ())
        with _bind(*scope):
            return self._wrap(await continuation(handler_call_details), scope)


class _Details(grpc.ClientCallDetails):
    def __init__(self, details, metadata):
        self._details = details
        self.metadata = metadata

    def __getattr__(self, name):
        return getattr(self._details, name)


class _Client:
    def __init__(self, propagation: Propagation | None = None):
        self.propagation = propagation or Propagation()

    def _call(self, continuation, details, request):
        metadata = details.metadata or ()
        added = self.propagation.inject_headers(metadata)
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
    def intercept_unary_unary(self, continuation, client_call_details, request):
        return self._call(continuation, client_call_details, request)

    def intercept_unary_stream(self, continuation, client_call_details, request):
        return self._call(continuation, client_call_details, request)

    def intercept_stream_unary(self, continuation, client_call_details, request_iterator):
        return self._call(continuation, client_call_details, request_iterator)

    def intercept_stream_stream(self, continuation, client_call_details, request_iterator):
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
    propagation: Propagation | None = None,
) -> list[grpc.aio.ClientInterceptor]:
    return [cls(propagation) for cls in (_UnaryUnary, _UnaryStream, _StreamUnary, _StreamStream)]
