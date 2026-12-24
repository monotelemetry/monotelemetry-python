import grpc

from ._core import _fields
from .propagation import Propagation


class _Server:
    def __init__(self, propagation: Propagation):
        self.propagation = propagation

    def _extract(self, details):
        metadata = details.invocation_metadata or ()
        headers = (v for k, v in metadata if k == "baggage" and isinstance(v, str))
        _fields.set(self.propagation.extract(*headers))


class ServerInterceptor(_Server, grpc.ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        self._extract(handler_call_details)
        return continuation(handler_call_details)


class AsyncServerInterceptor(_Server, grpc.aio.ServerInterceptor):
    async def intercept_service(self, continuation, handler_call_details):
        self._extract(handler_call_details)
        return await continuation(handler_call_details)


class _Details(grpc.ClientCallDetails):
    def __init__(self, details, metadata):
        self._details = details
        self.metadata = metadata

    def __getattr__(self, name):
        return getattr(self._details, name)


class _Client:
    def __init__(self, propagation: Propagation):
        self.propagation = propagation

    def _call(self, continuation, details, request):
        metadata = details.metadata or ()
        header = ",".join(v for k, v in metadata if k == "baggage" and isinstance(v, str))
        value = self.propagation.inject(header)
        if value != header:
            items = [(k, v) for k, v in metadata if k != "baggage"]
            items.append(("baggage", value))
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


def aio_client_interceptors(propagation: Propagation):
    return [cls(propagation) for cls in (_UnaryUnary, _UnaryStream, _StreamUnary, _StreamStream)]
