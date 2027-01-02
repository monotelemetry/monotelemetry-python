"""Propagate context on trusted HTTP routes and clients."""

from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from . import _propagation

if TYPE_CHECKING:
    import httpx


class ASGI:
    """Wrap an ASGI application to bind incoming context on HTTP and WebSocket requests."""

    def __init__(self, app, *, baggage: bool = True, trace_context: bool = True):
        """Wrap an ASGI application before serving trusted requests.

        >>> from fastapi import FastAPI
        >>> from monotelemetry.http import ASGI
        >>> app = ASGI(FastAPI())
        """
        self.app = app
        self._protocols = {"baggage": baggage, "trace_context": trace_context}

    async def __call__(self, scope, receive, send):
        """Run the application with incoming headers bound until the call finishes.

        >>> import monotelemetry as mtel
        >>> import asyncio
        >>> from monotelemetry.http import ASGI
        >>> async def handle(scope, receive, send):
        ...     print(mtel.context()["file_id"])
        >>> request = {"type": "http", "headers": [(b"baggage", b"file_id=F42")]}
        >>> asyncio.run(ASGI(handle)(request, None, None))
        F42
        """
        if scope["type"] not in ("http", "websocket"):
            return await self.app(scope, receive, send)
        headers = (
            (key.decode("latin-1"), value.decode("latin-1")) for key, value in scope["headers"]
        )
        with _propagation.receive(headers, **self._protocols):
            return await self.app(scope, receive, send)


class WSGI:
    """Bind incoming context for a WSGI request, including response iteration."""

    def __init__(self, app, *, baggage: bool = True, trace_context: bool = True):
        """Wrap a WSGI application before serving trusted requests.

        >>> from flask import Flask
        >>> from monotelemetry.http import WSGI
        >>> app = Flask("uploads")
        >>> app.wsgi_app = WSGI(app.wsgi_app)
        """
        self.app = app
        self._protocols = {"baggage": baggage, "trace_context": trace_context}

    def __call__(self, environ, start_response):
        """Yield response chunks with the request context active.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.http import WSGI
        >>> def handle(environ, start_response):
        ...     yield mtel.context()["file_id"].encode()
        >>> list(WSGI(handle)({"HTTP_BAGGAGE": "file_id=F42"}, None))
        [b'F42']
        """
        headers = (
            (name, environ["HTTP_" + name])
            for name in ("BAGGAGE", "TRACEPARENT", "TRACESTATE")
            if "HTTP_" + name in environ
        )

        def stream():
            with _propagation.receive(headers, **self._protocols):
                response = self.app(environ, start_response)
                try:
                    for chunk in response:
                        yield bytes(chunk)
                finally:
                    if hasattr(response, "close"):
                        response.close()

        return _propagation._iterate(stream())


def mount_httpx(
    client: "httpx.Client | httpx.AsyncClient",
    origin: str | None = None,
    *,
    baggage: bool = True,
    trace_context: bool = True,
) -> None:
    """Add a propagation hook to an HTTPX Client or AsyncClient before its first request.

    Supply a trusted origin for a shared client. Without one, every initial destination
    receives the active context. A cross-origin redirect clears propagation headers
    for the rest of that redirect chain.

    >>> import httpx
    >>> from monotelemetry.http import mount_httpx
    >>> with httpx.Client() as client:
    ...     mount_httpx(client, "https://index.internal")
    ...     assert client.event_hooks["request"]
    """
    from httpx import URL, AsyncClient

    target = None
    if origin is not None:
        url = URL(origin)
        if url.scheme not in {"http", "https"} or not url.host or url.userinfo:
            raise ValueError("Expected an HTTP origin")
        target = url.scheme, url.host, url.port

    def inject(request):
        destination = request.url.scheme, request.url.host, request.url.port
        if request.extensions.setdefault("monotelemetry.origin", destination) != destination:
            request.extensions["monotelemetry.origin"] = None
            for key in ("baggage", "traceparent", "tracestate"):
                request.headers.pop(key, None)
            return
        if target is not None and destination != target:
            return
        for key, (before, after) in request.extensions.pop("monotelemetry.injected", {}).items():
            if request.headers.get(key) == after:
                if before is None:
                    request.headers.pop(key, None)
                else:
                    request.headers[key] = before
        added = _propagation._header_updates(
            request.headers.multi_items(), baggage=baggage, trace_context=trace_context
        )
        request.extensions["monotelemetry.injected"] = {
            key: (request.headers.get(key), value) for key, value in added.items()
        }
        request.headers.update(added)

    async def async_inject(request):
        inject(request)

    client.event_hooks["request"].append(
        async_inject if isinstance(client, AsyncClient) else inject
    )


def mount_requests(
    session, origin: str, *, baggage: bool = True, trace_context: bool = True
) -> None:
    """Enable context propagation on a requests session for one trusted origin.

    A cross-origin redirect removes baggage, traceparent and tracestate
    for the rest of the chain, even if it returns to the original origin.

    >>> import requests
    >>> from monotelemetry.http import mount_requests
    >>> with requests.Session() as session:
    ...     mount_requests(session, "https://index.internal")
    """
    target = urlsplit(origin)
    if target.scheme not in {"http", "https"} or not target.hostname or target.username is not None:
        raise ValueError("Expected an HTTP origin")
    default = 443 if target.scheme == "https" else 80
    host = f"[{target.hostname}]" if ":" in target.hostname else target.hostname
    base = f"{target.scheme}://{host}"
    ports = (None, default) if target.port in (None, default) else (target.port,)

    rebuild = session.rebuild_auth

    def origin_of(url):
        parts = urlsplit(url)
        port = parts.port
        return (
            parts.scheme,
            parts.hostname,
            port if port is not None else (443 if parts.scheme == "https" else 80),
        )

    def redirect(request, response):
        rebuild(request, response)
        if getattr(response.request, "_mtel_cross_origin", False) or origin_of(
            response.url
        ) != origin_of(request.url):
            request._mtel_cross_origin = True
            for key in ("baggage", "traceparent", "tracestate"):
                request.headers.pop(key, None)

    session.rebuild_auth = redirect

    class Adapter:
        def __init__(self, adapter):
            self.adapter = adapter

        def send(self, request, **options):
            if getattr(request, "_mtel_cross_origin", False):
                return self.adapter.send(request, **options)
            added = _propagation._header_updates(
                request.headers.items(), baggage=baggage, trace_context=trace_context
            )
            if added:
                request = request.copy()
                request.headers.update(added)
            return self.adapter.send(request, **options)

        def close(self):
            self.adapter.close()

    for port in ports:
        prefix = f"{base}/" if port is None else f"{base}:{port}/"
        session.mount(prefix, Adapter(session.get_adapter(prefix)))
