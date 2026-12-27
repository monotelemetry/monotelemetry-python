from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit

from .propagation import Propagation


class ASGI:
    def __init__(self, app, *, propagation: Propagation | None = None):
        self.app = app
        self.propagation = propagation or Propagation()

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket"):
            return await self.app(scope, receive, send)
        headers = (
            (key.decode("latin-1"), value.decode("latin-1")) for key, value in scope["headers"]
        )
        with self.propagation.receive(headers):
            return await self.app(scope, receive, send)


class WSGI:
    def __init__(self, app, *, propagation: Propagation | None = None):
        self.app = app
        self.propagation = propagation or Propagation()

    def __call__(self, environ, start_response):
        headers = (
            (name, environ["HTTP_" + name])
            for name in ("BAGGAGE", "TRACEPARENT", "TRACESTATE")
            if "HTTP_" + name in environ
        )
        with self.propagation.receive(headers):
            response = self.app(environ, start_response)
            try:
                for chunk in response:
                    yield bytes(chunk)
            finally:
                if hasattr(response, "close"):
                    response.close()


def httpx_hooks(
    propagation: Propagation | None = None, *, asynchronous: bool = False, origin: str | None = None
) -> dict[str, list[Callable[..., Awaitable[None] | None]]]:
    from httpx import URL

    propagation = propagation or Propagation()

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
        added = propagation.inject_headers(request.headers.multi_items())
        request.extensions["monotelemetry.injected"] = {
            key: (request.headers.get(key), value) for key, value in added.items()
        }
        request.headers.update(added)

    async def async_inject(request):
        inject(request)

    return {"request": [async_inject if asynchronous else inject]}


def mount_requests(session, origin: str, propagation: Propagation | None = None) -> None:
    propagation = propagation or Propagation()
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
            added = propagation.inject_headers(request.headers.items())
            if added:
                request = request.copy()
                request.headers.update(added)
            return self.adapter.send(request, **options)

        def close(self):
            self.adapter.close()

    for port in ports:
        prefix = f"{base}/" if port is None else f"{base}:{port}/"
        session.mount(prefix, Adapter(session.get_adapter(prefix)))
