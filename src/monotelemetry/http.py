from urllib.parse import urlsplit

from ._core import _activate
from .propagation import Propagation


class ASGI:
    def __init__(self, app, *, propagation: Propagation):
        self.app = app
        self.propagation = propagation

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket"):
            return await self.app(scope, receive, send)
        headers = (
            value.decode("latin-1") for key, value in scope["headers"] if key.lower() == b"baggage"
        )
        with _activate(self.propagation.extract(*headers)):
            return await self.app(scope, receive, send)


class WSGI:
    def __init__(self, app, *, propagation: Propagation):
        self.app = app
        self.propagation = propagation

    def __call__(self, environ, start_response):
        with _activate(self.propagation.extract(environ.get("HTTP_BAGGAGE", ""))):
            response = self.app(environ, start_response)
            try:
                for chunk in response:
                    yield bytes(chunk)
            finally:
                if hasattr(response, "close"):
                    response.close()


def httpx_hooks(propagation: Propagation, *, asynchronous: bool = False, origin: str | None = None):
    from httpx import URL

    target = None
    if origin is not None:
        url = URL(origin)
        if url.scheme not in {"http", "https"} or not url.host or url.userinfo:
            raise ValueError("Expected an HTTP origin")
        target = url.scheme, url.host, url.port

    def inject(request):
        destination = request.url.scheme, request.url.host, request.url.port
        if request.extensions.setdefault("monotelemetry.origin", destination) != destination:
            request.headers.pop("baggage", None)
            return
        if target is not None and destination != target:
            return
        existing = request.headers.get("baggage", "")
        previous = request.extensions.get("monotelemetry.baggage")
        if previous and existing == previous[1]:
            existing = previous[0]
        baggage = propagation.inject(existing)
        request.extensions["monotelemetry.baggage"] = existing, baggage
        if baggage:
            request.headers["baggage"] = baggage
        else:
            request.headers.pop("baggage", None)

    async def async_inject(request):
        inject(request)

    return {"request": [async_inject if asynchronous else inject]}


def mount_requests(session, origin: str, propagation: Propagation) -> None:
    target = urlsplit(origin)
    if target.scheme not in {"http", "https"} or not target.hostname or target.username:
        raise ValueError("Expected an HTTP origin")
    prefix = f"{target.scheme}://{target.netloc}/"
    adapter = session.get_adapter(prefix)

    class Adapter:
        def send(self, request, **options):
            baggage = propagation.inject(request.headers.get("baggage", ""))
            if baggage:
                request = request.copy()
                request.headers["baggage"] = baggage
            return adapter.send(request, **options)

        def close(self):
            adapter.close()

    session.mount(prefix, Adapter())
