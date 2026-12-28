import pytest

import monotelemetry as mtel


@pytest.fixture
def init_emitter(request):
    def install(service, *, sink, **source):
        app = mtel.init(service, sink=sink, **source)
        request.addfinalizer(app.close)
        return app

    return install
