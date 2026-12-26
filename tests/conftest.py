import pytest

import monotelemetry as mtel


@pytest.fixture(autouse=True)
def isolate_default_emitter(monkeypatch):
    monkeypatch.setattr(mtel._core, "_default", None)
    monkeypatch.setattr(mtel._core, "_recent", {})
