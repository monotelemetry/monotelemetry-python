from concurrent.futures import ThreadPoolExecutor
from itertools import count

import pytest

import monotelemetry as mtel
from monotelemetry.aggregate import Tracker


def test_filtered_and_failed_samples():
    events = []
    enabled = False
    tracker = Tracker[int]()
    sink = mtel.FilterSink.by_name(events.append, lambda _: enabled)

    def offline():
        raise OSError("offline")

    with mtel.Emitter(sink=sink) as app:
        first = tracker.sample(lambda: 100)
        assert first.current == 100 and first.interval is None

        def report(hits):
            interval = tracker.sample(lambda: hits).interval
            app.event("cache.activity", interval_s=interval.elapsed, hits=interval.delta(int))

        report(112)
        enabled = True
        with pytest.raises(OSError, match="offline"):
            tracker.sample(offline)
        report(115)
        report(2)

    assert [event["body"]["hits"] for event in events] == [3, 2]


def test_concurrent_samples():
    source = count()
    tracker = Tracker[int]()
    tracker.sample(source.__next__)
    with ThreadPoolExecutor(max_workers=4) as pool:
        readings = list(pool.map(lambda _: tracker.sample(source.__next__), range(100)))
    assert sorted(r.current for r in readings) == list(range(1, 101))
    assert all(r.interval.delta(int) == 1 for r in readings)


def test_async_snapshot_does_not_advance_the_tracker():
    async def read():
        return 112

    tracker = Tracker()
    tracker.sample(lambda: 100)
    with pytest.raises(TypeError, match="synchronous"):
        tracker.sample(read)
    assert tracker.sample(lambda: 115).interval.delta(int) == 15
