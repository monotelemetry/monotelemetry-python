"""Track consecutive snapshots before filtering and emitting events."""

from collections.abc import Callable
from inspect import isawaitable, iscoroutine
from threading import Lock
from time import monotonic_ns
from typing import Generic, NamedTuple, TypeVar

__all__ = ["Interval", "Reading", "Tracker"]

T = TypeVar("T")


class Interval(NamedTuple, Generic[T]):
    """Two successive snapshots and the monotonic time between them in seconds."""

    previous: T
    current: T
    elapsed: float

    def delta(self, field: Callable[[T], int]) -> int:
        """Return the increase in a cumulative counter, using its current value after a decrease.

        >>> from monotelemetry.aggregate import Tracker
        >>> tracker = Tracker()
        >>> first = tracker.sample(lambda: {"hits": 10, "misses": 4})
        >>> interval = tracker.sample(lambda: {"hits": 13, "misses": 1}).interval
        >>> interval.delta(lambda stats: stats["hits"])
        3
        >>> interval.delta(lambda stats: stats["misses"])
        1
        """
        current = field(self.current)
        previous = field(self.previous)
        return current - previous if current >= previous else current


class Reading(NamedTuple, Generic[T]):
    """The current snapshot and its interval, which is None on the first successful sample."""

    current: T
    interval: Interval[T] | None


class Tracker(Generic[T]):
    """Track successful snapshots of a single source."""

    def __init__(self) -> None:
        """Start without a previous snapshot.

        >>> from monotelemetry.aggregate import Tracker
        >>> tracker = Tracker()
        >>> tracker.sample(lambda: 10).interval is None
        True
        """
        self._lock = Lock()
        self._last: tuple[int, T] | None = None

    def sample(self, read: Callable[[], T]) -> Reading[T]:
        """Run a synchronous callback and retain the result unless the callback raises.

        Calls on the same tracker are serialized. Do not reenter the tracker from the callback.
        Each snapshot must stay unchanged, including any nested mutable values.

        >>> from functools import lru_cache
        >>> from monotelemetry.aggregate import Tracker
        >>> cached = lru_cache()(str)
        >>> tracker = Tracker()
        >>> first = tracker.sample(cached.cache_info)
        >>> cached(42), cached(42)
        ('42', '42')
        >>> reading = tracker.sample(cached.cache_info)
        >>> reading.current.currsize, reading.interval.delta(lambda s: s.hits)
        (1, 1)
        """
        with self._lock:
            current = read()
            if isawaitable(current):
                if iscoroutine(current):
                    current.close()
                raise TypeError("sample requires a synchronous snapshot")
            now = monotonic_ns()
            last = self._last
            self._last = (now, current)
        if last is None:
            return Reading(current, None)
        at, previous = last
        return Reading(current, Interval(previous, current, (now - at) / 1_000_000_000))
