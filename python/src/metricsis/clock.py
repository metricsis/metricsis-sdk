"""Learning and applying the device clock's offset.

Two ways to learn the offset, both applied the same way (the SDK adds it to every
event time it sends, because a batch gets no correction from the server).

The clock check reads ``GET /v1/time`` (public, no key) when a flush first has
something to send and again every six hours. The skew is the server's
``unix_ms`` minus the midpoint of the device's own send and receive times, so it
works however far off the clock is. When it is more than five minutes the client
logs one warning per check.

The single-event probe is the fallback when the check gets no answer (an older
server, a rate limit, no network): the first event goes out alone with
``X-Client-Time`` and the answer carries the offset. No more than 24 hours is taken
from that answer, which is why the check comes first. Until a
measurement succeeds the device clock is the only reference and ``source`` says so.
"""

from __future__ import annotations

import threading
from typing import Optional

from . import contract

# The answer's unix_ms must fall between these (2020-01-01 and 2200-01-01 UTC),
# so a garbled number never becomes an offset.
_MIN_UNIX_MS = 1_577_836_800_000
_MAX_UNIX_MS = 7_258_118_400_000
_HOUR_MS = 3_600_000
_MAX_ZONE_HINT_HOURS = 26


def skew_from_time_answer(sent_ms: int, received_ms: int, body: object) -> Optional[int]:
    """The server's clock minus the device's, in ms, from a ``GET /v1/time`` answer.

    ``sent_ms`` and ``received_ms`` are the device's wall clock right before and
    after the request; the device's time is taken as their midpoint. Positive
    means the device is behind. None when the answer cannot be trusted: a round
    trip that is negative (the clock stepped back) or longer than the contract's
    limit, or a ``unix_ms`` that is not a whole number in a sane range.
    """
    if not _is_whole(sent_ms) or not _is_whole(received_ms):
        return None
    round_trip = int(received_ms) - int(sent_ms)
    if round_trip < 0 or round_trip > contract.CLOCK_MAX_ROUND_TRIP_SECONDS * 1000:
        return None
    if not isinstance(body, dict):
        return None
    data = body.get("data")
    if not isinstance(data, dict):
        return None
    server_ms = data.get("unix_ms")
    # bool is an int in Python: JSON true must not pass for a number.
    if isinstance(server_ms, bool) or not isinstance(server_ms, (int, float)) or not _is_whole(server_ms):
        return None
    server_ms = int(server_ms)
    if not _MIN_UNIX_MS <= server_ms < _MAX_UNIX_MS:
        return None
    return server_ms - (int(sent_ms) + int(received_ms)) // 2


def _is_whole(value: object) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    return isinstance(value, float) and value.is_integer()


def is_too_far(skew_ms: int) -> bool:
    return abs(skew_ms) > contract.CLOCK_TOO_FAR_SECONDS * 1000


def zone_hint(skew_ms: int) -> bool:
    """Whether the skew is close to a whole number of hours (1 to 26), which is
    what a wrong time zone looks like rather than a drifting clock."""
    tolerance = contract.CLOCK_TOO_FAR_SECONDS * 1000
    magnitude = abs(skew_ms)
    return any(abs(magnitude - hours * _HOUR_MS) <= tolerance
               for hours in range(1, _MAX_ZONE_HINT_HOURS + 1))


def describe_amount(skew_ms: int) -> str:
    """The skew in words: minutes below an hour, hours (and minutes) below two
    days, days (and hours) beyond."""
    minutes = max(1, round(abs(skew_ms) / 60_000))
    if minutes < 60:
        return _units(minutes, "minute")
    hours, rest = divmod(minutes, 60)
    if hours < 48:
        return _units(hours, "hour") + (" " + _units(rest, "minute") if rest else "")
    days, rest_hours = divmod(hours, 24)
    return _units(days, "day") + (" " + _units(rest_hours, "hour") if rest_hours else "")


def _units(count: int, unit: str) -> str:
    return "%d %s%s" % (count, unit, "" if count == 1 else "s")


class ClockSync:
    def __init__(self, warn_seconds: float = contract.CLOCK_WARN_SECONDS,
                 remeasure_seconds: float = contract.CLOCK_REMEASURE_SECONDS) -> None:
        self._warn_seconds = warn_seconds
        self._remeasure_seconds = remeasure_seconds
        self._lock = threading.Lock()
        self._offset_ms: Optional[int] = None
        self._measured_at: Optional[float] = None
        self._retry_at: float = 0.0
        self._by_check = False
        self._next_check_at: Optional[float] = None

    def reset_lock(self) -> None:
        """Replaces the lock in a forked child, where the parent's lock may have
        been held by a thread that does not exist there."""
        self._lock = threading.Lock()

    @property
    def offset_ms(self) -> Optional[int]:
        with self._lock:
            return self._offset_ms

    @property
    def source(self) -> str:
        """``server`` once an offset was measured, else ``device``."""
        with self._lock:
            return "device" if self._offset_ms is None else "server"

    def applied_seconds(self) -> float:
        """The correction added to event times: zero until measured, and zero
        while the device clock is within the warning threshold of the server's."""
        with self._lock:
            if self._offset_ms is None:
                return 0.0
            seconds = self._offset_ms / 1000.0
            return seconds if abs(seconds) > self._warn_seconds else 0.0

    def needs_probe(self, monotonic_now: float) -> bool:
        with self._lock:
            if self._measured_at is None:
                return True
            if self._by_check and monotonic_now - self._measured_at < contract.CLOCK_CHECK_SECONDS:
                # The check already answered; a single-event probe would only repeat it.
                return False
            return monotonic_now - self._measured_at >= self._remeasure_seconds

    def record(self, offset_ms: Optional[int], monotonic_now: float) -> bool:
        """Stores a measurement; returns True when it newly turns the correction
        on or changes it, so the caller can log once."""
        with self._lock:
            before = self._applied_locked()
            self._offset_ms = 0 if offset_ms is None else offset_ms
            self._measured_at = monotonic_now
            self._retry_at = 0.0
            self._by_check = False
            return self._applied_locked() != before and self._applied_locked() != 0.0

    def check_due(self, monotonic_now: float) -> bool:
        """Whether the ``GET /v1/time`` check should run now."""
        with self._lock:
            return self._next_check_at is None or self._next_check_at <= monotonic_now

    def record_check(self, skew_ms: int, monotonic_now: float) -> None:
        """Stores an offset the clock check measured. Unlike the probe's answer
        it may be beyond 24 hours: that is the case the check exists for."""
        with self._lock:
            self._offset_ms = skew_ms
            self._measured_at = monotonic_now
            self._retry_at = 0.0
            self._by_check = True
            self._next_check_at = monotonic_now + contract.CLOCK_CHECK_SECONDS

    def check_failed(self, monotonic_now: float) -> None:
        """The check got no usable answer: ask again after a few minutes, and
        meanwhile the single-event probe is the fallback."""
        with self._lock:
            self._next_check_at = monotonic_now + contract.CLOCK_CHECK_RETRY_SECONDS

    def refused(self, monotonic_now: float, retry_seconds: float) -> None:
        """The server refused the client time (offset beyond 24 hours): probe
        again after ``retry_seconds`` rather than on every event."""
        with self._lock:
            self._retry_at = monotonic_now + retry_seconds

    def retry_remaining(self, monotonic_now: float) -> float:
        with self._lock:
            return max(0.0, self._retry_at - monotonic_now)

    def _applied_locked(self) -> float:
        if self._offset_ms is None:
            return 0.0
        seconds = self._offset_ms / 1000.0
        return seconds if abs(seconds) > self._warn_seconds else 0.0
