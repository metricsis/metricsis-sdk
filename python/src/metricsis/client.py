"""The client: buffer, background flush, state machine.

The flow is the shared SDK contract (``contract/``): ``track()`` validates and
buffers, a daemon thread flushes in batches (20 events or 10 seconds), failures
are retried with exponential backoff and full jitter, and what the platform
answers decides the state: ``running``, ``paused_rate`` (429), ``paused_plan``
(402, or a suspended account), ``halted`` (the key is refused) or ``closed``.
"""

from __future__ import annotations

import atexit
import json
import logging
import os
import platform
import random
import re
import secrets
import threading
import time
import weakref
from collections import deque
from dataclasses import dataclass
from typing import Callable, Deque, Dict, List, Mapping, Optional, Tuple, Union
from urllib.parse import urlsplit

from . import contract
from ._version import __version__
from .buffer import Buffer
from .clock import ClockSync, describe_amount, is_too_far, skew_from_time_answer, zone_hint
from .errors import (
    ErrorInfo,
    MetricsisAuthError,
    MetricsisConfigError,
    MetricsisError,
    MetricsisPlanLimitError,
    MetricsisRetryableError,
    RejectedEvent,
)
from .event import (
    BufferedEvent,
    EventValidationError,
    check_event_time,
    check_identity,
    encode_payload,
    format_time,
    stamp_payload,
)
from .transport import (
    ACTION_DELIVER,
    ACTION_DROP,
    ACTION_HALT,
    ACTION_PAUSE_PLAN,
    ACTION_PAUSE_RATE,
    ACTION_RETRY,
    ACTION_SPLIT,
    Decision,
    TransportError,
    UrllibTransport,
    body_timeout,
    classify,
)
from .ulid import UlidFactory
from .unit_creations import UnitCreationWatcher

DEFAULT_ENDPOINT = "https://api.metricsis.com"
DEFAULT_MAX_BUFFER_EVENTS = 10000
DEFAULT_MAX_BUFFER_BYTES = 32 * 1024 * 1024
_THROTTLE_SECONDS = 60.0

_LOG = logging.getLogger("metricsis")
_LOG.addHandler(logging.NullHandler())

_LIVE: "weakref.WeakSet[MetricsisClient]" = weakref.WeakSet()


class _Secret:
    """Holds the API key so that a repr, a traceback with locals or an error
    tracker's variable dump shows ``***`` instead of the key."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return "***"

    __str__ = __repr__


@dataclass
class FlushResult:
    """What one ``flush()`` did. ``delivered`` counts events the platform
    accepted; ``duplicates`` the ones it had already; ``rejected`` the ones
    dropped for good (each was also reported to ``on_rejected``)."""

    delivered: int = 0
    duplicates: int = 0
    rejected: int = 0
    requeued: int = 0
    pending: int = 0


class _Stop(Exception):
    """Internal: a flush cannot go on. Carries what to raise and what to keep."""

    def __init__(self, error: MetricsisError) -> None:
        super().__init__(str(error))
        self.error = error


def _validate_config(api_key: object, endpoint: object, allow_insecure_http: bool) -> Tuple[str, str]:
    if not isinstance(api_key, str) or re.fullmatch(contract.KEY_REGEX, api_key) is None:
        # The message never echoes what was given: a mistyped secret stays out of logs.
        raise MetricsisConfigError("api_key must look like mts_k_ followed by 32 lowercase hex characters")
    if not isinstance(endpoint, str):
        raise MetricsisConfigError("endpoint must be a URL string")
    try:
        parts = urlsplit(endpoint)
        hostname = parts.hostname
        parts.port  # noqa: B018 - raises ValueError for a malformed port
    except ValueError:
        raise MetricsisConfigError("endpoint is not a valid URL") from None
    if parts.scheme not in ("http", "https"):
        raise MetricsisConfigError("endpoint must start with https:// (or http:// with allow_insecure_http)")
    if not hostname:
        raise MetricsisConfigError("endpoint has no host name")
    if parts.username is not None or parts.password is not None:
        raise MetricsisConfigError("endpoint must not contain credentials")
    if parts.query or parts.fragment:
        raise MetricsisConfigError("endpoint must not contain a query or a fragment")
    if parts.scheme == "http" and not allow_insecure_http:
        raise MetricsisConfigError(
            "endpoint uses http: the API key would travel unencrypted. "
            "Use https, or pass allow_insecure_http=True if you accept that")
    return api_key, endpoint.rstrip("/")


def _bounded(name: str, value: object, low: float, high: float, integer: bool = False) -> float:
    ok_type = isinstance(value, int) if integer else isinstance(value, (int, float))
    if isinstance(value, bool) or not ok_type or not low <= value <= high:  # type: ignore[operator]
        raise MetricsisConfigError("%s must be between %s and %s" % (name, low, high))
    return value  # type: ignore[return-value]


class MetricsisClient:
    """Sends events to a Metricsis project.

    The API key identifies the project: there is no project argument anywhere.
    ``track()`` never raises and never blocks on the network. ``flush()`` raises
    when the caller asks for certainty and the platform cannot give it.

    Delivery is effectively exactly-once inside the platform's 24 hour
    deduplication window: every event carries an id minted when it is tracked and
    resent unchanged on every retry. An event replayed after that window (for
    example from a process that was offline for more than a day) can be stored a
    second time.
    """

    def __init__(
        self,
        api_key: str,
        endpoint: str = DEFAULT_ENDPOINT,
        *,
        device_id: Optional[str] = None,
        flush_size: int = contract.FLUSH_SIZE,
        flush_interval: float = contract.FLUSH_INTERVAL_SECONDS,
        max_retries: int = contract.MAX_RETRIES,
        request_timeout: float = contract.REQUEST_TIMEOUT_SECONDS,
        close_timeout: float = contract.CLOSE_TIMEOUT_SECONDS,
        max_buffer_events: int = DEFAULT_MAX_BUFFER_EVENTS,
        max_buffer_bytes: int = DEFAULT_MAX_BUFFER_BYTES,
        allow_insecure_http: bool = False,
        ca_bundle: Optional[Union[str, "os.PathLike[str]"]] = None,
        session_start_event: bool = True,
        unit_creation_notice: bool = True,
        background: bool = True,
        on_rejected: Optional[Callable[[RejectedEvent, ErrorInfo], None]] = None,
        on_usage_warning: Optional[Callable[[str], None]] = None,
        logger: Optional[logging.Logger] = None,
        transport: Optional[object] = None,
    ) -> None:
        key, base = _validate_config(api_key, endpoint, bool(allow_insecure_http))
        self._key = _Secret(key)
        self._base = base
        self._flush_size = int(_bounded("flush_size", flush_size, 1, contract.MAX_BATCH_EVENTS, True))
        self._flush_interval = float(_bounded("flush_interval", flush_interval, 0.05, 3600))
        self._max_retries = int(_bounded("max_retries", max_retries, 0, 10, True))
        self._timeout = float(_bounded("request_timeout", request_timeout, 0.1, 120))
        self._close_timeout = float(_bounded("close_timeout", close_timeout, 0, 300))
        events_cap = int(_bounded("max_buffer_events", max_buffer_events, 1, 10_000_000, True))
        bytes_cap = int(_bounded("max_buffer_bytes", max_buffer_bytes, 1024, 1 << 34, True))
        if events_cap < self._flush_size:
            raise MetricsisConfigError("max_buffer_events must be at least flush_size")
        if device_id is not None:
            try:
                check_identity("x", device_id)
            except EventValidationError as err:
                raise MetricsisConfigError(err.message) from None
        self._session_device = device_id or "metricsis-python"
        self._session_enabled = bool(session_start_event)
        self._background = bool(background)
        self._on_rejected = on_rejected
        self._on_usage_warning = on_usage_warning
        self._log = logger or _LOG
        if base.startswith("http://"):
            self._log.warning("metricsis: the endpoint uses plain http, so the API key and every event "
                              "travel unencrypted (allow_insecure_http was set)")
        if ca_bundle is not None:
            # Refused rather than ignored: a CA that silently does not apply
            # looks like a fix that did not work.
            if transport is not None:
                raise MetricsisConfigError("ca_bundle applies to the built-in transport only; "
                                           "configure TLS in your own transport")
            if not base.startswith("https://"):
                raise MetricsisConfigError("ca_bundle needs an https endpoint")
        if transport is not None:
            self._transport = transport
        else:
            try:
                self._transport = UrllibTransport(
                    "metricsis-python/%s python/%s" % (__version__, platform.python_version()), ca_bundle)
            except ValueError as err:
                raise MetricsisConfigError(str(err)) from None

        self._buffer = Buffer(events_cap, bytes_cap)
        self._clock = ClockSync()
        self._ulid = UlidFactory()
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._wake = threading.Event()
        self._closing = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._seq = 0
        self._boot_id = secrets.token_hex(16)
        self._session_pending = self._session_enabled
        self._accepting = True
        self._state = "running"
        self._last_error: Optional[ErrorInfo] = None
        self._paused_until = 0.0
        self._probe_at = 0.0
        self._surfaced: Optional[Tuple[str, str]] = None
        self._last_flush_at = time.monotonic()
        self._last_warning: Optional[Tuple[str, float]] = None
        self._throttle: Dict[str, float] = {}
        self._stats: Dict[str, int] = {
            "tracked": 0, "delivered": 0, "duplicates": 0, "rejected": 0,
            "dropped_overflow": 0, "dropped_closed": 0, "dropped_on_close": 0,
            "retries": 0, "flushes": 0, "internal_errors": 0,
        }
        # Replaceable in tests.
        self._time: Callable[[], float] = time.time
        self._monotonic: Callable[[], float] = time.monotonic
        self._sleep: Callable[[float], None] = time.sleep
        self._random: Callable[[], float] = random.random
        # Reads self._monotonic at call time, so a test that replaces the clock
        # after construction moves the watcher's clock too.
        self._units: Optional[UnitCreationWatcher] = None
        if unit_creation_notice:
            self._units = UnitCreationWatcher(base, self._transport, self._key.reveal, self._log,
                                              lambda: self._monotonic(), self._timeout)
        _LIVE.add(self)

    # ------------------------------------------------------------------ public

    def __repr__(self) -> str:
        return "MetricsisClient(endpoint=%r, state=%r, buffered=%d)" % (
            self._base, self._state, len(self._buffer))

    def __enter__(self) -> "MetricsisClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @property
    def state(self) -> str:
        """``running``, ``paused_rate``, ``paused_plan``, ``halted`` or ``closed``."""
        return self._state

    @property
    def last_error(self) -> Optional[ErrorInfo]:
        """The last thing the platform refused, with its request id."""
        return self._last_error

    def stats(self) -> Dict[str, object]:
        with self._stats_lock:
            out: Dict[str, object] = dict(self._stats)
        events, size = len(self._buffer), self._buffer.size_bytes
        out.update({
            "state": self._state,
            "buffered": events,
            "buffered_bytes": size,
            "clock_source": self._clock.source,
            "clock_offset_ms": self._clock.offset_ms,
        })
        return out

    def track(self, event_type: str, device_id: str, payload: Optional[Mapping[str, object]] = None,
              *, event_time: object = None) -> Optional[str]:
        """Buffers one event and returns its id, or ``None`` when it was not
        accepted (malformed, or the client is closed). Never raises, never waits
        for the network. The caller's payload is not changed or kept."""
        try:
            return self._track(event_type, device_id, payload, event_time)
        except Exception:  # noqa: BLE001 - the contract: track() never raises
            self._count("internal_errors")
            self._throttled("track-internal", logging.ERROR,
                            "metricsis: an internal error stopped an event from being tracked")
            return None

    def flush(self, timeout: Optional[float] = None) -> FlushResult:
        """Sends everything buffered now and waits for the answer.

        Returns when every event that was buffered at the call is delivered or
        dropped for good. Raises MetricsisAuthError, MetricsisPlanLimitError or
        MetricsisRetryableError when it cannot, after putting the undelivered
        events back in the buffer (nothing is lost by the exception).
        """
        deadline = None if timeout is None else self._monotonic() + timeout
        try:
            return self._flush(deadline, explicit=True, interruptible=False)
        finally:
            # Without a background thread nothing else would ever ask.
            if not self._background:
                self._poll_units()

    def close(self, timeout: Optional[float] = None) -> None:
        """Stops the background thread and makes a last, bounded attempt to send
        what is buffered. Safe to call twice; ``track()`` after it returns None."""
        if self._state == "closed":
            return
        budget = self._close_timeout if timeout is None else timeout
        deadline = self._monotonic() + budget
        with self._lock:
            self._accepting = False
        self._closing.set()
        self._wake.set()
        if self._units is not None:
            self._units.close()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(max(0.0, deadline - self._monotonic()))
        try:
            self._flush(deadline, explicit=False, interruptible=False)
        except MetricsisError:
            pass  # already logged and recorded by the state machine
        leftover = len(self._buffer)
        if leftover:
            self._count("dropped_on_close", leftover)
            self._log.warning("metricsis: closed with %d event(s) still undelivered", leftover)
        self._state = "closed"
        _LIVE.discard(self)

    # ------------------------------------------------------------------ track

    def _track(self, event_type: object, device_id: object, payload: object,
               event_time: object) -> Optional[str]:
        if not self._accepting:
            self._count("dropped_closed")
            return None
        try:
            check_identity(event_type, device_id)
            moment = check_event_time(event_time, self._time())
            raw = encode_payload(payload)  # type: ignore[arg-type]
        except EventValidationError as err:
            self._reject_at_track(event_type, device_id, err)
            return None
        with self._lock:
            if not self._accepting:
                self._count("dropped_closed")
                return None
            dropped = 0
            if self._session_pending:
                # One session event per client, first in the sequence: it carries
                # the SDK and runtime context so no later event has to.
                self._session_pending = False
                dropped += self._append_locked(contract.SESSION_EVENT_TYPE, self._session_device,
                                               self._time(), self._session_payload())[1]
            event_id, more = self._append_locked(event_type, device_id, moment, raw)
            dropped += more
            started = self._ensure_thread_locked()
        self._count("tracked")
        if dropped:
            self._count("dropped_overflow", dropped)
            self._throttled("overflow", logging.WARNING,
                            "metricsis: the buffer is full, the oldest events are being dropped "
                            "(dropped_overflow in stats())")
        if not started:
            self._count("internal_errors")
            self._throttled("thread-start", logging.ERROR,
                            "metricsis: the background thread could not be started; events stay in the "
                            "buffer and the next track() tries again")
        if len(self._buffer) >= self._flush_size and self._state == "running":
            self._wake.set()
        return event_id

    def _session_payload(self) -> bytes:
        return encode_payload({
            "sdk": {"name": "metricsis-python", "version": __version__},
            "runtime": {"language": "python", "version": platform.python_version(),
                        "implementation": platform.python_implementation(),
                        "system": platform.system()},
        })

    def _append_locked(self, event_type: str, device_id: str, moment: float,
                       raw: bytes) -> Tuple[str, int]:
        event_id = self._ulid.new()
        stamped = stamp_payload(raw, self._seq, self._boot_id)
        self._seq += 1
        dropped = self._buffer.append(BufferedEvent(event_id, event_type, device_id, moment, stamped))
        return event_id, dropped

    def _reject_at_track(self, event_type: object, device_id: object, err: EventValidationError) -> None:
        self._count("rejected")
        self._throttled("track-invalid", logging.WARNING,
                        "metricsis: an event was refused at track(): %s (%s)", err.field, err.reason)
        hook = self._on_rejected
        if hook is not None:
            seen = RejectedEvent(None, str(event_type)[:100], str(device_id)[:255])
            self._call_hook("on_rejected", hook, seen,
                            ErrorInfo("SDK_VALIDATION_FAILED", "%s: %s" % (err.field, err.message)))

    # ------------------------------------------------------------------ flush

    def _flush(self, deadline: Optional[float], explicit: bool, interruptible: bool) -> FlushResult:
        if not self._acquire_flush(deadline):
            if explicit:
                raise MetricsisRetryableError(ErrorInfo(
                    "SDK_FLUSH_BUSY", "Another flush is still running; try again."))
            return FlushResult(pending=len(self._buffer))
        try:
            return self._flush_locked(deadline, explicit, interruptible)
        finally:
            self._flush_lock.release()

    def _acquire_flush(self, deadline: Optional[float]) -> bool:
        if deadline is None:
            return self._flush_lock.acquire()
        return self._flush_lock.acquire(timeout=max(0.0, deadline - self._monotonic()))

    def _flush_locked(self, deadline: Optional[float], explicit: bool, interruptible: bool) -> FlushResult:
        result = FlushResult()
        blocked = self._blocked(explicit)
        if blocked is not None:
            result.pending = len(self._buffer)
            return result
        self._check_clock(deadline)
        budget = len(self._buffer)
        taken = 0
        deferred: List[BufferedEvent] = []
        pending: Deque[List[BufferedEvent]] = deque()
        current: List[BufferedEvent] = []
        self._count("flushes")
        started = self._monotonic()
        try:
            while True:
                if not pending:
                    if taken >= budget:
                        break
                    if deadline is not None and self._monotonic() >= deadline:
                        raise _Stop(MetricsisRetryableError(ErrorInfo(
                            "SDK_DEADLINE", "The flush ran out of time; the events stay in the buffer.")))
                    if interruptible and self._closing.is_set():
                        break
                    probe = self._clock.needs_probe(self._monotonic())
                    cap = 1 if probe else contract.MAX_BATCH_EVENTS
                    batch = self._buffer.take(min(cap, budget - taken), contract.MAX_BATCH_BYTES)
                    if not batch:
                        break
                    taken += len(batch)
                    pending.append(batch)
                current = pending.popleft()
                self._send(current, deadline, interruptible, result, deferred, pending)
                current = []
        except Exception as raised:  # noqa: BLE001 - nothing may take the events with it
            if isinstance(raised, _Stop):
                stop = raised
            else:
                # A fault in the SDK or in a custom transport: the events taken for
                # this flush go back instead of being lost with the exception.
                self._count("internal_errors")
                self._throttled("flush-internal", logging.ERROR,
                                "metricsis: an internal error stopped a flush; the events stay in the buffer")
                stop = _Stop(MetricsisRetryableError(ErrorInfo(
                    "SDK_INTERNAL", "An internal error stopped the flush; the events stay in the buffer.")))
            leftover: List[BufferedEvent] = list(deferred) + list(current)
            for chunk in pending:
                leftover.extend(chunk)
            self._requeue(leftover)
            result.requeued = len(leftover)
            result.pending = len(self._buffer)
            self._finish_flush(result, started)
            if explicit:
                raise stop.error from None
            return result
        self._requeue(deferred)
        result.requeued = len(deferred)
        result.pending = len(self._buffer)
        self._finish_flush(result, started)
        if deferred and explicit:
            raise MetricsisRetryableError(ErrorInfo(
                "QUEUE_FULL", "%d event(s) were not queued by the platform and stay in the buffer." % len(deferred)))
        return result

    def _check_clock(self, deadline: Optional[float]) -> None:
        """One ``GET /v1/time`` when a flush has something to send and the check is
        due. It never raises, never changes the client's state and never holds an
        event back: no answer simply leaves the single-event probe as the fallback.
        The request carries no API key (the route is public) and is not retried."""
        if len(self._buffer) == 0 or self._closing.is_set():
            return
        getter = getattr(self._transport, "get", None)
        if not callable(getter):
            return
        now = self._monotonic()
        if not self._clock.check_due(now):
            return
        timeout = self._timeout
        if deadline is not None:
            timeout = min(timeout, deadline - now)
            if timeout <= 0:
                return
        try:
            sent_ms = int(self._time() * 1000)
            response = getter(self._base + contract.PATH_TIME, {"Accept": "application/json"}, timeout)
            received_ms = int(self._time() * 1000)
            skew = self._time_skew(response, sent_ms, received_ms)
            if skew is None:
                self._clock.check_failed(self._monotonic())
                return
            self._clock.record_check(skew, self._monotonic())
            if is_too_far(skew):
                hint = zone_hint(skew)
                # The text holds only what the SDK computed: no URL, key or server text.
                self._log.warning(
                    "metricsis: the device clock%s is %s %s the platform's. Check the device's %s. "
                    "Event times are corrected by that amount",
                    " or its time zone" if hint else "", describe_amount(skew),
                    "behind" if skew > 0 else "ahead of",
                    "date, time and time zone" if hint else "date and time")
        except Exception:  # noqa: BLE001 - a custom transport may raise anything
            self._clock.check_failed(self._monotonic())

    @staticmethod
    def _time_skew(response: object, sent_ms: int, received_ms: int) -> Optional[int]:
        """The skew from a GET answer, or None for anything but a readable 200."""
        if getattr(response, "status", None) != 200:
            return None
        raw = getattr(response, "body", None)
        if not isinstance(raw, (bytes, bytearray)) or len(raw) > contract.MAX_RESPONSE_BYTES:
            return None
        try:
            parsed = json.loads(bytes(raw).decode("utf-8"))
        except (ValueError, RecursionError):
            return None
        return skew_from_time_answer(sent_ms, received_ms, parsed)

    def _blocked(self, explicit: bool) -> Optional[MetricsisError]:
        """None when a flush may go ahead. When the state forbids it: raises for
        an explicit flush, returns the reason for a background one."""
        now = self._monotonic()
        state = self._state
        error: Optional[MetricsisError] = None
        if state == "closed":
            return MetricsisRetryableError(ErrorInfo("SDK_CLOSED", "The client is closed."))
        if state == "halted":
            error = MetricsisAuthError(self._last_error or ErrorInfo("AUTH_INVALID_API_KEY", "The key was refused."))
        elif state == "paused_plan" and now < self._probe_at:
            error = MetricsisPlanLimitError(self._last_error or ErrorInfo("PLAN_LIMIT_REACHED", "The plan limit was reached."))
        elif state == "paused_rate" and now < self._paused_until:
            error = MetricsisRetryableError(
                self._last_error or ErrorInfo("ING_RATE_LIMITED", "Rate limited."),
                retry_after=self._paused_until - now)
        else:
            wait = self._clock.retry_remaining(now)
            if wait > 0 and self._clock.needs_probe(now):
                error = MetricsisRetryableError(
                    self._last_error or ErrorInfo("VALIDATION_FAILED", "The device clock is refused."),
                    retry_after=wait)
        if error is None:
            return None
        if explicit and state != "closed":
            raise error
        return error

    def _requeue(self, events: List[BufferedEvent]) -> None:
        dropped = self._buffer.push_front(events)
        if dropped:
            self._count("dropped_overflow", dropped)

    def _finish_flush(self, result: FlushResult, started: float) -> None:
        self._last_flush_at = self._monotonic()
        self._log.debug("metricsis: flush delivered=%d duplicates=%d rejected=%d requeued=%d pending=%d in %.0f ms",
                        result.delivered, result.duplicates, result.rejected, result.requeued,
                        result.pending, (self._last_flush_at - started) * 1000)

    # -------------------------------------------------------------- send path

    def _send(self, events: List[BufferedEvent], deadline: Optional[float], interruptible: bool,
              result: FlushResult, deferred: List[BufferedEvent], pending: Deque[List[BufferedEvent]]) -> None:
        single = self._clock.needs_probe(self._monotonic()) and len(events) == 1
        if single:
            body = events[0].to_json(0.0)
            path = contract.PATH_SINGLE
        else:
            offset = self._clock.applied_seconds()
            body = b'{"events":[' + b",".join(e.to_json(offset) for e in events) + b"]}"
            path = contract.PATH_BATCH
        decision = self._post_with_retries(path, body, single, len(events), deadline, interruptible)
        action = decision.action
        if action == ACTION_DELIVER:
            self._on_delivered(events, decision, single, result, deferred)
        elif action == ACTION_SPLIT and len(events) > 1:
            middle = len(events) // 2
            pending.appendleft(events[middle:])
            pending.appendleft(events[:middle])
        elif single and self._is_clock_fault(events[0], decision):
            self._clock.refused(self._monotonic(), contract.CLOCK_RETRY_SECONDS)
            info = self._info(decision)
            self._set_last_error("running", info, logging.ERROR,
                                 "metricsis: the platform refused the device clock (more than 24 hours "
                                 "off); events stay buffered and the clock is probed again in %d s",
                                 int(contract.CLOCK_RETRY_SECONDS))
            raise _Stop(MetricsisRetryableError(info, retry_after=contract.CLOCK_RETRY_SECONDS))
        elif action in (ACTION_DROP, ACTION_SPLIT):
            self._drop(events, decision, result)
        elif action == ACTION_PAUSE_RATE:
            self._pause_rate(decision)
        elif action == ACTION_PAUSE_PLAN:
            info = self._info(decision)
            self._probe_at = self._monotonic() + contract.PLAN_PROBE_SECONDS
            self._set_last_error("paused_plan", info, logging.WARNING,
                                 "metricsis: ingestion is paused (%s): %s [request_id=%s]",
                                 info.code, info.message, info.request_id)
            raise _Stop(MetricsisPlanLimitError(info))
        elif action == ACTION_HALT:
            info = self._info(decision)
            self._set_last_error("halted", info, logging.ERROR,
                                 "metricsis: ingestion is halted (%s): %s [request_id=%s]. "
                                 "Replace the API key; events keep buffering until the buffer is full",
                                 info.code, info.message, info.request_id)
            raise _Stop(MetricsisAuthError(info))
        else:  # a retry that ran out of attempts
            info = self._info(decision)
            self._last_error = info
            self._throttled("retry-exhausted", logging.WARNING,
                            "metricsis: the platform could not be reached (%s: %s); %d event(s) stay in the buffer",
                            info.code, info.message, len(events))
            raise _Stop(MetricsisRetryableError(info))

    def _is_clock_fault(self, probe: BufferedEvent, decision: Decision) -> bool:
        """Whether a 400 on the first single send is the device clock's fault.

        The platform refuses no event for its clock any more; an older one either
        refuses the offset itself (more than 24 hours), or, when
        the clock runs ahead, refuses the event's time as too far in the future
        before it ever looks at the offset. In that second case the event's time
        is within bounds by the device's own clock, which is how it is told apart
        from an event whose time is bad on its own.
        """
        if decision.status != 400 or decision.action != ACTION_DROP:
            return False
        if decision.clock_refused:
            return True
        return ("event_time" in decision.fields
                and abs(probe.time - self._time()) <= contract.MAX_FUTURE_SECONDS)

    def _post_with_retries(self, path: str, body: bytes, single: bool, count: int,
                           deadline: Optional[float], interruptible: bool) -> Decision:
        """One request, retried while the answer is retryable. Returns the last
        decision; an action other than ``retry`` is final, a ``retry`` means the
        attempts (or the deadline) ran out."""
        last = self._attempt(path, body, single, count, deadline)
        for attempt in range(self._max_retries):
            if last.action != ACTION_RETRY:
                return last
            delay = self._backoff(attempt)
            if deadline is not None and self._monotonic() + delay >= deadline:
                return last
            self._count("retries")
            if interruptible:
                if self._wait_interruptibly(delay):
                    raise _Stop(MetricsisRetryableError(ErrorInfo(
                        "SDK_CLOSING", "The client is closing; the events stay in the buffer.")))
            else:
                self._sleep(delay)
            last = self._attempt(path, body, single, count, deadline)
        return last

    def _attempt(self, path: str, body: bytes, single: bool, count: int,
                 deadline: Optional[float]) -> Decision:
        headers = {
            contract.KEY_HEADER: self._key.reveal(),
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if single:
            headers["X-Client-Time"] = format_time(self._time())
        # Grows with the body: a fixed timeout cut a large backlog batch on a
        # slow line every time. A flush deadline still caps it.
        timeout = body_timeout(self._timeout, len(body))
        if deadline is not None:
            timeout = min(timeout, deadline - self._monotonic())
            if timeout <= 0:
                raise _Stop(MetricsisRetryableError(ErrorInfo(
                    "SDK_DEADLINE", "The flush ran out of time; the events stay in the buffer.")))
        try:
            response = self._transport.post(self._base + path, headers, body, timeout)  # type: ignore[attr-defined]
        except TransportError as err:
            return Decision(action=ACTION_RETRY, state="running", status=0,
                            code="SDK_NETWORK_ERROR", message=err.message)
        except Exception:  # noqa: BLE001 - a custom transport may raise anything
            # The exception's text is not used: it could carry request details.
            return Decision(action=ACTION_RETRY, state="running", status=0,
                            code="SDK_NETWORK_ERROR", message="The request failed.")
        return classify(response.status, response.headers, response.body, not single, count)

    def _wait_interruptibly(self, delay: float) -> bool:
        """Waits ``delay`` seconds; True when the client started closing meanwhile."""
        return self._closing.wait(delay)

    def _backoff(self, attempt: int) -> float:
        base = contract.BACKOFF_SECONDS[min(attempt, len(contract.BACKOFF_SECONDS) - 1)]
        # Full jitter, drawn from [base/2, base*1.5]: a plant of devices
        # reconnecting after a power cut must not retry in step.
        return base * (contract.JITTER_LOW + (contract.JITTER_HIGH - contract.JITTER_LOW) * self._random())

    # ----------------------------------------------------------- outcomes

    def _on_delivered(self, events: List[BufferedEvent], decision: Decision, single: bool,
                      result: FlushResult, deferred: List[BufferedEvent]) -> None:
        if single:
            changed = self._clock.record(decision.time_offset_ms, self._monotonic())
            if changed:
                self._log.warning(
                    "metricsis: the device clock is %.1f s off the platform's; event times are corrected "
                    "by that amount (offset_ms=%s)", (decision.time_offset_ms or 0) / 1000.0,
                    decision.time_offset_ms)
        requeue = sorted(set(decision.requeue))
        if self._units is not None:
            # Duplicates cannot be told apart from new events here, so they are included.
            left_out = set(requeue) | {index for index, _, _ in decision.dropped}
            self._units.note_accepted([e.event_id for i, e in enumerate(events) if i not in left_out])
        for index in requeue:
            deferred.append(events[index])
        for index, code, message in decision.dropped:
            self._report_rejected(events[index], ErrorInfo(code, message, 202, decision.request_id))
        duplicates = decision.duplicates
        delivered = max(0, len(events) - len(requeue) - len(decision.dropped) - duplicates)
        result.delivered += delivered
        result.duplicates += duplicates
        result.rejected += len(decision.dropped)
        self._count("delivered", delivered)
        self._count("duplicates", duplicates)
        self._count("rejected", len(decision.dropped))
        if decision.anomalies:
            self._throttled("anomaly", logging.WARNING,
                            "metricsis: the platform's batch answer had %d entries the SDK could not use",
                            decision.anomalies)
        if decision.usage_warning:
            self._usage_warning(decision.usage_warning)
        if self._state in ("paused_rate", "paused_plan"):
            self._log.info("metricsis: ingestion resumed")
            self._state = "running"
            self._surfaced = None

    def _drop(self, events: List[BufferedEvent], decision: Decision, result: FlushResult) -> None:
        info = self._info(decision)
        self._last_error = info
        for event in events:
            self._report_rejected(event, info)
        result.rejected += len(events)
        self._count("rejected", len(events))
        self._throttled("drop", logging.WARNING,
                        "metricsis: the platform refused %d event(s) for good (%s): %s [request_id=%s]",
                        len(events), info.code, info.message, info.request_id)

    def _pause_rate(self, decision: Decision) -> None:
        info = self._info(decision)
        wait = decision.retry_after or contract.RATE_LIMIT_FALLBACK_SECONDS
        self._paused_until = self._monotonic() + wait
        self._set_last_error("paused_rate", info, logging.INFO,
                             "metricsis: rate limited, pausing %.0f s [request_id=%s]", wait, info.request_id)
        raise _Stop(MetricsisRetryableError(info, retry_after=wait))

    @staticmethod
    def _info(decision: Decision) -> ErrorInfo:
        return ErrorInfo(decision.code or "SDK_ERROR", decision.message, decision.status or None,
                         decision.request_id)

    def _set_last_error(self, state: str, info: ErrorInfo, level: int, message: str, *args: object) -> None:
        self._last_error = info
        key = (state, info.code)
        if state != "running":
            self._state = state
        if self._surfaced != key:  # surfaced once per state and code
            self._surfaced = key
            self._log.log(level, message, *args)

    def _report_rejected(self, event: BufferedEvent, info: ErrorInfo) -> None:
        hook = self._on_rejected
        if hook is not None:
            self._call_hook("on_rejected", hook, RejectedEvent(event.event_id, event.event_type, event.device_id), info)

    def _usage_warning(self, text: str) -> None:
        now = self._monotonic()
        last = self._last_warning
        if last is not None and last[0] == text and now - last[1] < contract.USAGE_WARNING_REPEAT_SECONDS:
            return
        self._last_warning = (text, now)
        self._log.info("metricsis: usage warning from the platform: %s", text)
        hook = self._on_usage_warning
        if hook is not None:
            self._call_hook("on_usage_warning", hook, text)

    def _call_hook(self, name: str, hook: Callable[..., None], *args: object) -> None:
        try:
            hook(*args)
        except Exception:  # noqa: BLE001 - a caller's hook must not stop the flusher
            self._throttled("hook-" + name, logging.ERROR, "metricsis: the %s hook raised an exception", name)

    # ------------------------------------------------------------ background

    def _ensure_thread_locked(self) -> bool:
        """False when the thread is needed and the system would not start one (a
        limit on threads or memory). It is remembered only once it runs, so the
        next track() tries again and close() never joins one that did not start."""
        if not self._background or self._thread is not None or not self._accepting:
            return True
        thread = threading.Thread(target=self._run, name="metricsis-flush", daemon=True)
        try:
            thread.start()
        except (RuntimeError, MemoryError):
            return False
        self._thread = thread
        return True

    def _run(self) -> None:
        while not self._closing.is_set():
            wait = self._seconds_until_due()
            if self._units is not None:
                wait = min(wait, self._units.due_in())
            self._wake.wait(max(wait, 0.001))
            self._wake.clear()
            if self._closing.is_set():
                break
            if self._blocked_for() <= 0 and self._due():
                try:
                    self._flush(None, explicit=False, interruptible=True)
                except MetricsisError:
                    pass  # recorded in last_error and logged by the state machine
                except Exception:  # noqa: BLE001 - the flusher must survive anything
                    self._throttled("flusher", logging.ERROR, "metricsis: the background flush failed unexpectedly")
                self._last_flush_at = self._monotonic()
            # After the flush: delivery comes first, the notice is a courtesy.
            self._poll_units()

    def _poll_units(self) -> None:
        """Asks which accepted events created a unit. Never raises and never waits
        for more than one request timeout."""
        if self._units is not None and not self._closing.is_set():
            self._units.poll()

    def _due(self) -> bool:
        return (len(self._buffer) >= self._flush_size
                or self._monotonic() - self._last_flush_at >= self._flush_interval)

    def _seconds_until_due(self) -> float:
        until_interval = self._last_flush_at + self._flush_interval - self._monotonic()
        return max(until_interval, self._blocked_for())

    def _blocked_for(self) -> float:
        """Seconds the state still forbids a flush attempt."""
        now = self._monotonic()
        state = self._state
        if state == "halted":
            return self._flush_interval
        if state == "paused_plan":
            return max(0.0, self._probe_at - now)
        if state == "paused_rate":
            return max(0.0, self._paused_until - now)
        return self._clock.retry_remaining(now) if self._clock.needs_probe(now) else 0.0

    # ----------------------------------------------------------- housekeeping

    def _count(self, name: str, amount: int = 1) -> None:
        with self._stats_lock:
            self._stats[name] += amount

    def _throttled(self, key: str, level: int, message: str, *args: object) -> None:
        """Logs at most once a minute per key: a bulk path never logs per item."""
        now = self._monotonic()
        last = self._throttle.get(key)
        if last is not None and now - last < _THROTTLE_SECONDS:
            return
        self._throttle[key] = now
        self._log.log(level, message, *args)

    def _after_fork_in_child(self) -> None:
        """A forked child owns no thread and may inherit locks held by threads
        that do not exist there. It starts clean: new locks, a new boot id, an
        empty buffer (the parent still holds and sends its own events) and an id
        factory of its own (a copy would count up from the parent's last id and
        could mint the parent's next one)."""
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._buffer.reset_lock()
        self._buffer.clear()
        self._ulid = UlidFactory()
        self._clock.reset_lock()
        self._wake = threading.Event()
        self._closing = threading.Event()
        self._thread = None
        if self._units is not None:
            self._units.reset_after_fork()
        self._seq = 0
        self._boot_id = secrets.token_hex(16)
        self._session_pending = self._session_enabled


def _close_all_at_exit() -> None:
    for client in list(_LIVE):
        try:
            client.close()
        except Exception:  # noqa: BLE001 - exit must not fail on one client
            pass


def _after_fork_in_child() -> None:
    for client in list(_LIVE):
        client._after_fork_in_child()


atexit.register(_close_all_at_exit)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)
