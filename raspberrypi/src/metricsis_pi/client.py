"""The device client: track, buffer, send, and keep what could not be sent.

``DeviceClient`` follows the shared SDK contract (``contract/``) the way the
Python SDK does, and adds what a Raspberry Pi on a factory floor needs:

- **A durable disk queue** (``queue_dir``). A batch that fails to send is
  written to disk, fsync'd, and sent first once the link is back, with the times
  the events really happened. Events still in memory when the process stops
  (``close()``, SIGTERM through systemd) are written there too, and the next
  start replays them. A power cut loses at most the batch being written, plus
  what was tracked since the last flush attempt (at most ``flush_interval``).
  The queue's files are the key's own: a start with another key never sends
  them (``previous_api_key`` hands them over after a key rotation, and
  ``adopt_legacy_queue`` the untagged queue of an earlier version).
- **MQTT** as an optional transport (``transport=MQTTTransport(...)``). HTTP
  stays the default because it is the transport that answers.
- **The clock check** through ``GET /v1/time``, which needs no key and spends no
  event. A Pi without a real-time clock that boots without network believes it
  is the last time it shut down; the learned offset corrects every event time
  sent afterwards, on both transports (the platform corrects neither a batch
  nor an MQTT message itself).

States, as in every SDK: ``running``, ``paused_rate`` (429: waits
``Retry-After``), ``paused_plan`` (402, or a suspended account: probes again
after an hour), ``halted`` (the key is refused: keeps queueing, sends nothing
until restarted with a new key) and ``closed``.
"""

from __future__ import annotations

import atexit
import logging
import os
import platform
import random
import re
import secrets
import threading
import time
import weakref
from dataclasses import dataclass
from typing import Callable, Dict, List, Mapping, Optional, Tuple, Union
from urllib.parse import urlsplit

from metricsis import (
    ErrorInfo,
    MetricsisAuthError,
    MetricsisConfigError,
    MetricsisPlanLimitError,
    MetricsisRetryableError,
    RejectedEvent,
    contract,
)
from metricsis.buffer import Buffer
from metricsis.clock import ClockSync, describe_amount, is_too_far, zone_hint
from metricsis.event import (
    BufferedEvent,
    EventValidationError,
    check_event_time,
    check_identity,
    encode_payload,
    stamp_payload,
)
from metricsis.ulid import UlidFactory
from metricsis.unit_creations import UnitCreationWatcher

from ._secret import _Secret
from ._version import __version__
from .diskqueue import DEFAULT_MAX_BYTES, LEGACY_DATA_NAME, DiskQueue, key_mark
from .http import HTTPTransport
from .mqtt import MQTTTransport
from .outcome import SendOutcome, all_retry
from .topic import TopicError
from .web import PiHTTP

DEFAULT_ENDPOINT = "https://api.metricsis.com"
DEFAULT_MAX_BUFFER_EVENTS = 10000
DEFAULT_MAX_BUFFER_BYTES = 8 * 1024 * 1024
DEFAULT_MAX_SEND_EVENTS = 100
SDK_NAME = "metricsis-raspberrypi"
# A failed attempt waits 1, 2, 4... seconds, at most this long, with jitter.
_MAX_RETRY_WAIT = 60.0
_THROTTLE_SECONDS = 60.0

_LOG = logging.getLogger("metricsis")
_LOG.addHandler(logging.NullHandler())
_LIVE: "weakref.WeakSet[DeviceClient]" = weakref.WeakSet()


@dataclass
class FlushResult:
    """What one ``flush()`` did. Over MQTT ``delivered`` counts messages the
    broker confirmed, not events the platform accepted."""

    delivered: int = 0
    duplicates: int = 0
    rejected: int = 0
    pending: int = 0


def _check_endpoint(endpoint: object, allow_insecure_http: bool) -> str:
    if not isinstance(endpoint, str):
        raise MetricsisConfigError("endpoint must be a URL string")
    try:
        parts = urlsplit(endpoint)
        parts.port  # noqa: B018 - raises ValueError for a malformed port
    except ValueError:
        raise MetricsisConfigError("endpoint is not a valid URL") from None
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise MetricsisConfigError("endpoint must be an https:// URL with a host name")
    if parts.username is not None or parts.password is not None or parts.query or parts.fragment:
        raise MetricsisConfigError("endpoint must not contain credentials, a query or a fragment")
    if parts.scheme == "http" and not allow_insecure_http:
        raise MetricsisConfigError(
            "endpoint uses http: the API key would travel unencrypted. "
            "Use https, or pass allow_insecure_http=True if you accept that")
    return endpoint.rstrip("/")


def _bounded(name: str, value: object, low: float, high: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= high:
        raise MetricsisConfigError("%s must be between %s and %s" % (name, low, high))
    return float(value)


def _board_model() -> Optional[str]:
    """The board name a Raspberry Pi's device tree carries, e.g. "Raspberry Pi 5
    Model B Rev 1.0"; None elsewhere."""
    try:
        with open("/proc/device-tree/model", "rb") as handle:
            text = handle.read(200).rstrip(b"\x00").decode("utf-8", "replace").strip()
    except OSError:
        return None
    return text or None


class DeviceClient:
    """Sends a device's events to a Metricsis project.

    The API key identifies the project; there is no project argument for HTTP.
    ``track()`` never raises and never waits for the network. Delivery is
    at-least-once: over HTTP and MQTT alike every event carries an id the
    platform remembers for 24 hours (by default), so a retry inside that window
    is stored once; one replayed later, after a lost confirmation, can be
    stored twice.
    """

    def __init__(
        self,
        api_key: str,
        endpoint: str = DEFAULT_ENDPOINT,
        *,
        transport: Optional[MQTTTransport] = None,
        device_id: Optional[str] = None,
        queue_dir: Optional[str] = None,
        queue_max_bytes: int = DEFAULT_MAX_BYTES,
        previous_api_key: Optional[str] = None,
        adopt_legacy_queue: bool = False,
        flush_size: int = contract.FLUSH_SIZE,
        flush_interval: float = contract.FLUSH_INTERVAL_SECONDS,
        max_send_events: int = DEFAULT_MAX_SEND_EVENTS,
        request_timeout: float = contract.REQUEST_TIMEOUT_SECONDS,
        close_timeout: float = contract.CLOSE_TIMEOUT_SECONDS,
        max_buffer_events: int = DEFAULT_MAX_BUFFER_EVENTS,
        max_buffer_bytes: int = DEFAULT_MAX_BUFFER_BYTES,
        allow_insecure_http: bool = False,
        ca_bundle: Optional[Union[str, "os.PathLike[str]"]] = None,
        clock_check: bool = True,
        unit_creation_notice: bool = True,
        session_start_event: bool = True,
        background: bool = True,
        on_rejected: Optional[Callable[[RejectedEvent, ErrorInfo], None]] = None,
        on_usage_warning: Optional[Callable[[str], None]] = None,
        logger: Optional[logging.Logger] = None,
        http_poster: Optional[object] = None,
    ) -> None:
        if not isinstance(api_key, str) or re.fullmatch(contract.KEY_REGEX, api_key) is None:
            raise MetricsisConfigError("api_key must look like mts_k_ followed by 32 lowercase hex characters")
        if previous_api_key is not None and (not isinstance(previous_api_key, str) or re.fullmatch(
                contract.KEY_REGEX, previous_api_key) is None):
            raise MetricsisConfigError("previous_api_key must look like mts_k_ followed by 32 lowercase hex characters")
        if transport is not None and not isinstance(transport, MQTTTransport):
            raise MetricsisConfigError("transport must be an MQTTTransport, or None for HTTP")
        self._key = _Secret(api_key)
        self._base = _check_endpoint(endpoint, bool(allow_insecure_http))
        self._flush_size = int(_bounded("flush_size", flush_size, 1, contract.MAX_BATCH_EVENTS))
        self._flush_interval = _bounded("flush_interval", flush_interval, 0.05, 3600)
        self._max_send = int(_bounded("max_send_events", max_send_events, 1, contract.MAX_BATCH_EVENTS))
        self._timeout = _bounded("request_timeout", request_timeout, 0.1, 120)
        self._close_timeout = _bounded("close_timeout", close_timeout, 0, 300)
        events_cap = int(_bounded("max_buffer_events", max_buffer_events, 1, 10_000_000))
        bytes_cap = int(_bounded("max_buffer_bytes", max_buffer_bytes, 64 * 1024, 1 << 32))
        if events_cap < self._flush_size:
            raise MetricsisConfigError("max_buffer_events must be at least flush_size")
        self._log = logger or _LOG
        self._mqtt = transport
        default_device = device_id if device_id is not None else (
            transport.device_id if transport is not None else platform.node() or "raspberrypi")
        try:
            check_identity("x", default_device)
            if transport is not None:
                transport.check_device(default_device)
        except (EventValidationError, TopicError) as err:
            raise MetricsisConfigError("device_id: %s" % err.message) from None
        self._device = default_device
        if self._base.startswith("http://"):
            self._log.warning("metricsis: the endpoint uses plain http, so the API key and every event "
                              "travel unencrypted (allow_insecure_http was set)")
        user_agent = "%s/%s python/%s" % (SDK_NAME, __version__, platform.python_version())
        if ca_bundle is not None:
            # Refused rather than ignored, as ssl_context is on MQTTTransport: a CA
            # that silently does not apply looks like a fix that did not work.
            if http_poster is not None:
                raise MetricsisConfigError("ca_bundle applies to the built-in HTTPS client only; "
                                           "configure TLS in your own http_poster")
            if not self._base.startswith("https://"):
                raise MetricsisConfigError("ca_bundle needs an https endpoint")
        try:
            poster = http_poster or PiHTTP(user_agent, ca_bundle)
        except ValueError as err:
            raise MetricsisConfigError(str(err)) from None
        self._http = HTTPTransport(self._base, poster, self._timeout)
        self._http.bind(self._key)
        if transport is not None:
            transport.bind(self._key, self._log)
        self._queue: Optional[DiskQueue] = None
        adopted = 0
        if queue_dir is not None:
            # The queue is named for the key (its mark, never the key itself):
            # events queued under one key are replayed with that key only, since
            # the key decides the project they land in.
            mark = key_mark(api_key)
            try:
                self._queue = DiskQueue(queue_dir, int(_bounded("queue_max_bytes", queue_max_bytes,
                                                                 4096, 1 << 40)), key_mark=mark)
                if previous_api_key is not None:
                    # The operator says both keys are one project's: only they
                    # can, so this never happens without the old key.
                    adopted = self._queue.adopt(key_mark(previous_api_key))
                if adopt_legacy_queue:
                    # Likewise: only the operator knows the untagged queue of an
                    # earlier version was written with this key.
                    adopted += self._queue.adopt_legacy()
                if adopted:
                    if self._queue.dropped_overflow:
                        self._log.warning("metricsis: the disk queue reached its size limit while taking over "
                                          "earlier events; the oldest %d were dropped",
                                          self._queue.dropped_overflow)
                    if self._queue.dropped_oversize:
                        self._log.warning("metricsis: %d earlier event(s) are each larger than queue_max_bytes "
                                          "and were not taken over", self._queue.dropped_oversize)
            except OSError as err:
                if self._queue is not None:
                    self._queue.close()
                raise MetricsisConfigError("queue_dir cannot be used: %s" % err.strerror) from None
            except RuntimeError as err:
                if self._queue is not None:
                    self._queue.close()
                raise MetricsisConfigError(str(err)) from None
            for path, pending in self._queue.foreign:
                if os.path.basename(path) == LEGACY_DATA_NAME:
                    self._log.warning(
                        "metricsis: %s holds %d bytes of events queued by an SDK version that did not "
                        "record the key; they are not sent. If this device wrote them with this same key, "
                        "start it once with adopt_legacy_queue=True", path, pending)
                else:
                    self._log.warning(
                        "metricsis: %s holds %d bytes of events queued under another API key; they are not "
                        "sent with this one. If that key was this project's, pass it once as "
                        "previous_api_key", path, pending)
        elif previous_api_key is not None or adopt_legacy_queue:
            self._log.warning("metricsis: previous_api_key and adopt_legacy_queue do nothing without queue_dir")
        self._clock_check = bool(clock_check)
        self._session_enabled = bool(session_start_event)
        self._background = bool(background)
        self._on_rejected = on_rejected
        self._on_usage_warning = on_usage_warning

        self._buffer = Buffer(events_cap, bytes_cap)
        self._clock = ClockSync()
        self._ulid = UlidFactory()
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        # Guards _taken (the events a flush has out of memory) and _abandoned
        # (close() stopped waiting for that flush and saved them itself).
        self._hand_lock = threading.Lock()
        self._taken: List[BufferedEvent] = []
        self._abandoned = False
        self._queue_left_at_fork = False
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
        self._resume_at = 0.0
        self._failures = 0
        self._surfaced: Optional[Tuple[str, str]] = None
        self._last_warning: Optional[Tuple[str, float]] = None
        self._throttle: Dict[str, float] = {}
        self._stats: Dict[str, int] = {
            "tracked": 0, "delivered": 0, "duplicates": 0, "rejected": 0,
            "dropped_overflow": 0, "dropped_closed": 0, "spilled": 0, "replayed": 0,
            "failed_attempts": 0, "internal_errors": 0,
        }
        self._queued_at_start = len(self._queue) if self._queue is not None else 0
        if adopted:
            self._log.info("metricsis: %d event(s) queued under an earlier key now go with this one",
                           adopted)
        if self._queued_at_start:
            self._log.info("metricsis: %d event(s) from an earlier run are queued on disk and will be sent",
                           self._queued_at_start)
        # Replaceable in tests.
        self._time: Callable[[], float] = time.time
        self._monotonic: Callable[[], float] = time.monotonic
        self._random: Callable[[], float] = random.random
        # Reads self._monotonic at call time, so a test that replaces the clock
        # after construction moves the watcher's clock too. Over MQTT a broker
        # acknowledgement is not the platform's acceptance, so nothing is asked.
        self._units: Optional[UnitCreationWatcher] = None
        if unit_creation_notice and transport is None:
            self._units = UnitCreationWatcher(self._base, poster, self._key.reveal, self._log,
                                              lambda: self._monotonic(), self._timeout)
        _LIVE.add(self)
        if self._queued_at_start and self._background:
            with self._lock:
                started = self._ensure_thread_locked()
            if not started:
                self._thread_refused()

    # ------------------------------------------------------------------ public

    def __repr__(self) -> str:
        return "DeviceClient(endpoint=%r, transport=%s, state=%r)" % (
            self._base, "mqtt" if self._mqtt is not None else "http", self._state)

    def __enter__(self) -> "DeviceClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @property
    def state(self) -> str:
        return self._state

    @property
    def last_error(self) -> Optional[ErrorInfo]:
        return self._last_error

    def stats(self) -> Dict[str, object]:
        """Counters for a health probe. Over MQTT ``delivered`` is also given as
        ``handed_to_broker``: the broker has those events, and the platform may
        still have dropped them (a plan without MQTT, a used up quota)."""
        with self._stats_lock:
            out: Dict[str, object] = dict(self._stats)
        out.update({
            "state": self._state,
            "transport": "mqtt" if self._mqtt is not None else "http",
            "buffered": len(self._buffer),
            "queued": len(self._queue) if self._queue is not None else 0,
            "queued_bytes": self._queue.pending_bytes if self._queue is not None else 0,
            "clock_source": self._clock.source,
            "clock_offset_ms": self._clock.offset_ms,
        })
        if self._queue is not None:
            out["dropped_overflow"] = int(out["dropped_overflow"]) + self._queue.dropped_overflow  # type: ignore[call-overload]
            out["corrupt_skipped"] = self._queue.corrupt_skipped
            out["dropped_oversize"] = self._queue.dropped_oversize
        if self._mqtt is not None:
            out["handed_to_broker"] = out["delivered"]
            out["mqtt_connects"] = self._mqtt.connects
            out["mqtt_disconnects"] = self._mqtt.disconnects
            out["mqtt_topic_refusals"] = self._mqtt.topic_refusals
            out["mqtt_too_large"] = self._mqtt.too_large
        return out

    def track(self, event_type: str, payload: Optional[Mapping[str, object]] = None, *,
              device_id: Optional[str] = None, event_time: object = None) -> Optional[str]:
        """Buffers one event and returns its id, or None when it was not
        accepted (malformed, or the client is closed). Never raises, never waits
        for the network. ``device_id`` defaults to the client's."""
        try:
            return self._track(event_type, device_id if device_id is not None else self._device,
                               payload, event_time)
        except Exception:  # noqa: BLE001 - the contract: track() never raises
            self._count("internal_errors")
            self._throttled("track-internal", logging.ERROR,
                            "metricsis: an internal error stopped an event from being tracked")
            return None

    def flush(self, timeout: Optional[float] = None) -> FlushResult:
        """Sends everything in memory and on disk now and waits, at most
        ``timeout`` seconds. Raises MetricsisAuthError (key refused),
        MetricsisPlanLimitError (plan or rate limit) or MetricsisRetryableError
        (not reachable, or out of time); nothing is lost by the exception: what
        was not sent stays queued."""
        deadline = None if timeout is None else self._monotonic() + timeout
        self._warn_after_fork()
        try:
            if not self._acquire_flush(deadline):
                raise MetricsisRetryableError(ErrorInfo(
                    "SDK_FLUSH_BUSY", "Another flush is still running; try again."))
            try:
                if self._state == "closed":
                    return FlushResult(pending=self._pending())
                result = self._drain(deadline, explicit=True)
            except Exception:  # noqa: BLE001 - callers handle the SDK's own errors
                self._count("internal_errors")
                self._throttled("flush-internal", logging.ERROR,
                                "metricsis: an internal error stopped a flush; the events are kept")
                raise MetricsisRetryableError(ErrorInfo(
                    "SDK_INTERNAL", "An internal error stopped the flush; the events are kept.")) from None
            finally:
                self._flush_lock.release()
            self._raise_for_state(result)
            return result
        finally:
            # Without a background thread nothing else would ever ask.
            if not self._background:
                self._poll_units()

    def _acquire_flush(self, deadline: Optional[float]) -> bool:
        if deadline is None:
            return self._flush_lock.acquire()
        return self._flush_lock.acquire(timeout=max(0.0, deadline - self._monotonic()))

    def close(self, timeout: Optional[float] = None) -> None:
        """Stops the background thread, makes one bounded attempt to send, and
        writes what is left to the disk queue (when there is one) so the next
        start sends it. A request still under way when the time is up is not
        waited for: its events are written to the disk queue too, and the
        platform drops the ones it already has by their ids. Never raises, and
        is safe to call twice."""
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
        left = 0
        if self._acquire_flush(deadline):
            try:
                if budget > 0:
                    self._drain(deadline, explicit=False, last=True)
            except Exception:  # noqa: BLE001 - closing must always finish
                self._count("internal_errors")
            finally:
                kept = self._spill_all()
                self._flush_lock.release()
        else:
            kept, left = self._take_over()
        left += len(self._buffer)
        if kept:
            self._log.info("metricsis: closed; %d event(s) written to the disk queue for the next start", kept)
        if left:
            self._log.warning("metricsis: closed with %d event(s) undelivered and %s", left,
                              "no disk queue" if self._queue is None else "not written to the disk queue")
        for part in (self._mqtt, self._queue):
            try:
                if part is not None:
                    part.close()
            except Exception:  # noqa: BLE001 - closing must always finish
                self._count("internal_errors")
        self._state = "closed"
        _LIVE.discard(self)

    def _take_over(self) -> Tuple[int, int]:
        """For close(), when a flush did not give the lock back in time: from
        here on that flush changes nothing, and what it had taken from memory is
        written to disk with the rest. Returns (written, not written)."""
        with self._hand_lock:
            self._abandoned = True
            taken, self._taken = self._taken, []
        kept = 0
        if taken and self._queue is not None:
            try:
                self._spill(taken)
                kept, taken = len(taken), []
            except Exception as err:  # noqa: BLE001 - closing must always finish
                self._storage_failed(err)
        return kept + self._spill_all(force=True), len(taken)

    # ------------------------------------------------------------------ track

    def _track(self, event_type: object, device_id: object, payload: object,
               event_time: object) -> Optional[str]:
        if not self._accepting:
            self._count("dropped_closed")
            return None
        self._warn_after_fork()
        try:
            check_identity(event_type, device_id)
            if self._mqtt is not None:
                try:
                    self._mqtt.check_device(device_id)  # type: ignore[arg-type]
                except TopicError as err:
                    raise EventValidationError("device_id", "invalid_format", err.message) from None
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
                # One session event per process, first in the sequence.
                self._session_pending = False
                dropped += self._append_locked(contract.SESSION_EVENT_TYPE, self._device,
                                               self._time(), self._session_payload())[1]
            event_id, more = self._append_locked(event_type, device_id, moment, raw)  # type: ignore[arg-type]
            dropped += more
            started = self._ensure_thread_locked()
        self._count("tracked")
        if dropped:
            self._count("dropped_overflow", dropped)
            self._throttled("overflow", logging.WARNING,
                            "metricsis: the memory buffer is full, the oldest events are being dropped")
        if not started:
            self._thread_refused()
        if len(self._buffer) >= self._flush_size:
            self._wake.set()
        return event_id

    def _session_payload(self) -> bytes:
        system: Dict[str, object] = {"system": platform.system(), "release": platform.release(),
                                     "machine": platform.machine()}
        board = _board_model()
        if board:
            system["board"] = board
        return encode_payload({
            "sdk": {"name": SDK_NAME, "version": __version__},
            "runtime": {"language": "python", "version": platform.python_version()},
            "platform": system,
            "transport": "mqtt" if self._mqtt is not None else "http",
            "queued_at_start": self._queued_at_start,
        })

    def _append_locked(self, event_type: str, device_id: str, moment: float,
                       raw: bytes) -> Tuple[str, int]:
        event_id = self._ulid.new()
        stamped = stamp_payload(raw, self._seq, self._boot_id)
        self._seq += 1
        return event_id, self._buffer.append(BufferedEvent(event_id, event_type, device_id, moment, stamped))

    def _reject_at_track(self, event_type: object, device_id: object, err: EventValidationError) -> None:
        self._count("rejected")
        self._throttled("track-invalid", logging.WARNING,
                        "metricsis: an event was refused at track(): %s (%s)", err.field, err.reason)
        hook = self._on_rejected
        if hook is not None:
            self._call_hook("on_rejected", hook, RejectedEvent(None, str(event_type)[:100], str(device_id)[:255]),
                            ErrorInfo("SDK_VALIDATION_FAILED", "%s: %s" % (err.field, err.message)))

    # ------------------------------------------------------------------ thread

    def _ensure_thread_locked(self) -> bool:
        """False when the thread is needed and the system would not start one (a
        limit on threads or memory). It is remembered only once it runs, so the
        next track() tries again and close() never joins one that did not start."""
        if not self._background or self._closing.is_set():
            return True
        if self._thread is not None and self._thread.is_alive():
            return True
        thread = threading.Thread(target=self._run, name="metricsis-pi-flush", daemon=True)
        try:
            thread.start()
        except (RuntimeError, MemoryError):
            return False
        self._thread = thread
        return True

    def _thread_refused(self) -> None:
        self._count("internal_errors")
        self._throttled("thread-start", logging.ERROR,
                        "metricsis: the background thread could not be started; events are kept in memory "
                        "and the next track() tries again")

    def _run(self) -> None:
        while not self._closing.is_set():
            # Every flush_interval, or at once when a full batch is buffered
            # (track() sets the event), or when a pause or backoff ends.
            wait = self._flush_interval
            if self._resume_at:
                wait = min(wait, self._resume_at - self._monotonic())
            if self._units is not None:
                wait = min(wait, self._units.due_in())
            self._wake.wait(max(0.05, wait))
            self._wake.clear()
            if self._closing.is_set():
                return
            try:
                with self._flush_lock:
                    if self._closing.is_set():
                        return
                    if self._sendable():
                        self._drain(None, explicit=False)
                    else:
                        # Blocked (paused, halted, backing off): keep memory small and
                        # the events safe from a power cut.
                        self._spill_all()
            except Exception:  # noqa: BLE001 - the thread must survive anything
                self._count("internal_errors")
                self._throttled("thread", logging.ERROR, "metricsis: the background flush hit an internal error")
            # After the flush: delivery comes first, the notice is a courtesy.
            self._poll_units()

    def _poll_units(self) -> None:
        """Asks which accepted events created a unit. Never raises and never waits
        for more than one request timeout."""
        if self._units is not None and not self._closing.is_set():
            self._units.poll()

    # ------------------------------------------------------------------ send

    def _sendable(self) -> bool:
        if self._state == "halted":
            return False
        if self._resume_at and self._monotonic() < self._resume_at:
            return False
        return True

    def _drain(self, deadline: Optional[float], explicit: bool, last: bool = False) -> FlushResult:
        """Sends the disk queue (oldest first), then memory, until both are
        empty, a send fails, the state blocks, the client starts closing or the
        deadline passes, which also cuts a request under way. ``last`` is
        close()'s own attempt. Holds the flush lock."""
        result = FlushResult()
        # A caller's flush() and close()'s last attempt do not wait out a backoff
        # (the link may be back), but they do respect a pause the platform asked for.
        backing_off = self._failures > 0 and self._state == "running"
        if not self._sendable() and not ((explicit or last) and backing_off):
            result.pending = self._pending()
            return result
        if self._state in ("paused_rate", "paused_plan"):
            # The wait is over: probe. The refusal stays "surfaced" until
            # something is delivered, so a refused probe is not logged again.
            self._state = "running"
        left = None if deadline is None else (lambda: deadline - self._monotonic())
        self._maybe_check_clock(left)
        readable = True
        while left is None or left() > 0:
            if self._closing.is_set() and not last:
                # Checked per batch: a long queue must not hold close().
                break
            from_disk = readable and self._queue is not None and len(self._queue) > 0
            if from_disk:
                try:
                    events, offset = self._queue.peek(self._max_send, contract.MAX_BATCH_BYTES)  # type: ignore[union-attr]
                except (OSError, ValueError) as err:
                    # A card that cannot be read must not stop the new events.
                    self._storage_failed(err)
                    readable = False
                    continue
                if not events:
                    if len(self._queue) > 0:  # type: ignore[arg-type]
                        break  # nothing readable yet; never spin
                    continue
            else:
                if len(self._buffer) == 0:
                    break
                events = self._take(self._max_send)
                offset = -1
                if not events:
                    break
            try:
                outcome = self._send(events, left, last)
                applied = self._apply(outcome, events, from_disk, offset, result)
            except BaseException:  # a KeyboardInterrupt in the caller's flush() too
                if not from_disk:
                    self._put_back(events)
                raise
            self._settle()
            if outcome.state != "running" or outcome.retry or not applied:
                # Blocked, failed, or the platform asked for some events again
                # (QUEUE_FULL): they wait for the next cycle, not this loop.
                break
        result.pending = self._pending()
        return result

    def _take(self, limit: int, force: bool = False) -> List[BufferedEvent]:
        """Events out of memory, noted as taken until ``_settle`` or ``_put_back``,
        so that close() can save them when this flush does not come back in time.
        After that only close() itself (``force``) takes any."""
        with self._hand_lock:
            if self._abandoned:
                return self._buffer.take(limit, contract.MAX_BATCH_BYTES) if force else []
            self._taken = self._buffer.take(limit, contract.MAX_BATCH_BYTES)
            return self._taken

    def _settle(self) -> None:
        with self._hand_lock:
            self._taken = []

    def _put_back(self, events: List[BufferedEvent], force: bool = False) -> None:
        with self._hand_lock:
            if self._abandoned and not force:
                return  # close() has saved them
            self._taken = []
            dropped = self._buffer.push_front(events)
        if dropped:
            self._count("dropped_overflow", dropped)

    def _storage_failed(self, err: BaseException) -> None:
        """The disk queue could not be read or written: a full or failing card."""
        if self._abandoned and not isinstance(err, OSError):
            return  # close() closed the queue under a flush it did not wait for
        self._count("internal_errors")
        self._throttled("queue-error", logging.ERROR,
                        "metricsis: the disk queue could not be read or written (%s); events that are not on "
                        "disk yet are kept in memory", getattr(err, "strerror", None) or type(err).__name__)

    def _send(self, events: List[BufferedEvent], left: Optional[Callable[[], float]], last: bool) -> SendOutcome:
        offset = self._clock.applied_seconds()
        try:
            if self._mqtt is not None:
                return self._mqtt.send(events, offset, left, last)
            return self._http.send(events, offset, left)
        except Exception:  # noqa: BLE001 - nothing may take the events with it
            self._count("internal_errors")
            self._throttled("send-internal", logging.ERROR,
                            "metricsis: an internal error stopped a send; the events are kept and retried")
            return all_retry(len(events), error=ErrorInfo("SDK_INTERNAL", "An internal error stopped the send."))

    def _apply(self, outcome: SendOutcome, events: List[BufferedEvent], from_disk: bool, offset: int,
               result: FlushResult) -> bool:
        """Books the outcome. False when the disk queue could not follow it."""
        if self._abandoned:
            # close() is over and has saved the events; an id the platform
            # already has is dropped there when the next start sends them.
            return False
        applied = True
        delivered, dropped = len(outcome.delivered), len(outcome.dropped)
        self._count("delivered", delivered)
        self._count("duplicates", outcome.duplicates)
        result.delivered += delivered
        result.duplicates += outcome.duplicates
        result.rejected += dropped
        if from_disk:
            self._count("replayed", delivered)
        if self._units is not None and outcome.delivered:
            # Duplicates cannot be told apart from new events here, so they are included.
            self._units.note_accepted([events[i].event_id for i in outcome.delivered])
        for index, code, message in outcome.dropped:
            self._count("rejected")
            event = events[index]
            self._throttled("dropped", logging.WARNING, "metricsis: the platform refused an event: %s", code)
            hook = self._on_rejected
            if hook is not None:
                self._call_hook("on_rejected", hook, RejectedEvent(event.event_id, event.event_type, event.device_id),
                                ErrorInfo(code, message))
        if outcome.usage_warning:
            self._usage_warning(outcome.usage_warning)
        retry = [events[i] for i in outcome.retry]
        if from_disk:
            try:
                if retry and (delivered or dropped):
                    # Some went through: put the rest at the end of the queue and
                    # move past the batch, so delivered events are not sent again.
                    self._queue.append(retry)  # type: ignore[union-attr]
                    self._queue.commit(offset)  # type: ignore[union-attr]
                elif not retry:
                    self._queue.commit(offset)  # type: ignore[union-attr]
            except (OSError, ValueError) as err:
                # Still on disk: sent again later, and stored once by their ids.
                self._storage_failed(err)
                applied = False
        elif retry:
            if self._queue is not None:
                try:
                    self._spill(retry)
                except (OSError, ValueError) as err:
                    self._storage_failed(err)
                    self._put_back(retry)
                    applied = False
            else:
                self._put_back(retry)
        if outcome.state != "running":
            self._block(outcome)
        elif retry and not delivered and not dropped:
            self._failed(outcome.error)
        else:
            self._failures = 0
            self._resume_at = 0.0
            self._set_state("running", None)
        return applied

    def _failed(self, error: Optional[ErrorInfo]) -> None:
        self._failures += 1
        self._count("failed_attempts")
        step = min(contract.BACKOFF_SECONDS[0] * (2 ** (self._failures - 1)), _MAX_RETRY_WAIT)
        self._resume_at = self._monotonic() + step * (contract.JITTER_LOW
                                                      + (contract.JITTER_HIGH - contract.JITTER_LOW) * self._random())
        reconnect = self._mqtt.retry_at() if self._mqtt is not None else None
        if reconnect is not None:
            # Not connected: the transport's reconnect delay is the only one.
            self._resume_at = reconnect
        if error is not None:
            self._last_error = error
            self._throttled("send-failed", logging.WARNING,
                            "metricsis: sending failed (%s); events are kept and retried", error.code)

    def _block(self, outcome: SendOutcome) -> None:
        error = outcome.error
        now = self._monotonic()
        if outcome.state == "paused_rate":
            wait = outcome.retry_after if outcome.retry_after is not None else contract.RATE_LIMIT_FALLBACK_SECONDS
            self._resume_at = now + min(max(wait, 0.0), contract.RETRY_AFTER_MAX_SECONDS)
        elif outcome.state == "paused_plan":
            self._resume_at = now + contract.PLAN_PROBE_SECONDS
        else:
            self._resume_at = 0.0
        self._set_state(outcome.state, error)

    def _set_state(self, state: str, error: Optional[ErrorInfo]) -> None:
        if self._state == "closed":
            return
        self._state = state
        if error is None:
            if state == "running":
                self._surfaced = None
            return
        self._last_error = error
        marker = (state, error.code)
        if marker != self._surfaced:
            # Each terminal state is reported once, not once per attempt.
            self._surfaced = marker
            level = logging.ERROR if state == "halted" else logging.WARNING
            self._log.log(level, "metricsis: %s: %s (%s, request_id=%s)", state, error.code,
                          error.message, error.request_id)

    def _maybe_check_clock(self, left: Optional[Callable[[], float]] = None) -> None:
        if not self._clock_check or self._closing.is_set() or self._pending() == 0:
            return
        if not self._clock.check_due(self._monotonic()):
            return
        timeout = None if left is None else left()
        if timeout is not None and timeout <= 0:
            return
        try:
            skew_ms, _error = self._http.server_skew_ms(self._time, timeout)
        except Exception:  # noqa: BLE001 - a custom poster may raise anything
            skew_ms = None
        if skew_ms is None:
            # Unreachable, rate limited, an older server or an answer that cannot
            # be trusted: ask again in a few minutes, not per batch. Nothing is
            # held back and nothing is logged (unknown is not wrong).
            self._clock.check_failed(self._monotonic())
            return
        self._clock.record_check(skew_ms, self._monotonic())
        if is_too_far(skew_ms):
            hint = zone_hint(skew_ms)
            # One warning per check, holding only what the SDK computed: no URL,
            # key or server text.
            self._log.warning(
                "metricsis: this device's clock%s is %s %s the platform's. Check the device's %s "
                "(timedatectl status). Event times are corrected by that amount",
                " or its time zone" if hint else "", describe_amount(skew_ms),
                "behind" if skew_ms > 0 else "ahead of",
                "date, time and time zone" if hint else "date and time")

    def _spill(self, events: List[BufferedEvent]) -> None:
        if self._queue is None or not events:
            return
        oversize_before = self._queue.dropped_oversize
        dropped = self._queue.append(events)
        oversize = self._queue.dropped_oversize - oversize_before
        self._count("spilled", len(events) - oversize)
        if oversize:
            # Only that event is lost: the queue keeps everything else.
            self._throttled("queue-oversize", logging.WARNING,
                            "metricsis: %d event(s) larger than queue_max_bytes on their own were not written "
                            "to the disk queue and are dropped (dropped_oversize)", oversize)
        if dropped:
            self._throttled("queue-full", logging.WARNING,
                            "metricsis: the disk queue reached its size limit; the oldest events were dropped")

    def _spill_all(self, force: bool = False) -> int:
        """Writes memory to the disk queue; returns how many events. A write that
        fails leaves the rest in memory."""
        if self._queue is None:
            return 0
        total = 0
        while len(self._buffer):
            batch = self._take(contract.MAX_BATCH_EVENTS, force)
            if not batch:
                break
            try:
                self._spill(batch)
            except Exception as err:  # noqa: BLE001 - the events matter more than the reason
                self._storage_failed(err)
                self._put_back(batch, force)
                break
            self._settle()
            total += len(batch)
        return total

    def _pending(self) -> int:
        return len(self._buffer) + (len(self._queue) if self._queue is not None else 0)

    def _raise_for_state(self, result: FlushResult) -> None:
        error = self._last_error or ErrorInfo("SDK_UNDELIVERED", "Some events could not be sent.")
        if self._state == "halted":
            raise MetricsisAuthError(error)
        if self._state in ("paused_plan", "paused_rate"):
            raise MetricsisPlanLimitError(error)
        if result.pending:
            raise MetricsisRetryableError(error)

    # ------------------------------------------------------------------ util

    def _usage_warning(self, text: str) -> None:
        now = self._monotonic()
        last = self._last_warning
        if last is not None and last[0] == text and now - last[1] < contract.USAGE_WARNING_REPEAT_SECONDS:
            return
        self._last_warning = (text, now)
        self._log.info("metricsis: usage warning: %s", text)
        hook = self._on_usage_warning
        if hook is not None:
            self._call_hook("on_usage_warning", hook, text)

    def _call_hook(self, name: str, hook: Callable[..., None], *args: object) -> None:
        try:
            hook(*args)
        except Exception:  # noqa: BLE001 - a caller's hook must not break delivery
            self._throttled("hook-" + name, logging.ERROR, "metricsis: the %s hook raised", name)

    def _count(self, name: str, amount: int = 1) -> None:
        if amount:
            with self._stats_lock:
                self._stats[name] += amount

    def _throttled(self, key: str, level: int, message: str, *args: object) -> None:
        now = self._monotonic()
        if now - self._throttle.get(key, -_THROTTLE_SECONDS) < _THROTTLE_SECONDS:
            return
        self._throttle[key] = now
        self._log.log(level, message, *args)

    def _warn_after_fork(self) -> None:
        if self._queue_left_at_fork:
            self._queue_left_at_fork = False
            self._log.warning("metricsis: this process was forked from the one that owns the disk queue, so its "
                              "own events are kept in memory only. Create a client with its own queue_dir here "
                              "to keep them on disk")

    def _after_fork_in_child(self) -> None:
        """A forked child owns no thread and may inherit locks held by threads
        that do not exist there. It starts clean, as in the Python SDK: new
        locks, a new boot id and id factory, an empty buffer (the parent still
        holds and sends its own events). The disk queue and the MQTT connection
        are the parent's: the child leaves the first alone, keeping its events
        in memory, and opens a connection of its own."""
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._hand_lock = threading.Lock()
        self._taken = []
        self._abandoned = False
        self._buffer.reset_lock()
        self._buffer.clear()
        self._ulid = UlidFactory()
        self._clock.reset_lock()
        self._wake = threading.Event()
        self._closing = threading.Event()
        self._thread = None
        if self._units is not None:
            self._units.reset_after_fork()
        if self._mqtt is not None:
            self._mqtt.reset_after_fork()
        if self._queue is not None:
            self._queue.abandon_after_fork()
            self._queue = None
            self._queue_left_at_fork = True  # said once, if the child uses the client
        self._queued_at_start = 0
        self._seq = 0
        self._boot_id = secrets.token_hex(16)
        self._session_pending = self._session_enabled


def _close_all() -> None:
    for client in list(_LIVE):
        try:
            client.close()
        except Exception:  # noqa: BLE001 - interpreter exit
            pass


def _after_fork_in_child() -> None:
    for client in list(_LIVE):
        client._after_fork_in_child()


atexit.register(_close_all)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)
