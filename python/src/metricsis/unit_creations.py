"""The unit creation notice.

When an event the SDK sent is accepted (202) and its identifier names no unit,
the platform creates the unit later, in a worker, so the 202 cannot say so. The
sender asks ``GET /v1/key/unit-creations?event_id=A&event_id=B`` a little later
and the SDK logs one info line per unit that was created.

The first half of this module is pure (query string, answer reading). The second
is a small watcher that decides when to ask. It never raises, never changes the
client's state and never touches the event buffer: a failed round is simply
forgotten, because the notice is a courtesy and not part of delivery.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Callable, Deque, Dict, List, Optional, Sequence, Tuple

from . import contract

# The answer of a key the platform refuses for good (or a server that has no such
# route): asking again would only repeat the refusal.
_STOP_STATUSES = frozenset((401, 403, 404, 405))
# C0, DEL and C1 (U+0080 to U+009F): an 8-bit terminal acts on U+009B as on ESC [.
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_EVENT_ID = re.compile(contract.EVENT_ID_REGEX)
# How many unit ids and event ids are remembered to announce and ask once.
_MEMORY = 10_000


@dataclass(frozen=True)
class UnitRow:
    event_id: str
    unique_id: str
    unit_id: str


@dataclass(frozen=True)
class UnitAnswer:
    """What one request taught. ``stop`` means never ask again; ``rows`` are the
    kept rows in the answer's order, one per unit; ``answered`` the asked event
    ids that appear in a kept row."""

    stop: bool
    rows: Tuple[UnitRow, ...]
    answered: Tuple[str, ...]


def build_query(event_ids: Sequence[str]) -> str:
    """The query string (no question mark): one ``event_id`` per id. Only ids of the
    contract's shape are sent, so nothing else can reach the URL."""
    return "&".join("event_id=" + value for value in event_ids if _EVENT_ID.fullmatch(value) is not None)


def clean_unique_id(value: object) -> str:
    """The sender's own identifier made safe to print: control characters become
    spaces (a scanned code can carry an escape sequence), the text is trimmed and
    cut. Empty when the value is not a usable string."""
    if not isinstance(value, str):
        return ""
    # A lone surrogate from a hostile body would break a log handler's encoding.
    text = value.encode("utf-8", "replace").decode("utf-8")
    text = _CONTROL.sub(" ", text).strip()
    return text[:contract.UNIT_CREATION_TEXT_MAX_CHARS]


def read_answer(status: int, body: object, asked: Sequence[str]) -> UnitAnswer:
    """Reads one answer. ``body`` is the decoded JSON. Anything but a 200 whose
    ``data`` is an array yields no rows; only 401, 403, 404 and 405 stop."""
    if status in _STOP_STATUSES:
        return UnitAnswer(True, (), ())
    if status != 200 or not isinstance(body, dict):
        return UnitAnswer(False, (), ())
    data = body.get("data")
    if not isinstance(data, list):
        return UnitAnswer(False, (), ())
    asked_set = frozenset(asked)
    rows: List[UnitRow] = []
    units = set()
    answered = set()
    for item in data:
        if not isinstance(item, dict):
            continue
        event_id = item.get("event_id")
        unit_id = item.get("unit_id")
        if not isinstance(event_id, str) or event_id not in asked_set:
            continue
        if not isinstance(unit_id, str) or unit_id == "" or unit_id in units:
            continue
        unique_id = clean_unique_id(item.get("unique_id"))
        if unique_id == "":
            continue
        units.add(unit_id)
        answered.add(event_id)
        rows.append(UnitRow(event_id, unique_id, unit_id))
    return UnitAnswer(False, tuple(rows), tuple(value for value in asked if value in answered))


def notice_line(row: UnitRow) -> str:
    return ("metricsis: You sent %s. It did not exist, so it was created (event_id=%s)"
            % (row.unique_id, row.event_id))


class _Remembered:
    """A set that forgets its oldest member beyond ``limit``."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._items: "OrderedDict[str, None]" = OrderedDict()

    def add(self, value: str) -> bool:
        """True when the value was new."""
        if value in self._items:
            return False
        self._items[value] = None
        while len(self._items) > self._limit:
            self._items.popitem(last=False)
        return True


class UnitCreationWatcher:
    """Collects accepted event ids and asks about them once, later.

    ``poll()`` does the asking when something is due and is safe to call often;
    ``due_in()`` says how long until it would. Both read time from ``monotonic``,
    the client's injectable clock, so tests move it by hand. The API key goes only
    into the request header: never into the URL, a log line or an exception.
    """

    def __init__(self, base: str, transport: object, key: Callable[[], str], log: logging.Logger,
                 monotonic: Callable[[], float], timeout: float) -> None:
        self._url = base + contract.PATH_UNIT_CREATIONS
        self._transport = transport
        self._key = key
        self._log = log
        self._monotonic = monotonic
        self._timeout = timeout
        self._lock = threading.Lock()
        self._request_lock = threading.Lock()
        self._pending: Deque[Tuple[str, float]] = deque()
        self._known = _Remembered(_MEMORY)
        self._announced = _Remembered(_MEMORY)
        self._last_request: Optional[float] = None
        self._stopped = False
        self._closed = False

    def _can_get(self) -> bool:
        return callable(getattr(self._transport, "get", None))

    def note_accepted(self, event_ids: Sequence[str]) -> None:
        """Remembers event ids the platform accepted, to ask about them later."""
        if not self._can_get():
            return
        now = self._monotonic()
        with self._lock:
            if self._stopped or self._closed:
                return
            for value in event_ids:
                if _EVENT_ID.fullmatch(value) is None or not self._known.add(value):
                    continue
                self._pending.append((value, now))
                if len(self._pending) > contract.UNIT_CREATION_MAX_PENDING:
                    self._pending.popleft()

    def due_in(self) -> float:
        """Seconds until a request is due, ``inf`` when none ever will be."""
        with self._lock:
            if self._stopped or self._closed or not self._pending:
                return float("inf")
            ready = self._pending[0][1] + contract.UNIT_CREATION_DELAY_SECONDS
            if self._last_request is not None:
                ready = max(ready, self._last_request + contract.UNIT_CREATION_MIN_GAP_SECONDS)
            return max(0.0, ready - self._monotonic())

    def poll(self) -> None:
        """Asks about the ids that are due, if the gap since the last request allows.
        One try: whatever happens, those ids are not asked about again."""
        if not self._request_lock.acquire(blocking=False):
            return
        try:
            asked = self._take_due()
            if asked:
                self._ask(asked)
        except Exception:  # noqa: BLE001 - a courtesy request must never reach the caller
            pass
        finally:
            self._request_lock.release()

    def close(self) -> None:
        """No request is made after this returns, and the ids are forgotten."""
        with self._lock:
            self._closed = True
            self._pending.clear()

    def reset_after_fork(self) -> None:
        """A forked child asks about nothing it did not send itself."""
        self._lock = threading.Lock()
        self._request_lock = threading.Lock()
        self._pending.clear()
        self._last_request = None

    def _take_due(self) -> List[str]:
        if not self._can_get():
            return []
        with self._lock:
            if self._stopped or self._closed or not self._pending:
                return []
            now = self._monotonic()
            if self._last_request is not None and now - self._last_request < contract.UNIT_CREATION_MIN_GAP_SECONDS:
                return []
            taken: List[str] = []
            while (self._pending and len(taken) < contract.UNIT_CREATION_MAX_IDS
                   and now - self._pending[0][1] >= contract.UNIT_CREATION_DELAY_SECONDS):
                taken.append(self._pending.popleft()[0])
            if taken:
                self._last_request = now
            return taken

    def _ask(self, asked: List[str]) -> None:
        getter = getattr(self._transport, "get")
        headers: Dict[str, str] = {"Accept": "application/json", contract.KEY_HEADER: self._key()}
        try:
            response = getter(self._url + "?" + build_query(asked), headers, self._timeout)
        except Exception:  # noqa: BLE001 - a custom transport may raise anything
            return
        with self._lock:
            if self._closed:
                return
        status = getattr(response, "status", None)
        body = self._decode(getattr(response, "body", None))
        answer = read_answer(status if isinstance(status, int) else 0, body, asked)
        if answer.stop:
            with self._lock:
                self._stopped = True
                self._pending.clear()
            return
        for row in answer.rows:
            with self._lock:
                fresh = not self._closed and self._announced.add(row.unit_id)
            if fresh:
                # One line per unit: the sender asked for no more than this.
                self._log.info("%s", notice_line(row))

    @staticmethod
    def _decode(raw: object) -> object:
        if not isinstance(raw, (bytes, bytearray)) or len(raw) > contract.MAX_RESPONSE_BYTES:
            return None
        try:
            return json.loads(bytes(raw).decode("utf-8"))
        except (ValueError, RecursionError):
            return None
