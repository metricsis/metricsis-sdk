"""Building and checking one event before it enters the buffer.

Every rule here mirrors a rule the server enforces, so a malformed event is refused at
``track()`` with a field name instead of coming back as a per-event 400. The
checks are stricter than the server where leniency would hide a mistake.
"""

from __future__ import annotations

import json
import re
from collections import abc
from datetime import datetime, timezone
from typing import Mapping, Optional

from . import contract

_EVENT_TYPE = re.compile(contract.EVENT_TYPE_REGEX)
_EVENT_ID = re.compile(contract.EVENT_ID_REGEX)
# A JSON "\u0000" escape that is not itself escaped by a preceding backslash.
# The server refuses a NUL in any string or key (nul_character), so the SDK does
# too. Checking the encoded text covers keys and nested values in one pass.
_NUL_ESCAPE = re.compile(r"(?<!\\)(?:\\\\)*\\u0000")


class EventValidationError(Exception):
    """An event the SDK will not accept. ``field`` and ``reason`` use the same
    words as the server's field errors."""

    def __init__(self, field: str, reason: str, message: str) -> None:
        super().__init__(message)
        self.field = field
        self.reason = reason
        self.message = message


class BufferedEvent:
    """One event held in the buffer. ``time`` is the device clock when the event
    happened; the learned offset is applied only when the event is sent, so an
    event buffered before the offset was known is still corrected."""

    __slots__ = ("event_id", "event_type", "device_id", "time", "device_json", "payload_json", "size")

    def __init__(self, event_id: str, event_type: str, device_id: str, time: float,
                 payload_json: bytes) -> None:
        self.event_id = event_id
        self.event_type = event_type
        self.device_id = device_id
        self.time = time
        self.payload_json = payload_json
        self.device_json = json.dumps(device_id, ensure_ascii=False).encode("utf-8")
        # The serialized form never changes length: the time string is fixed width.
        self.size = len(self.to_json(0.0))

    def to_json(self, offset_seconds: float) -> bytes:
        return b"".join((
            b'{"event_id":"', self.event_id.encode("ascii"),
            b'","event_type":"', self.event_type.encode("ascii"),
            b'","device_id":', self.device_json,
            b',"event_time":"', format_time(self.time + offset_seconds).encode("ascii"),
            b'","payload":', self.payload_json,
            b"}",
        ))


def format_time(epoch_seconds: float) -> str:
    """RFC 3339 in UTC with microseconds, fixed width."""
    moment = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# Room kept for the two reserved keys the SDK appends to every payload
# (`,"_seq":<20 digits>,"_boot_id":"<32 hex>"` is 71 bytes at most).
STAMP_RESERVE = 96


def encode_payload(payload: Optional[Mapping[str, object]]) -> bytes:
    """Serializes the caller's payload without changing its structure (it is
    never flattened). The reserved keys are dropped from it: the SDK owns them.

    Raises EventValidationError for anything the server would refuse: not an
    object, not JSON, a NaN, a NUL, or more than the payload ceiling.
    """
    if payload is None:
        payload = {}
    if not isinstance(payload, abc.Mapping):
        raise EventValidationError("payload", "invalid_type", "payload must be a JSON object")
    try:
        body = {k: v for k, v in payload.items() if k not in contract.RESERVED_PAYLOAD_KEYS}
        text = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        raw = text.encode("utf-8")
    except (TypeError, ValueError, RecursionError, UnicodeEncodeError):
        raise EventValidationError("payload", "invalid_json", "payload must be valid JSON") from None
    if _NUL_ESCAPE.search(text):
        raise EventValidationError("payload", "nul_character", "payload must not contain a NUL character")
    if len(raw) + STAMP_RESERVE > contract.MAX_PAYLOAD_BYTES:
        raise EventValidationError("payload", "too_large", "payload must be at most 1MB")
    return raw


def stamp_payload(raw: bytes, seq: int, boot_id: str) -> bytes:
    """Appends the SDK's sequence number and boot id to an encoded payload.

    Phase 10 reads them to find lost events (a gap in ``_seq``) and restarts (a
    new ``_boot_id``). They go in as the last two keys, so the caller's own
    structure is untouched.
    """
    suffix = b'"_seq":%d,"_boot_id":"%s"}' % (seq, boot_id.encode("ascii"))
    if raw == b"{}":
        return b"{" + suffix
    return raw[:-1] + b"," + suffix


def check_identity(event_type: object, device_id: object) -> None:
    if not isinstance(event_type, str) or not event_type.strip():
        raise EventValidationError("event_type", "required", "event_type is required")
    if not _EVENT_TYPE.fullmatch(event_type):
        if len(event_type) > 100:
            raise EventValidationError("event_type", "too_long", "event_type must be at most 100 characters")
        raise EventValidationError(
            "event_type", "invalid_format",
            "event_type must contain only alphanumeric, underscore, hyphen, or dot characters")
    if not isinstance(device_id, str) or not device_id.strip():
        raise EventValidationError("device_id", "required", "device_id is required")
    try:
        device_bytes = device_id.encode("utf-8")
    except UnicodeEncodeError:
        raise EventValidationError("device_id", "invalid_format", "device_id must be valid text") from None
    if len(device_bytes) > contract.DEVICE_ID_MAX_BYTES:
        raise EventValidationError("device_id", "too_long", "device_id must be at most 255 characters")
    if "\x00" in device_id:
        raise EventValidationError("device_id", "nul_character", "device_id must not contain a NUL character")


def check_event_time(event_time: object, now: float) -> float:
    """Returns the event time as epoch seconds, or ``now`` when none is given."""
    if event_time is None:
        return now
    if not isinstance(event_time, datetime):
        raise EventValidationError("event_time", "invalid_type", "event_time must be a datetime")
    if event_time.tzinfo is None or event_time.utcoffset() is None:
        raise EventValidationError(
            "event_time", "naive_datetime", "event_time must carry a timezone (use a UTC datetime)")
    try:
        seconds = event_time.timestamp()
    except (OverflowError, OSError, ValueError):
        raise EventValidationError("event_time", "invalid_format", "event_time is out of range") from None
    if seconds > now + contract.MAX_FUTURE_SECONDS:
        raise EventValidationError(
            "event_time", "too_far_future", "event_time must not be more than 24 hours in the future")
    if seconds < now - contract.MAX_PAST_SECONDS:
        raise EventValidationError(
            "event_time", "too_far_past", "event_time must not be more than 365 days in the past")
    return seconds


def is_event_id(value: str) -> bool:
    return _EVENT_ID.fullmatch(value) is not None
