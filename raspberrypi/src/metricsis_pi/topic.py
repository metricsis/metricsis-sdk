"""The MQTT topic and the bytes published on it.

The platform drops a message it cannot place without telling the device
(the MQTT contract): a malformed topic, a tenant segment that is not a
canonical number, a project segment that is not a UUID. The broker's
authorizer goes further and disconnects a client that publishes outside its
grant. So everything that can be checked on the device is checked here, before
a connection is made, and a mistake is an exception the integrator sees instead
of a message that disappears. What cannot be checked here is whether the tenant
and project are the API key's own: the broker shows that only by closing the
connection under a publish, and the transport names it after three such
closes (``SDK_MQTT_TOPIC_REFUSED``, ``mqtt.py``).
"""

from __future__ import annotations

import uuid
from typing import Tuple

from metricsis.event import format_time

TOPIC_PREFIX = "metricsis"
TOPIC_SUFFIX = "events"

# The broker's tenant ids are whole numbers from 1; the
# subscriber reads the segment as a uint32 in canonical decimal.
_MAX_TENANT = 4294967295
# The HTTP API's device_id limit; the topic carries the same value.
DEVICE_ID_MAX_BYTES = 255
# Characters a topic segment cannot carry: the separator, the two wildcards
# (a publish naming them is refused by the broker) and NUL.
_FORBIDDEN = ("/", "+", "#", "\x00")


class TopicError(ValueError):
    """A tenant, project or device id the platform would drop. ``field`` names
    which one."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field
        self.message = message


def check_tenant_id(value: object) -> str:
    """Returns the tenant id as the canonical decimal the subscriber accepts.

    An int, or a string of digits without a sign, a leading zero or spaces:
    "011" and "11abc" are refused by both the broker and the
    subscriber.
    """
    if isinstance(value, bool):
        raise TopicError("tenant_id", "tenant_id must be a whole number above zero")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str) and value.isascii() and value.isdigit() and not value.startswith("0"):
        number = int(value)
    else:
        raise TopicError("tenant_id", "tenant_id must be a whole number above zero, written without "
                                      "leading zeros (the number in the console's Settings page)")
    if not 1 <= number <= _MAX_TENANT:
        raise TopicError("tenant_id", "tenant_id must be a whole number above zero")
    return str(number)


def check_project_id(value: object) -> str:
    """Returns the project id in the canonical lower-case form.

    The subscriber writes the canonical form, so a project published under two
    spellings would still be one project; the SDK sends the canonical one so the
    broker's grant check and the stored rows agree with what the console shows.
    """
    if not isinstance(value, str) or len(value) != 36:
        raise TopicError("project_id", "project_id must be the project's UUID "
                                       "(36 characters, as shown in the console)")
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        raise TopicError("project_id", "project_id must be the project's UUID") from None
    if str(parsed) != value.lower():
        raise TopicError("project_id", "project_id must be the project's UUID")
    return str(parsed)


def check_device_id(value: object) -> str:
    """A device id that can be one topic segment and is a valid HTTP device id."""
    if not isinstance(value, str) or not value.strip():
        raise TopicError("device_id", "device_id is required")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError:
        raise TopicError("device_id", "device_id must be valid text") from None
    if size > DEVICE_ID_MAX_BYTES:
        raise TopicError("device_id", "device_id must be at most 255 bytes")
    for char in _FORBIDDEN:
        if char in value:
            shown = "NUL" if char == "\x00" else repr(char)
            raise TopicError("device_id", "device_id must not contain %s: it is one segment of "
                                          "the MQTT topic" % shown)
    if value.startswith("$"):
        raise TopicError("device_id", "device_id must not start with $ (reserved by MQTT brokers)")
    return value


def build_topic(tenant_id: str, project_id: str, device_id: str) -> str:
    """metricsis/{tenant_id}/{project_id}/{device_id}/events. The arguments must
    already have passed the checks above."""
    return "/".join((TOPIC_PREFIX, tenant_id, project_id, device_id, TOPIC_SUFFIX))


def wire_message(event_id: str, event_type: str, event_time: float, payload_json: bytes) -> bytes:
    """The published bytes, in the short-alias form the ESP32 SDK also emits,
    led by the event's id: ``{"event_id":...,"t":...,"event_time":...,"d":{...}}``.
    ``event_id`` is the ULID minted once at track() and kept in the disk queue,
    so a resend after a lost PUBACK, a reconnect or a restart carries the same
    id and the platform drops the repeat (the same id namespace as HTTP).
    ``payload_json`` is the encoded, stamped payload; it is embedded as is,
    never re-parsed or flattened."""
    return b"".join((
        b'{"event_id":"', event_id.encode("ascii"),
        b'","t":"', event_type.encode("ascii"),
        b'","event_time":"', format_time(event_time).encode("ascii"),
        b'","d":', payload_json, b"}",
    ))


def check_identity(tenant_id: object, project_id: object, device_id: object) -> Tuple[str, str, str]:
    """All three, in the order they appear in the topic."""
    return check_tenant_id(tenant_id), check_project_id(project_id), check_device_id(device_id)
