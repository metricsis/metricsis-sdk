"""Publishing over MQTT (``pip install "metricsis-raspberrypi[mqtt]"``).

The MQTT contract shapes everything here:

- The username is the device id and the password the project's API key; the
  broker asks the platform at connect time, so an unknown, revoked or expired
  key is refused in the CONNACK. That is the one refusal MQTT can show the
  device, and the client halts on it instead of reconnecting forever.
- A QoS 1 PUBACK means **the broker has the message**, never that Metricsis
  accepted it. A plan without MQTT (the free plan) or a month's quota past 110%
  is dropped by the platform's subscriber without a word back to the device.
  ``stats()`` therefore says ``handed_to_broker``, not ``delivered``; use HTTP
  where an answer is needed.
- The broker's authorizer disconnects a client that publishes outside
  ``metricsis/{tenant}/{project}/+/events``. The topic's form is checked before
  the first connection (``topic.check_identity``), but whether the tenant and
  project are the key's own only the broker knows, and it says so only by
  closing the connection: over MQTT 3.1.1 with no packet at all, over MQTT 5
  with a DISCONNECT 0x87 that paho 2.1 does not read. So a connection that
  takes a publish and closes before confirming anything, three times in a row,
  is reported as ``SDK_MQTT_TOPIC_REFUSED``.
- The broker closes the connection the same way on a packet larger than its
  limit (EMQX's ``mqtt.max_packet_size``, 1 MB by default). Such a message can
  never be delivered, and before this check it held the head of the queue and
  was reported as a refused topic. So each PUBLISH is measured before it is
  sent: one over ``max_packet_size`` is dropped alone, as
  ``SDK_MQTT_MESSAGE_TOO_LARGE``, and the rest of the batch goes on.

paho-mqtt reconnects with a doubling delay and no jitter; a site full of
devices coming back from a power cut would then knock on the broker in step.
This transport reconnects itself, with the shared contract's full jitter.
"""

from __future__ import annotations

import logging
import math
import random
import secrets
import ssl
import threading
import time
from typing import Callable, List, Optional

from metricsis import ErrorInfo, MetricsisConfigError
from metricsis.event import BufferedEvent
from metricsis.transport import tls_context

from ._secret import _Secret
from .outcome import SendOutcome, all_retry
from .topic import TopicError, build_topic, check_device_id, check_identity, wire_message

try:  # The base package has no dependencies; MQTT is the optional extra.
    import paho.mqtt.client as paho
    from paho.mqtt.enums import CallbackAPIVersion
except ImportError:  # pragma: no cover - exercised by the import test
    paho = None  # type: ignore[assignment]
    CallbackAPIVersion = None  # type: ignore[assignment,misc]

DEFAULT_TLS_PORT = 8883
DEFAULT_PLAIN_PORT = 1883
# Reconnect delay: from 1 second doubling to 1 minute, each drawn uniformly
# between half and one and a half times the step (the contract's jitter).
_RECONNECT_MIN = 1.0
_RECONNECT_MAX = 60.0
# CONNACK codes that mean the credentials were refused: MQTT 3.1.1 return codes
# 4 and 5, and the MQTT 5 reason codes paho maps them to.
_AUTH_REFUSED = {4, 5, 0x86, 0x87, 0x8C}
# Connections in a row that took a publish and closed before a single PUBACK
# before the cause is named. One such drop is normal: a device whose session
# record the platform lost is refused once and authenticates afresh on the
# reconnect. Three is the broker's authorizer refusing the topic.
_TOPIC_REFUSED_AFTER = 3
# How often a PUBACK wait looks at whether the connection is still there.
_PUBACK_SLICE = 0.1
# EMQX's default mqtt.max_packet_size (1MB = 1048576 bytes).
# A broker configured otherwise is told with max_packet_size=.
DEFAULT_MAX_PACKET_SIZE = 1024 * 1024
# The MQTT 3.1.1 ceiling (a remaining length of at most four bytes).
_MQTT_MAX_PACKET = 268435455 + 5

_LOG = logging.getLogger("metricsis")

# The parent's paho clients, in a forked child. Kept so that they are never
# finalised there: paho's __del__ takes a lock that a thread of the parent may
# have held at the fork.
_PARENTS: List[object] = []


class MQTTTransport:
    """Publishes events to ``metricsis/{tenant_id}/{project_id}/{device_id}/events``
    with QoS 1, in the short-alias form ``{"t":...,"event_time":...,"d":{...}}``.

    The constructor checks the identity and makes no connection. ``device_id``
    is the connection's username and the default device of the events; an event
    tracked with another device id is published under that id's topic, which the
    key's grant also allows.
    """

    def __init__(self, broker: str, tenant_id: object, project_id: object, device_id: str, *,
                 port: Optional[int] = None, tls: bool = True, ca_certs: Optional[str] = None,
                 ssl_context: Optional[ssl.SSLContext] = None,
                 allow_insecure_mqtt: bool = False, keepalive: int = 60,
                 connect_timeout: float = 10.0, publish_timeout: float = 10.0,
                 client_id: Optional[str] = None,
                 max_packet_size: int = DEFAULT_MAX_PACKET_SIZE) -> None:
        if paho is None:
            raise MetricsisConfigError('MQTT needs paho-mqtt: pip install "metricsis-raspberrypi[mqtt]"')
        if not isinstance(broker, str) or not broker or any(c in broker for c in "/: \t"):
            raise MetricsisConfigError("broker must be a host name, without a scheme or a port")
        try:
            self.tenant_id, self.project_id, self.device_id = check_identity(tenant_id, project_id, device_id)
        except TopicError as err:
            raise MetricsisConfigError(err.message) from None
        if not tls and not allow_insecure_mqtt:
            raise MetricsisConfigError(
                "tls=False sends the API key unencrypted. Use TLS (port 8883), or pass "
                "allow_insecure_mqtt=True if you accept that on this network")
        # A context of the integrator's own is for a broker the default checks
        # refuse (a demo CA without an Authority Key Identifier fails Python
        # 3.13's VERIFY_X509_STRICT). It is used as given, so it cannot be
        # combined with ca_certs, which would silently not apply.
        if ssl_context is not None:
            if not isinstance(ssl_context, ssl.SSLContext):
                raise MetricsisConfigError("ssl_context must be an ssl.SSLContext")
            if not tls:
                raise MetricsisConfigError("ssl_context needs tls=True")
            if ca_certs is not None:
                raise MetricsisConfigError(
                    "pass ca_certs or ssl_context, not both: load the CA into the context")
        elif tls:
            # Read here, not at the first connect: a CA file that is missing or
            # holds no certificate is a wrong setting, to be told at the start.
            try:
                ssl_context = tls_context(ca_certs)
            except ValueError as err:
                raise MetricsisConfigError(str(err).replace("ca_bundle", "ca_certs")) from None
        if port is None:
            port = DEFAULT_TLS_PORT if tls else DEFAULT_PLAIN_PORT
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            raise MetricsisConfigError("port must be between 1 and 65535")
        for name, value in (("connect_timeout", connect_timeout), ("publish_timeout", publish_timeout)):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < 3600:
                raise MetricsisConfigError("%s must be a number of seconds above 0 and below 3600" % name)
        if not 10 <= keepalive <= 3600:
            raise MetricsisConfigError("keepalive must be between 10 and 3600 seconds")
        if (isinstance(max_packet_size, bool) or not isinstance(max_packet_size, int)
                or not 1024 <= max_packet_size <= _MQTT_MAX_PACKET):
            raise MetricsisConfigError("max_packet_size must be a whole number of bytes from 1024 to %d"
                                       % _MQTT_MAX_PACKET)
        self.max_packet_size = int(max_packet_size)
        self.broker = broker
        self.port = port
        self.tls = bool(tls)
        self._ssl_context = ssl_context
        self._keepalive = int(keepalive)
        self._connect_timeout = float(connect_timeout)
        self._publish_timeout = float(publish_timeout)
        # A random suffix: two processes on one device must not take each
        # other's session (the broker closes the older one with the same id).
        self.client_id = client_id or "%s-%s" % (self.device_id[:200], secrets.token_hex(4))
        self._password: Optional[_Secret] = None
        self._log = _LOG
        self._client: Optional["paho.Client"] = None
        self._closed = False
        self._lock = threading.Lock()
        self._connected = threading.Event()
        self._answered = threading.Event()
        self._refused_code: Optional[int] = None
        self._next_connect = 0.0
        self._delay = 0.0
        # Connections in a row closed under a publish with nothing confirmed.
        self._silent_drops = 0
        self.topic_refusals = 0
        # Messages dropped because their PUBLISH is over max_packet_size.
        self.too_large = 0
        self.connects = 0
        self.disconnects = 0
        # Replaceable in tests.
        self._monotonic: Callable[[], float] = time.monotonic
        self._random: Callable[[], float] = random.random

    def __repr__(self) -> str:
        return "MQTTTransport(broker=%r, port=%d, tls=%r, device_id=%r)" % (
            self.broker, self.port, self.tls, self.device_id)

    # ------------------------------------------------- called by DeviceClient

    def bind(self, api_key: _Secret, logger: logging.Logger) -> None:
        """Takes the client's key (the MQTT password) and logger."""
        self._password = api_key
        self._log = logger
        self._closed = False

    def check_device(self, device_id: str) -> None:
        """Raises TopicError when an event's device id cannot be a topic segment."""
        check_device_id(device_id)

    def retry_at(self) -> Optional[float]:
        """When the next connect is allowed, on the monotonic clock; None while
        connected. The client waits for this instead of a backoff of its own: with
        two delays an attempt inside this one counted as another failure, and the
        client was still asleep long after the broker was back."""
        return None if self._connected.is_set() else self._next_connect

    def send(self, events: List[BufferedEvent], offset_seconds: float,
             left: Optional[Callable[[], float]] = None, last: bool = False) -> SendOutcome:
        """Publishes the events and waits for each PUBACK. An event whose PUBACK
        did not come is kept for the next attempt; the broker may still have it,
        so it can arrive twice (at-least-once). The resend carries the same
        event id, so the platform stores it once within its dedup window.
        ``left`` gives the seconds the caller still has, and bounds the connect
        and the wait; ``last`` says that the connection closes after this."""
        count = len(events)
        if self._refused_code is not None:
            return self._refused(count)
        # Read before the attempt: a wait for the reconnect delay is not "the
        # broker could not be reached" when the last connections were refused.
        waiting = not self._connected.is_set() and self._monotonic() < self._next_connect
        if not self._ensure_connected(left, last):
            if self._refused_code is not None:
                return self._refused(count)
            if waiting and self._silent_drops >= _TOPIC_REFUSED_AFTER:
                return all_retry(count, error=self._topic_refused_error())
            if waiting and self._silent_drops > 0:
                return all_retry(count, error=ErrorInfo(
                    "SDK_MQTT_NO_PUBACK", "The broker did not confirm every message."))
            return all_retry(count, error=ErrorInfo(
                "SDK_MQTT_UNAVAILABLE", "The MQTT broker could not be reached."))
        client = self._client
        if client is None:
            return all_retry(count)
        outcome = SendOutcome()
        infos = []
        for index, event in enumerate(events):
            try:
                check_device_id(event.device_id)
            except TopicError as err:
                # Queued by a client that sent over HTTPS, where such an id is
                # allowed. It can never be a topic, so it must not hold the rest.
                outcome.dropped.append((index, "SDK_MQTT_DEVICE_ID", err.message))
                continue
            topic = build_topic(self.tenant_id, self.project_id, event.device_id)
            message = wire_message(event.event_id, event.event_type, event.time + offset_seconds,
                                   event.payload_json)
            size = publish_packet_size(topic, message)
            if size > self.max_packet_size:
                # The broker would close the connection on it, every time:
                # dropped alone, so it neither blocks the queue nor reads as a
                # refused topic. Sizes only; the content is not logged.
                self.too_large += 1
                self._log.warning("metricsis: an MQTT message of %d bytes is over the broker's packet limit "
                                  "(max_packet_size=%d) and is dropped; send events this large over HTTPS",
                                  size, self.max_packet_size)
                outcome.dropped.append((index, "SDK_MQTT_MESSAGE_TOO_LARGE",
                                        "The event is larger than the MQTT broker accepts in one message."))
                continue
            infos.append((index, client.publish(topic, message, qos=1)))
        if not infos:
            return outcome
        deadline = self._monotonic() + _within(self._publish_timeout, left)
        for index, info in infos:
            (outcome.delivered if self._wait_published(info, deadline) else outcome.retry).append(index)
        if outcome.delivered:
            # Only a confirmed message proves the connection works: the
            # reconnect delay and the refusal count start over here, not at
            # the CONNACK, which the broker sends to a refused topic too.
            self._delay = 0.0
            self._silent_drops = 0
        if outcome.retry:
            outcome.error = ErrorInfo("SDK_MQTT_NO_PUBACK", "The broker did not confirm every message.")
            if not self._connected.is_set():
                if not outcome.delivered:
                    outcome.error = self._silent_drop()
                self._drop_connection()
        return outcome

    def _wait_published(self, info: "paho.MQTTMessageInfo", deadline: float) -> bool:
        """Waits for one PUBACK until the deadline, in short slices, and stops
        as soon as the connection is gone: a PUBACK cannot come over a closed
        socket, and waiting out the whole publish timeout held every flush()
        for 10 seconds on a broker that refuses the topic. The slices are
        counted, not timed, so a clock that does not move cannot spin it."""
        for _ in range(max(1, math.ceil(self._publish_timeout / _PUBACK_SLICE))):
            try:
                info.wait_for_publish(max(0.0, min(_PUBACK_SLICE, deadline - self._monotonic())))
                if info.is_published():
                    return True
            except (RuntimeError, ValueError):
                return False
            if not self._connected.is_set() or self._monotonic() >= deadline:
                break
        try:
            return bool(info.is_published())
        except (RuntimeError, ValueError):
            return False

    def close(self) -> None:
        self._closed = True
        self._drop_connection(graceful=True)

    def reset_after_fork(self) -> None:
        """In a forked child: a connection of its own, made at the first send.
        The parent's socket is shared by both processes, so nothing may be sent
        on it here, a DISCONNECT included; closing this process's descriptor
        does not end the parent's connection. The client id gets a new suffix,
        because the broker closes the older of two connections with one id."""
        parents, self._client = self._client, None
        if parents is not None:
            _PARENTS.append(parents)
            try:
                sock = parents.socket()
                if sock is not None:
                    sock.close()
            except Exception:  # noqa: BLE001 - a child must start whatever paho's state
                pass
        self.client_id = "%s-%s" % (self.client_id[:200], secrets.token_hex(4))
        self._lock = threading.Lock()
        self._connected = threading.Event()
        self._answered = threading.Event()
        self._next_connect = 0.0
        self._delay = 0.0
        self._silent_drops = 0

    # ---------------------------------------------------------------- inside

    def _silent_drop(self) -> ErrorInfo:
        """Counts a connection closed under a publish with nothing confirmed
        and waits the reconnect delay before the next one, as after a failed
        connect. Without the wait a caller's flush() (which skips the
        client's own backoff) reconnected at once, every call."""
        self._silent_drops += 1
        now = self._monotonic()
        self._delay = _RECONNECT_MIN if self._delay == 0 else min(self._delay * 2, _RECONNECT_MAX)
        self._next_connect = now + self._delay * (0.5 + self._random())
        if self._silent_drops < _TOPIC_REFUSED_AFTER:
            return ErrorInfo("SDK_MQTT_NO_PUBACK", "The broker did not confirm every message.")
        if self._silent_drops == _TOPIC_REFUSED_AFTER:
            # Once per run of refusals; the client keeps retrying with the
            # delay, because a network that fails exactly under each publish
            # looks the same and recovers by itself.
            self.topic_refusals += 1
            self._log.error("metricsis: the MQTT broker closed the connection on each of the last %d "
                            "publishes without confirming any. The usual cause is a tenant_id or "
                            "project_id that is not the API key's project (topic metricsis/%s/%s/...); "
                            "check both in the device's configuration",
                            _TOPIC_REFUSED_AFTER, self.tenant_id, self.project_id)
        return self._topic_refused_error()

    def _topic_refused_error(self) -> ErrorInfo:
        return ErrorInfo(
            "SDK_MQTT_TOPIC_REFUSED",
            "The MQTT broker closed the connection on every publish without confirming one. "
            "Check that tenant_id and project_id are the API key's project.")

    def _refused(self, count: int) -> SendOutcome:
        return all_retry(count, state="halted", error=ErrorInfo(
            "AUTH_INVALID_API_KEY",
            "The MQTT broker refused the API key (CONNACK %d). It is unknown, revoked or "
            "expired; replace it in the device's configuration." % (self._refused_code or 0)))

    def _ensure_connected(self, left: Optional[Callable[[], float]] = None, last: bool = False) -> bool:
        if self._connected.is_set():
            return True
        if self._closed:
            return False
        now = self._monotonic()
        # close() has one attempt left, so it does not wait for the delay. A broker
        # that takes connections and drops the publish is still left alone.
        if now < self._next_connect and not (last and self._silent_drops == 0):
            return False
        self._drop_connection()
        ok = self._connect(left, last)
        if ok:
            # The delay is not reset here: a refused topic is accepted at
            # CONNACK and closed at the first publish (see send).
            self.connects += 1
            return True
        self._delay = _RECONNECT_MIN if self._delay == 0 else min(self._delay * 2, _RECONNECT_MAX)
        self._next_connect = now + self._delay * (0.5 + self._random())
        # A broker that cannot be reached at all is not refusing a topic:
        # the count starts over, so an outage after a run of refusals is not
        # reported as one.
        self._silent_drops = 0
        return False

    def _connect(self, left: Optional[Callable[[], float]] = None, last: bool = False) -> bool:
        if paho is None or self._password is None:
            return False
        client = paho.Client(CallbackAPIVersion.VERSION2, client_id=self.client_id,
                             clean_session=True, reconnect_on_failure=False)
        client.username_pw_set(self.device_id, self._password.reveal())
        client.enable_logger(logging.getLogger("metricsis.paho"))
        client.max_inflight_messages_set(100)
        if self.tls:
            client.tls_set_context(self._ssl_context)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        self._answered.clear()
        self._connected.clear()
        wait = _within(self._connect_timeout, left)
        if wait <= 0:
            return False
        client.connect_timeout = wait
        keepalive = self._keepalive
        if last:
            # Older paho versions give the TLS handshake the keepalive as its
            # timeout, newer ones the connect timeout set above. This
            # connection lives for one send, so a short keepalive costs nothing
            # and a broker that stalls the handshake cannot hold close().
            keepalive = max(1, min(keepalive, math.ceil(wait)))
        try:
            client.connect(self.broker, self.port, keepalive=keepalive)
        except (OSError, ssl.SSLError, ValueError) as err:
            # The reason, not only the type: "SSLCertVerificationError" alone
            # does not say whether the CA, the host name or the strict checks
            # refused the certificate. A connect error carries no key or event.
            self._log.warning("metricsis: MQTT connect to %s:%d failed (%s: %s)", self.broker, self.port,
                              type(err).__name__, _connect_reason(err))
            return False
        client.loop_start()
        with self._lock:
            self._client = client
        if self._closed:  # close() did not wait for this connect
            self._drop_connection()
            return False
        self._answered.wait(_within(self._connect_timeout, left))
        if self._connected.is_set():
            self._log.info("metricsis: MQTT connected to %s:%d as %s", self.broker, self.port, self.device_id)
            return True
        self._drop_connection()
        return False

    def _on_connect(self, client, userdata, flags, reason_code, properties):  # type: ignore[no-untyped-def]
        code = getattr(reason_code, "value", reason_code)
        if not getattr(reason_code, "is_failure", code != 0):
            self._connected.set()
        elif code in _AUTH_REFUSED:
            if self._refused_code is None:
                self._log.error("metricsis: the MQTT broker refused the API key (CONNACK %s); "
                                "the client stops until the key is replaced", code)
            self._refused_code = int(code)
            client.disconnect()
        else:
            self._log.warning("metricsis: the MQTT broker refused the connection (CONNACK %s)", code)
            client.disconnect()
        self._answered.set()

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):  # type: ignore[no-untyped-def]
        if self._connected.is_set():
            self.disconnects += 1
            self._log.warning("metricsis: MQTT connection lost; reconnecting with backoff")
        self._connected.clear()
        self._answered.set()

    def _drop_connection(self, graceful: bool = False) -> None:
        with self._lock:
            client, self._client = self._client, None
        self._connected.clear()
        if client is None:
            return
        try:
            if graceful:
                client.disconnect()
            client.loop_stop()
        except (OSError, RuntimeError, ValueError):
            pass
        try:
            client.disconnect()
        except (OSError, RuntimeError, ValueError):
            pass


def _within(seconds: float, left: Optional[Callable[[], float]]) -> float:
    """``seconds``, or what the caller still has when that is less."""
    return seconds if left is None else max(0.0, min(seconds, left()))


def publish_packet_size(topic: str, message: bytes) -> int:
    """The bytes of a QoS 1 PUBLISH under MQTT 3.1.1 (the protocol paho speaks
    here): the fixed header's first byte and remaining length, the topic with
    its 2-byte length, the 2-byte packet id and the message."""
    remaining = 2 + len(topic.encode("utf-8")) + 2 + len(message)
    length_bytes = 1
    while remaining >= 128 ** length_bytes and length_bytes < 4:
        length_bytes += 1
    return 1 + length_bytes + remaining


def _connect_reason(err: BaseException) -> str:
    """The text of a failed connect: a certificate check's own message
    ("Missing Authority Key Identifier", "Hostname mismatch ...") where there
    is one, else the error's text."""
    reason = getattr(err, "verify_message", None) or str(err) or "no detail"
    return str(reason)[:300]
