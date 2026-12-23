"""The wire: one HTTP call, and what each answer means.

``classify`` is a pure function over (status, headers, body) so the shared
contract's vectors can drive it without a network. ``UrllibTransport`` is the
default, standard-library only.
"""

from __future__ import annotations

import http.client
import io
import json
import os
import re
import socket
import ssl
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple, Union

from . import contract

ACTION_DELIVER = "deliver"
ACTION_DROP = "drop"
ACTION_HALT = "halt"
ACTION_PAUSE_PLAN = "pause_plan"
ACTION_PAUSE_RATE = "pause_rate"
ACTION_SPLIT = "split"
ACTION_RETRY = "retry"

# Mirrors ``status_table`` in contract/contract.json; a test keeps the two equal.
# (status, code or None, action, state). A row with a code wins over the same
# status without one.
STATUS_TABLE: Tuple[Tuple[int, Optional[str], str, str], ...] = (
    (202, None, ACTION_DELIVER, "running"),
    (400, "INVALID_JSON", ACTION_DROP, "running"),
    (400, "VALIDATION_FAILED", ACTION_DROP, "running"),
    (401, "AUTH_REQUIRED", ACTION_HALT, "halted"),
    (401, "AUTH_INVALID_API_KEY", ACTION_HALT, "halted"),
    (401, None, ACTION_HALT, "halted"),
    (402, "PLAN_LIMIT_REACHED", ACTION_PAUSE_PLAN, "paused_plan"),
    (402, None, ACTION_PAUSE_PLAN, "paused_plan"),
    (403, "AUTH_INSUFFICIENT_SCOPE", ACTION_HALT, "halted"),
    (403, "AUTH_FORBIDDEN", ACTION_HALT, "halted"),
    (403, "AUTH_TENANT_SUSPENDED", ACTION_PAUSE_PLAN, "paused_plan"),
    (403, None, ACTION_HALT, "halted"),
    (408, None, ACTION_RETRY, "running"),
    (413, "PAYLOAD_TOO_LARGE", ACTION_SPLIT, "running"),
    (413, None, ACTION_SPLIT, "running"),
    (415, "UNSUPPORTED_MEDIA_TYPE", ACTION_HALT, "halted"),
    (429, "ING_RATE_LIMITED", ACTION_PAUSE_RATE, "paused_rate"),
    (429, None, ACTION_PAUSE_RATE, "paused_rate"),
    (500, None, ACTION_RETRY, "running"),
    (503, "QUEUE_FULL", ACTION_RETRY, "running"),
    (503, "SERVICE_UNAVAILABLE", ACTION_RETRY, "running"),
    (503, None, ACTION_RETRY, "running"),
)

# Mirrors ``answers_without_a_code`` in contract/contract.json (the same test):
# every refusal of the platform's carries an error.code, so a 3xx or 4xx without
# one was written by something in between (a proxy, a firewall, a Wi-Fi login
# page). It decides nothing about the events or the key: they are tried again.
# The excepted statuses mean the same whoever sends them.
WITHOUT_CODE_FROM_STATUS = 300
WITHOUT_CODE_TO_STATUS = 499
WITHOUT_CODE_EXCEPT = (402, 408, 413, 429)

BATCH_ERROR_CODES: Mapping[str, str] = {
    "VALIDATION_FAILED": "drop",
    "INTERNAL_ERROR": "drop",
    "QUEUE_FULL": "requeue",
}

# The contract takes no offset over 24 hours from an answer: a wrong one would push
# event times out of range. The clock check (GET /v1/time) is what measures those.
_MAX_OFFSET_MS = 86_400_000

# The server reads an ingest body for 10 s plus its size at 16 KiB/s (10 minutes
# at most) before it answers 408. A fixed client
# timeout ended a large batch on a slow line first, and the batch was resent whole,
# every time. The SDK adds the body's size at half the server's rate to its own
# timeout, so the server's answer (a 202, or a 408 that is retried) decides.
BODY_BYTES_PER_SECOND = 8 * 1024
BODY_EXTRA_MAX_SECONDS = 600.0
_SAFE_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")
# C0, DEL and C1 (U+0080 to U+009F): an 8-bit terminal acts on U+009B as on ESC [.
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")


@dataclass(frozen=True)
class Response:
    status: int
    headers: Mapping[str, str]
    body: bytes


class TransportError(Exception):
    """The request did not produce an answer. The text never includes the URL's
    credentials or any header, so it is safe to log.

    ``reason`` narrows a ``tls`` failure: ``certificate`` (the chain was not
    trusted or not valid), ``hostname`` (a valid certificate for another name),
    ``protocol`` (no TLS version or cipher in common, or the port does not speak
    TLS) or ``closed`` (the server hung up during the handshake). Empty for
    every other kind."""

    def __init__(self, kind: str, message: str, reason: str = "") -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.reason = reason


@dataclass
class Decision:
    action: str
    state: str
    status: int
    code: Optional[str] = None
    message: str = ""
    request_id: Optional[str] = None
    retry_after: Optional[float] = None
    # 202 only
    requeue: List[int] = field(default_factory=list)
    dropped: List[Tuple[int, str, str]] = field(default_factory=list)
    duplicates: int = 0
    time_offset_ms: Optional[int] = None
    usage_warning: Optional[str] = None
    clock_refused: bool = False
    anomalies: int = 0
    # Names of the fields a 400 complained about (error.details[].field).
    fields: List[str] = field(default_factory=list)


def body_timeout(base: float, body_bytes: int) -> float:
    """The timeout for one request carrying ``body_bytes``: ``base`` plus the time
    the body takes at ``BODY_BYTES_PER_SECOND``, the addition capped at
    ``BODY_EXTRA_MAX_SECONDS``. A small body adds well under a second."""
    extra = max(0, body_bytes) / float(BODY_BYTES_PER_SECOND)
    return base + min(extra, BODY_EXTRA_MAX_SECONDS)


def clean_text(value: object, limit: int = 300) -> str:
    """Server text made safe to log or show: printable, bounded."""
    if not isinstance(value, str):
        return ""
    return _CONTROL.sub(" ", value)[:limit]


def parse_retry_after(headers: Mapping[str, str]) -> float:
    """``Retry-After`` seconds, clamped; an absent or unreadable value (the HTTP
    date form included) falls back to the next minute window."""
    raw = headers.get("retry-after", "").strip()
    if raw.isdigit() and len(raw) <= 9:
        return float(min(max(int(raw), 1), int(contract.RETRY_AFTER_MAX_SECONDS)))
    return contract.RATE_LIMIT_FALLBACK_SECONDS


def _lookup(status: int, code: Optional[str]) -> Tuple[str, str]:
    if (code is None and WITHOUT_CODE_FROM_STATUS <= status <= WITHOUT_CODE_TO_STATUS
            and status not in WITHOUT_CODE_EXCEPT):
        return ACTION_RETRY, "running"
    generic: Optional[Tuple[str, str]] = None
    for row_status, row_code, action, state in STATUS_TABLE:
        if row_status != status:
            continue
        if row_code is not None and row_code == code:
            return action, state
        if row_code is None:
            generic = (action, state)
    if generic is not None:
        return generic
    if 400 <= status < 500:
        return ACTION_DROP, "running"
    if 500 <= status < 600:
        return ACTION_RETRY, "running"
    # A redirect with a code, 1xx and anything else: the endpoint is not the API.
    # Fail closed.
    return ACTION_HALT, "halted"


def _parse_json(body: bytes) -> Optional[Mapping[str, object]]:
    try:
        parsed = json.loads(body.decode("utf-8")) if body else None
    except (ValueError, UnicodeDecodeError, RecursionError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _request_id(parsed: Optional[Mapping[str, object]], headers: Mapping[str, str]) -> Optional[str]:
    candidates: List[object] = []
    if parsed is not None:
        meta = parsed.get("meta")
        if isinstance(meta, dict):
            candidates.append(meta.get("request_id"))
    candidates.append(headers.get("x-request-id"))
    for candidate in candidates:
        if isinstance(candidate, str) and _SAFE_ID.fullmatch(candidate):
            return candidate
    return None


def classify(status: int, headers: Mapping[str, str], body: bytes, batch: bool,
             count: int) -> Decision:
    """Decides what a response means for the ``count`` events that were sent.

    ``headers`` must have lower-case names. For a 202 the decision lists which
    indices to put back and which to drop; every index it does not list is
    delivered.
    """
    parsed = _parse_json(body)
    request_id = _request_id(parsed, headers)
    error = parsed.get("error") if parsed is not None else None
    code: Optional[str] = None
    message = ""
    if isinstance(error, dict):
        raw_code = error.get("code")
        code = raw_code if isinstance(raw_code, str) and re.fullmatch(r"[A-Z0-9_]{1,64}", raw_code) else None
        message = clean_text(error.get("message"))
    action, state = _lookup(status, code)
    details = _detail_fields(error)
    if details and message:
        # The field detail is what tells the caller which input to fix.
        message = clean_text("%s (%s)" % (message, "; ".join(
            "%s: %s" % pair if pair[1] else pair[0] for pair in details[:3])), 500)
    fields = [name for name, _ in details]
    decision = Decision(action=action, state=state, status=status, code=code,
                        message=message, request_id=request_id, fields=fields)
    if status == 202:
        _read_accepted(decision, parsed, headers, batch, count)
    elif action == ACTION_PAUSE_RATE:
        decision.retry_after = parse_retry_after(headers)
    elif (status == 400 and action == ACTION_DROP and not batch and "client time offset" in message):
        decision.clock_refused = True
    if not decision.code:
        decision.code = _fallback_code(status)
    if not decision.message:
        decision.message = _fallback_message(status)
    return decision


def _detail_fields(error: object) -> List[Tuple[str, str]]:
    """(field, message) pairs from error.details, bounded and cleaned."""
    details = error.get("details") if isinstance(error, dict) else None
    if not isinstance(details, list):
        return []
    pairs = []
    for entry in details[:20]:
        name = entry.get("field") if isinstance(entry, dict) else None
        if isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_.\[\]-]{1,64}", name):
            pairs.append((name, clean_text(entry.get("message"), 200)))
    return pairs


def _fallback_code(status: int) -> str:
    return "HTTP_%d" % status


def _fallback_message(status: int) -> str:
    return "The server answered with HTTP status %d." % status


def _read_accepted(decision: Decision, parsed: Optional[Mapping[str, object]],
                   headers: Mapping[str, str], batch: bool, count: int) -> None:
    data = parsed.get("data") if parsed is not None else None
    if not isinstance(data, dict):
        # A 202 we cannot read: keep the events and send them again. Every event
        # has a client id, so the repeat is answered as a duplicate, not stored twice.
        decision.action = ACTION_RETRY
        decision.state = "running"
        decision.code = "SDK_UNREADABLE_RESPONSE"
        decision.message = "The server accepted the request but the answer could not be read."
        return
    warning = headers.get("x-usage-warning")
    if warning:
        decision.usage_warning = clean_text(warning)
    if not batch:
        if data.get("duplicate") is True:
            decision.duplicates = 1
        offset = data.get("time_offset_ms")
        if isinstance(offset, int) and not isinstance(offset, bool) and abs(offset) <= _MAX_OFFSET_MS:
            decision.time_offset_ms = offset
        return
    duplicates = data.get("duplicates")
    if isinstance(duplicates, int) and not isinstance(duplicates, bool) and duplicates >= 0:
        decision.duplicates = duplicates
    errors = data.get("errors")
    if not isinstance(errors, list):
        errors = []  # the server sends null when nothing was rejected
    seen = set()
    for entry in errors:
        index = entry.get("index") if isinstance(entry, dict) else None
        if not isinstance(index, int) or isinstance(index, bool) or not 0 <= index < count or index in seen:
            decision.anomalies += 1
            continue
        seen.add(index)
        entry_code = entry.get("code") if isinstance(entry.get("code"), str) else "UNKNOWN"
        entry_message = clean_text(entry.get("message"))
        # An unknown code is dropped, not retried: retrying a refusal we do not
        # understand could loop forever.
        if BATCH_ERROR_CODES.get(entry_code, "drop") == "requeue":
            decision.requeue.append(index)
        else:
            decision.dropped.append((index, clean_text(entry_code, 64), entry_message))


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect would carry the X-API-Key header to wherever it points. The
    API never redirects, so a 3xx is an answer like any other (``classify``)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


class _Deadline:
    """When a request must be over. A socket timeout bounds one read or write, so
    a server that sends a byte now and then could hold a request forever; every
    socket operation of a request gets the time that is left of the whole."""

    def __init__(self, timeout: float) -> None:
        self._end = time.monotonic() + timeout

    def left(self) -> float:
        left = self._end - time.monotonic()
        if left <= 0:
            raise socket.timeout("timed out")
        return left


class _DeadlineReader(io.RawIOBase):
    """The raw reading end of a socket, each read bounded by the deadline."""

    def __init__(self, sock: socket.socket, deadline: _Deadline) -> None:
        super().__init__()
        self._sock = sock
        self._deadline = deadline
        # The socket's own file object: it keeps the socket open until it is
        # closed itself, which urllib relies on.
        self._raw = sock.makefile("rb", buffering=0)

    def readable(self) -> bool:
        return True

    def readinto(self, buffer):  # type: ignore[no-untyped-def]
        self._sock.settimeout(self._deadline.left())
        return self._raw.readinto(buffer)  # type: ignore[attr-defined]

    def close(self) -> None:
        if not self.closed:
            self._raw.close()
        super().close()


class _DeadlineFiles:
    """What http.client.HTTPResponse asks of a socket: ``makefile``."""

    def __init__(self, sock: socket.socket, deadline: _Deadline) -> None:
        self._sock = sock
        self._deadline = deadline

    def makefile(self, mode: str = "rb", *args: object, **kwargs: object) -> io.BufferedReader:
        return io.BufferedReader(_DeadlineReader(self._sock, self._deadline))


# One TLS record: a larger write would be several, each with the whole time left.
_SEND_BYTES = 16 * 1024


class _DeadlineConnection(http.client.HTTPConnection):
    """An HTTP connection whose ``timeout`` bounds the whole request: connecting
    to any of the host's addresses, the TLS handshake, sending, and reading the
    headers and the body. Only the name lookup is left to the operating system,
    which has its own limit."""

    def __init__(self, host: str, *args: object, **kwargs: object) -> None:
        super().__init__(host, *args, **kwargs)  # type: ignore[arg-type]
        self._deadline = _Deadline(self.timeout)  # type: ignore[arg-type]
        self._create_connection = self._connect_any

    def _connect_any(self, address, timeout=None, source_address=None):  # type: ignore[no-untyped-def]
        failure: Optional[OSError] = None
        for family, kind, proto, _name, target in socket.getaddrinfo(address[0], address[1], 0, socket.SOCK_STREAM):
            sock = None
            try:
                sock = socket.socket(family, kind, proto)
                sock.settimeout(self._deadline.left())
                sock.connect(target)
                # The TLS handshake that follows takes this timeout over.
                sock.settimeout(self._deadline.left())
                return sock
            except OSError as err:
                failure = err
                if sock is not None:
                    sock.close()
        raise failure if failure is not None else OSError("no address for the host")

    def send(self, data):  # type: ignore[no-untyped-def]
        if self.sock is None:
            self.connect()
        view = memoryview(data)
        for start in range(0, len(view), _SEND_BYTES):
            self.sock.settimeout(self._deadline.left())
            super().send(view[start:start + _SEND_BYTES])

    def response_class(self, sock, *args, **kwargs):  # type: ignore[no-untyped-def]
        return http.client.HTTPResponse(_DeadlineFiles(sock, self._deadline), *args, **kwargs)  # type: ignore[arg-type]


class _DeadlineTLSConnection(_DeadlineConnection, http.client.HTTPSConnection):
    """The same over TLS."""


class _HTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req):  # type: ignore[no-untyped-def]
        return self.do_open(_DeadlineConnection, req)


class _HTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, context: ssl.SSLContext) -> None:
        super().__init__(context=context)
        self._tls = context

    def https_open(self, req):  # type: ignore[no-untyped-def]
        return self.do_open(_DeadlineTLSConnection, req, context=self._tls)


class UrllibTransport:
    """Standard-library HTTP. A request's timeout bounds all of it, however slowly
    the other side answers. Verifies TLS certificates against the system store,
    or against ``ca_bundle`` (a PEM file) when one is given, and follows no
    redirects. There is no switch to turn verification off."""

    def __init__(self, user_agent: str, ca_bundle: Optional[Union[str, "os.PathLike[str]"]] = None) -> None:
        context = tls_context(ca_bundle)
        self._opener = urllib.request.build_opener(
            _NoRedirect(), _HTTPHandler(), _HTTPSHandler(context))
        self._user_agent = user_agent

    def post(self, url: str, headers: Mapping[str, str], body: bytes, timeout: float) -> Response:
        request = urllib.request.Request(url, data=body, method="POST")
        return self._perform(request, headers, timeout)

    def get(self, url: str, headers: Mapping[str, str], timeout: float) -> Response:
        """A plain GET: the caller decides the headers (the clock check sends only
        ``Accept``, never the API key). Same limits as ``post``."""
        request = urllib.request.Request(url, method="GET")
        return self._perform(request, headers, timeout)

    def _perform(self, request: urllib.request.Request, headers: Mapping[str, str],
                 timeout: float) -> Response:
        for name, value in headers.items():
            request.add_header(name, value)
        request.add_header("User-Agent", self._user_agent)
        try:
            with self._opener.open(request, timeout=timeout) as reply:
                return self._read(reply.status, reply.headers, reply)
        except urllib.error.HTTPError as err:
            try:
                return self._read(err.code, err.headers, err)
            finally:
                err.close()
        except urllib.error.URLError as err:
            raise TransportError(*_describe(err.reason)) from None
        except (socket.timeout, TimeoutError):
            raise TransportError("timeout", "The request timed out.") from None
        except ssl.SSLError as err:
            # Not every TLS failure arrives wrapped in a URLError: urllib wraps
            # only the send, so one raised while the answer is read comes bare.
            raise TransportError(*_describe(err)) from None
        except (http.client.HTTPException, OSError, ValueError):
            raise TransportError("connection", "The connection failed.") from None

    @staticmethod
    def _read(status: int, message: "http.client.HTTPMessage", stream: object) -> Response:
        read = getattr(stream, "read")
        try:
            body = read(contract.MAX_RESPONSE_BYTES + 1)
        except (socket.timeout, TimeoutError):
            raise TransportError("timeout", "The request timed out.") from None
        except (http.client.HTTPException, OSError):
            raise TransportError("connection", "The connection failed while reading the answer.") from None
        if len(body) > contract.MAX_RESPONSE_BYTES:
            raise TransportError("too_large", "The answer is larger than the SDK accepts.")
        declared = message.get("Content-Length", "")
        if declared.isdigit() and len(body) < int(declared):
            # The connection ended before the whole answer arrived; a half answer
            # must not be read as a decision about the events.
            raise TransportError("connection", "The connection ended before the whole answer arrived.")
        headers: Dict[str, str] = {}
        for name, value in message.items():
            headers[name.lower()] = value
        return Response(status=status, headers=headers, body=body)


def tls_context(ca_bundle: Optional[Union[str, "os.PathLike[str]"]] = None) -> ssl.SSLContext:
    """The client TLS context: certificate and host name checks on, TLS 1.2 at
    least. ``ca_bundle`` replaces the system store with the certificates in that
    PEM file (a private certificate authority). Raises ``ValueError`` with a text
    that holds neither the path nor the file's content."""
    if ca_bundle is not None and not isinstance(ca_bundle, (str, os.PathLike)):
        raise ValueError("ca_bundle must be a path to a PEM file")
    try:
        context = ssl.create_default_context(cafile=ca_bundle)
    except ssl.SSLError:
        raise ValueError("ca_bundle holds no certificate in PEM form") from None
    except OSError as err:
        raise ValueError("ca_bundle cannot be read: %s" % (err.strerror or "unknown error")) from None
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


# OpenSSL's X509_V_ERR codes for a host name or IP address the certificate
# does not name. Python's own text for them quotes the host, so it is not used.
_NAME_MISMATCH_CODES = (62, 64)
# The chain ends in an authority the trust store does not hold: the case a
# private CA, and so ``ca_bundle``, is the answer to.
_UNTRUSTED_ISSUER_CODES = (2, 18, 19, 20, 21)
_PROTOCOL_VERSION_REASONS = ("TLSV1_ALERT_PROTOCOL_VERSION", "UNSUPPORTED_PROTOCOL",
                             "NO_PROTOCOLS_AVAILABLE", "VERSION_TOO_LOW")
_OPENSSL_REASON = re.compile(r"[A-Z0-9_]{1,64}")


def _describe_tls(err: ssl.SSLError) -> Tuple[str, str, str]:
    """A TLS failure as (kind, message, reason). The message uses only OpenSSL's
    fixed vocabulary (a verify error string or a reason mnemonic), never the
    exception's own text, which can name the host or carry the peer's data."""
    if isinstance(err, ssl.SSLCertVerificationError):
        code = getattr(err, "verify_code", None)
        text = getattr(err, "verify_message", None)
        text = text if isinstance(text, str) else ""
        if code in _NAME_MISMATCH_CODES or text.startswith(("Hostname mismatch", "IP address mismatch")):
            return ("tls", "The server's TLS certificate does not name the endpoint's host. "
                    "Check the endpoint URL.", "hostname")
        detail = clean_text(text, 200) or "the certificate could not be verified"
        message = "The server's TLS certificate was refused (%s)." % detail
        if code in _UNTRUSTED_ISSUER_CODES:
            message += " If the server uses a private certificate authority, pass its certificate as ca_bundle."
        return "tls", message, "certificate"
    if isinstance(err, (ssl.SSLEOFError, ssl.SSLZeroReturnError)):
        return "tls", "The server closed the connection during the TLS handshake.", "closed"
    reason = getattr(err, "reason", None)
    reason = reason if isinstance(reason, str) and _OPENSSL_REASON.fullmatch(reason) else ""
    if reason == "WRONG_VERSION_NUMBER":
        return ("tls", "The endpoint did not answer in TLS (WRONG_VERSION_NUMBER). "
                "Check that the port serves HTTPS.", "protocol")
    if reason in _PROTOCOL_VERSION_REASONS:
        return ("tls", "The server and the SDK share no TLS version (%s). The SDK needs TLS 1.2 or newer."
                % reason, "protocol")
    if reason:
        return "tls", "The TLS handshake failed (%s)." % reason, "protocol"
    return "tls", "The TLS handshake failed.", "protocol"


def _describe(reason: object) -> Tuple[str, str, str]:
    if isinstance(reason, ssl.SSLError):
        return _describe_tls(reason)
    if isinstance(reason, (socket.timeout, TimeoutError)):
        return "timeout", "The request timed out.", ""
    if isinstance(reason, socket.gaierror):
        return "dns", "The endpoint host name could not be resolved.", ""
    return "connection", "The connection failed.", ""
