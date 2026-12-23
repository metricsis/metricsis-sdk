"""Sending over HTTPS, and the clock check.

The answers are read by the base SDK's ``metricsis.transport.classify``, the
function the shared contract's vectors drive (``contract/``), so this package
reads a 202 with per-event errors, a 402, a 429 with ``Retry-After`` or a 413
exactly as the Python SDK does.
"""

from __future__ import annotations

import json
from typing import Callable, List, Mapping, Optional, Tuple

from metricsis import ErrorInfo, contract
from metricsis.clock import skew_from_time_answer
from metricsis.event import BufferedEvent
from metricsis.transport import (
    ACTION_DELIVER,
    ACTION_DROP,
    ACTION_HALT,
    ACTION_PAUSE_PLAN,
    ACTION_PAUSE_RATE,
    ACTION_SPLIT,
    Response,
    TransportError,
    body_timeout,
    classify,
)

from ._secret import _Secret
from .outcome import SendOutcome, all_retry

TIME_PATH = "/v1/time"


class HTTPTransport:
    """``POST /v1/events/batch`` with the ``X-API-Key`` header. The default
    transport: it is the one that answers (the free plan works; a refused key,
    a used up quota or a rate limit is visible)."""

    def __init__(self, endpoint: str, poster: object, timeout: float) -> None:
        self._endpoint = endpoint
        # Anything with post(url, headers, body, timeout) -> Response, the base
        # SDK's transport seam (metricsis.transport.UrllibTransport by default).
        self._poster = poster
        self._timeout = timeout
        self._key = _Secret("")

    def bind(self, api_key: _Secret) -> None:
        self._key = api_key

    def send(self, events: List[BufferedEvent], offset_seconds: float,
             left: Optional[Callable[[], float]] = None) -> SendOutcome:
        """``left`` gives the seconds the caller still has; no request outlasts it."""
        outcome = SendOutcome()
        self._send_range(events, list(range(len(events))), offset_seconds, outcome, left)
        return outcome

    def server_skew_ms(self, wall_clock: Callable[[], float],
                       timeout: Optional[float] = None) -> Tuple[Optional[int], Optional[ErrorInfo]]:
        """Asks ``GET /v1/time`` how far the device clock is from the server's
        (server minus device, in ms: positive means the device is behind). The
        request spends no event and carries no API key and no custom header
        (public, no key); one try, no redirect. The skew is the server's
        ``unix_ms`` minus the midpoint of the device's own send and receive
        times, so it is right however far off the clock is, and None (no
        answer) when the answer cannot be trusted: not a 200, a round trip
        that is negative or over the contract's limit, a body that is not
        ``{"data":{"unix_ms":<whole number in 2020..2200>}}``."""
        get = getattr(self._poster, "get", None)
        if not callable(get):
            return None, None
        try:
            sent_ms = int(wall_clock() * 1000)
            reply = get(self._endpoint + TIME_PATH, {"Accept": "application/json"},
                        self._timeout if timeout is None else min(timeout, self._timeout))
            received_ms = int(wall_clock() * 1000)
        except TransportError as err:
            return None, ErrorInfo("SDK_NETWORK_ERROR", err.message)
        if not isinstance(reply, Response) or reply.status != 200 or len(reply.body) > contract.MAX_RESPONSE_BYTES:
            return None, None
        try:
            parsed = json.loads(reply.body.decode("utf-8"))
        except (ValueError, RecursionError):
            return None, None
        return skew_from_time_answer(sent_ms, received_ms, parsed), None

    # ---------------------------------------------------------------- inside

    def _send_range(self, events: List[BufferedEvent], indices: List[int], offset_seconds: float,
                    outcome: SendOutcome, left: Optional[Callable[[], float]]) -> None:
        if outcome.state != "running":
            # An earlier half was refused for a reason that applies to this one too.
            outcome.retry.extend(indices)
            return
        body = b'{"events":[' + b",".join(events[i].to_json(offset_seconds) for i in indices) + b"]}"
        headers = {contract.KEY_HEADER: self._key.reveal(), "Content-Type": "application/json",
                   "Accept": "application/json"}
        # Twice the request timeout for a batch, plus the body's own time on
        # the wire: a large queue replay on a slow line must not be cut and
        # resent whole on every attempt. The caller's own deadline still cuts it.
        timeout = body_timeout(self._timeout * 2, len(body))
        if left is not None:
            timeout = min(timeout, left())
            if timeout <= 0:
                outcome.retry.extend(indices)
                outcome.error = ErrorInfo("SDK_DEADLINE", "The flush ran out of time.")
                return
        try:
            reply = self._poster.post(self._endpoint + contract.PATH_BATCH, headers, body, timeout)  # type: ignore[attr-defined]
        except TransportError as err:
            outcome.retry.extend(indices)
            outcome.error = ErrorInfo("SDK_NETWORK_ERROR", err.message)
            return
        except Exception:  # noqa: BLE001 - a poster of the caller's own may raise anything
            # The exception's text is not used: it could carry request details.
            outcome.retry.extend(indices)
            outcome.error = ErrorInfo("SDK_NETWORK_ERROR", "The request failed.")
            return
        lowered: Mapping[str, str] = {k.lower(): v for k, v in reply.headers.items()}
        decision = classify(reply.status, lowered, reply.body, True, len(indices))
        error = ErrorInfo(decision.code or "", decision.message, decision.status, decision.request_id)
        if decision.action == ACTION_DELIVER:
            requeue = set(decision.requeue)
            dropped = {index: (code, message) for index, code, message in decision.dropped}
            for position, index in enumerate(indices):
                if position in requeue:
                    outcome.retry.append(index)
                elif position in dropped:
                    code, message = dropped[position]
                    outcome.dropped.append((index, code, message))
                else:
                    outcome.delivered.append(index)
            outcome.duplicates += decision.duplicates
            if decision.usage_warning:
                outcome.usage_warning = decision.usage_warning
            return
        if decision.action == ACTION_SPLIT:
            if len(indices) == 1:
                outcome.dropped.append((indices[0], error.code, error.message))
                return
            half = len(indices) // 2
            self._send_range(events, indices[:half], offset_seconds, outcome, left)
            self._send_range(events, indices[half:], offset_seconds, outcome, left)
            return
        if decision.action == ACTION_DROP:
            outcome.dropped.extend((index, error.code, error.message) for index in indices)
            return
        state = {ACTION_HALT: "halted", ACTION_PAUSE_PLAN: "paused_plan",
                 ACTION_PAUSE_RATE: "paused_rate"}.get(decision.action, "running")
        rest = all_retry(len(indices), state, error, decision.retry_after)
        outcome.retry.extend(indices)
        outcome.state, outcome.error, outcome.retry_after = rest.state, rest.error, rest.retry_after
