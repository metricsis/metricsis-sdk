"""Errors and the value objects the SDK hands to callers.

Nothing in this module ever holds the API key: an exception that reaches a log
or an error tracker must not be able to leak it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class ErrorInfo:
    """What the platform (or the SDK itself) said went wrong: code, message and
    request id only, the three things support can act on."""

    code: str
    message: str
    status: Optional[int] = None
    request_id: Optional[str] = None


@dataclass(frozen=True)
class RejectedEvent:
    """An event the SDK gave up on. The payload is deliberately not included:
    callers correlate by ``event_id`` (``None`` when the event never got one)."""

    event_id: Optional[str]
    event_type: str
    device_id: str


class MetricsisError(Exception):
    """Base class. ``str(error)`` is the code and the message, nothing else."""

    def __init__(self, info: ErrorInfo) -> None:
        super().__init__("%s: %s" % (info.code, info.message))
        self.info = info

    @property
    def code(self) -> str:
        return self.info.code

    @property
    def message(self) -> str:
        return self.info.message

    @property
    def status(self) -> Optional[int]:
        return self.info.status

    @property
    def request_id(self) -> Optional[str]:
        return self.info.request_id


class MetricsisConfigError(MetricsisError, ValueError):
    """The configuration is wrong: raised by the constructor, before any I/O."""

    def __init__(self, message: str) -> None:
        super().__init__(ErrorInfo(code="SDK_CONFIG_INVALID", message=message))


class MetricsisAuthError(MetricsisError):
    """401 or 403: the key is missing, unknown, revoked, expired or lacks the
    scope. Retrying cannot help; the key must be replaced."""


class MetricsisPlanLimitError(MetricsisError):
    """402, or a suspended account: the plan or the account refuses ingestion
    until the period resets, the plan changes or an administrator acts."""


class MetricsisRetryableError(MetricsisError):
    """Network failure, 429 or 5xx that outlasted the retries. Nothing was
    lost: the events are back in the buffer. ``retry_after`` is set on a 429."""

    def __init__(self, info: ErrorInfo, retry_after: Optional[float] = None) -> None:
        super().__init__(info)
        self.retry_after = retry_after
