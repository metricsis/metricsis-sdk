"""What one send attempt did, in the same words for both transports."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from metricsis import ErrorInfo


@dataclass
class SendOutcome:
    """The result of sending a batch of ``count`` events.

    Every index is in exactly one of ``delivered``, ``retry`` and ``dropped``.
    ``state`` is the client state the answer calls for: ``running``,
    ``paused_rate``, ``paused_plan`` or ``halted``.
    """

    delivered: List[int] = field(default_factory=list)
    retry: List[int] = field(default_factory=list)
    # (index, code, message) of events refused for good.
    dropped: List[Tuple[int, str, str]] = field(default_factory=list)
    state: str = "running"
    error: Optional[ErrorInfo] = None
    retry_after: Optional[float] = None
    duplicates: int = 0
    usage_warning: Optional[str] = None


def all_retry(count: int, state: str = "running", error: Optional[ErrorInfo] = None,
              retry_after: Optional[float] = None) -> SendOutcome:
    """Nothing was delivered and nothing was refused: keep every event."""
    return SendOutcome(retry=list(range(count)), state=state, error=error, retry_after=retry_after)
