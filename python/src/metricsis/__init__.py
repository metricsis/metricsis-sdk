"""Metricsis Python SDK: send events to a Metricsis project.

    from metricsis import MetricsisClient

    client = MetricsisClient(api_key="mts_k_...")
    client.track("order_placed", device_id="erp-system", payload={"order_id": "ORD-123"})
    client.close()
"""

from ._version import __version__
from .client import FlushResult, MetricsisClient
from .errors import (
    ErrorInfo,
    MetricsisAuthError,
    MetricsisConfigError,
    MetricsisError,
    MetricsisPlanLimitError,
    MetricsisRetryableError,
    RejectedEvent,
)

__all__ = [
    "__version__",
    "ErrorInfo",
    "FlushResult",
    "MetricsisAuthError",
    "MetricsisClient",
    "MetricsisConfigError",
    "MetricsisError",
    "MetricsisPlanLimitError",
    "MetricsisRetryableError",
    "RejectedEvent",
]
