"""Metricsis for the Raspberry Pi: the Python SDK plus MQTT, a durable disk queue
and what a device that runs unattended needs.

    from metricsis_pi import DeviceClient

    client = DeviceClient(api_key="mts_k_...", queue_dir="/var/lib/metricsis-agent/queue")
    client.track("temp_reading", {"temp_c": 21.4})
    client.close()
"""

from metricsis import (
    ErrorInfo,
    MetricsisAuthError,
    MetricsisConfigError,
    MetricsisError,
    MetricsisPlanLimitError,
    MetricsisRetryableError,
    RejectedEvent,
)

from ._version import __version__
from .client import DeviceClient, FlushResult
from .diskqueue import DiskQueue, QueueLockedError, QueueRefusedError, key_mark
from .mqtt import MQTTTransport
from .topic import TopicError

__all__ = [
    "__version__",
    "DeviceClient",
    "DiskQueue",
    "ErrorInfo",
    "FlushResult",
    "MQTTTransport",
    "MetricsisAuthError",
    "MetricsisConfigError",
    "MetricsisError",
    "MetricsisPlanLimitError",
    "MetricsisRetryableError",
    "QueueLockedError",
    "QueueRefusedError",
    "RejectedEvent",
    "TopicError",
    "key_mark",
]
