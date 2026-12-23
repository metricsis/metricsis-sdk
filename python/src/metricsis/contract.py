"""The numbers of the shared SDK contract (``contract/contract.json``).

A test compares every value here with the JSON, so the Python SDK cannot drift
from the contract the other SDKs follow.
"""

from __future__ import annotations

KEY_REGEX = r"mts_k_[0-9a-f]{32}"
KEY_HEADER = "X-API-Key"

PATH_SINGLE = "/v1/events"
PATH_BATCH = "/v1/events/batch"
PATH_TIME = "/v1/time"
PATH_UNIT_CREATIONS = "/v1/key/unit-creations"

FLUSH_SIZE = 20
FLUSH_INTERVAL_SECONDS = 10.0
MAX_RETRIES = 3
BACKOFF_SECONDS = (1.0, 2.0, 4.0)
JITTER_LOW = 0.5
JITTER_HIGH = 1.5
CLOSE_TIMEOUT_SECONDS = 5.0
REQUEST_TIMEOUT_SECONDS = 10.0
MAX_BATCH_EVENTS = 1000
MAX_BATCH_BYTES = 4718592
MAX_PAYLOAD_BYTES = 1048576
MAX_RESPONSE_BYTES = 1048576
CLOCK_WARN_SECONDS = 30.0
CLOCK_REMEASURE_SECONDS = 3600.0
CLOCK_CHECK_SECONDS = 21600.0
CLOCK_CHECK_RETRY_SECONDS = 300.0
CLOCK_TOO_FAR_SECONDS = 300.0
CLOCK_MAX_ROUND_TRIP_SECONDS = 30.0
PLAN_PROBE_SECONDS = 3600.0
RATE_LIMIT_FALLBACK_SECONDS = 60.0
RETRY_AFTER_MAX_SECONDS = 3600.0
USAGE_WARNING_REPEAT_SECONDS = 3600.0
UNIT_CREATION_DELAY_SECONDS = 15.0
UNIT_CREATION_MIN_GAP_SECONDS = 10.0
UNIT_CREATION_MAX_IDS = 100
UNIT_CREATION_MAX_PENDING = 1000
UNIT_CREATION_TEXT_MAX_CHARS = 100

EVENT_TYPE_REGEX = r"[A-Za-z0-9_.-]{1,100}"
DEVICE_ID_MAX_BYTES = 255
EVENT_ID_REGEX = r"[0-7][0-9A-HJKMNP-TV-Z]{25}"
MAX_FUTURE_SECONDS = 86400
MAX_PAST_SECONDS = 31536000
RESERVED_PAYLOAD_KEYS = ("_seq", "_boot_id")
SESSION_EVENT_TYPE = "sdk_session_start"

# Not in the shared contract: how long a client-time refusal waits before the
# next probe. An older platform refuses a clock more than 24 hours off; waiting
# avoids one request per event while the operator fixes the clock.
CLOCK_RETRY_SECONDS = 60.0
