// The numbers of the shared SDK contract (contract/contract.json).
//
// A test compares every value here with the JSON, so this SDK cannot drift from
// the contract the other SDKs follow. Durations are in seconds here, as in the
// contract; the client converts them to milliseconds where it uses them.

export const KEY_REGEX = /^mts_k_[0-9a-f]{32}$/;
export const KEY_HEADER = "X-API-Key";

export const PATH_SINGLE = "/v1/events";
export const PATH_BATCH = "/v1/events/batch";
export const PATH_TIME = "/v1/time";
// Mirrored for the contract test only: this SDK does not read it (it stays small for web pages).
export const PATH_UNIT_CREATIONS = "/v1/key/unit-creations";

export const FLUSH_SIZE = 20;
export const FLUSH_INTERVAL_SECONDS = 10;
export const MAX_RETRIES = 3;
export const BACKOFF_SECONDS: readonly number[] = [1, 2, 4];
export const JITTER_LOW = 0.5;
export const JITTER_HIGH = 1.5;
export const CLOSE_TIMEOUT_SECONDS = 5;
export const REQUEST_TIMEOUT_SECONDS = 10;
export const MAX_BATCH_EVENTS = 1000;
export const MAX_BATCH_BYTES = 4718592;
export const MAX_PAYLOAD_BYTES = 1048576;
export const MAX_RESPONSE_BYTES = 1048576;
export const CLOCK_WARN_SECONDS = 30;
export const CLOCK_REMEASURE_SECONDS = 3600;
export const CLOCK_CHECK_SECONDS = 21600;
export const CLOCK_CHECK_RETRY_SECONDS = 300;
export const CLOCK_TOO_FAR_SECONDS = 300;
export const CLOCK_MAX_ROUND_TRIP_SECONDS = 30;
export const PLAN_PROBE_SECONDS = 3600;
export const RATE_LIMIT_FALLBACK_SECONDS = 60;
export const RETRY_AFTER_MAX_SECONDS = 3600;
export const USAGE_WARNING_REPEAT_SECONDS = 3600;
export const UNIT_CREATION_DELAY_SECONDS = 15;
export const UNIT_CREATION_MIN_GAP_SECONDS = 10;
export const UNIT_CREATION_MAX_IDS = 100;
export const UNIT_CREATION_MAX_PENDING = 1000;
export const UNIT_CREATION_TEXT_MAX_CHARS = 100;

export const EVENT_TYPE_REGEX = /^[A-Za-z0-9_.-]{1,100}$/;
export const DEVICE_ID_MAX_BYTES = 255;
export const EVENT_ID_REGEX = /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/;
export const MAX_FUTURE_SECONDS = 86400;
export const MAX_PAST_SECONDS = 31536000;
export const RESERVED_PAYLOAD_KEYS: readonly string[] = ["_seq", "_boot_id"];
export const SESSION_EVENT_TYPE = "sdk_session_start";

// Not in the shared contract: how long a client-time refusal waits before the
// next probe. The platform refuses a clock more than 24 hours off; waiting
// avoids one request per event while the operator fixes the clock.
export const CLOCK_RETRY_SECONDS = 60;

// Browser only. A request sent with `keepalive` outlives the page that made it, which
// is what a send in flight at the moment of a page close needs. Browsers cap the body of
// all keepalive requests in flight at 64 KiB together, and a body over the cap makes
// fetch reject at once, so only bodies up to 60,000 bytes (room for the envelope) get
// the flag, and the batch of a page that is going away is cut to that size.
export const KEEPALIVE_MAX_BYTES = 60000;

export type State = "running" | "paused_rate" | "paused_plan" | "halted" | "closed";
