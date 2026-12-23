// Errors and the value objects the SDK hands to callers.
//
// Nothing in this module ever holds the API key: an exception that reaches a log
// or an error tracker must not be able to leak it.

/** What the platform (or the SDK itself) said went wrong: code, message and
 * request id only, the three things support can act on. */
export interface ErrorInfo {
  readonly code: string;
  readonly message: string;
  readonly status?: number;
  readonly requestId?: string;
}

/** An event the SDK gave up on. The payload is deliberately not included:
 * callers correlate by `eventId` (null when the event never got one). */
export interface RejectedEvent {
  readonly eventId: string | null;
  readonly eventType: string;
  readonly deviceId: string;
}

/** Base class. `error.message` is the code and the message, nothing else. */
export class MetricsisError extends Error {
  readonly info: ErrorInfo;

  constructor(info: ErrorInfo) {
    super(`${info.code}: ${info.message}`);
    this.name = "MetricsisError";
    this.info = info;
  }

  get code(): string {
    return this.info.code;
  }

  get status(): number | undefined {
    return this.info.status;
  }

  get requestId(): string | undefined {
    return this.info.requestId;
  }
}

/** The configuration is wrong: thrown by the constructor, before any I/O. */
export class MetricsisConfigError extends MetricsisError {
  constructor(message: string) {
    super({ code: "SDK_CONFIG_INVALID", message });
    this.name = "MetricsisConfigError";
  }
}

/** 401 or 403: the key is missing, unknown, revoked, expired or lacks the scope.
 * Retrying cannot help; the key must be replaced. */
export class MetricsisAuthError extends MetricsisError {
  constructor(info: ErrorInfo) {
    super(info);
    this.name = "MetricsisAuthError";
  }
}

/** 402, or a suspended account: the plan or the account refuses ingestion until
 * the period resets, the plan changes or an administrator acts. */
export class MetricsisPlanLimitError extends MetricsisError {
  constructor(info: ErrorInfo) {
    super(info);
    this.name = "MetricsisPlanLimitError";
  }
}

/** Network failure, 429 or 5xx that outlasted the retries. Nothing was lost: the
 * events are back in the buffer. `retryAfter` (seconds) is set on a 429. */
export class MetricsisRetryableError extends MetricsisError {
  readonly retryAfter: number | undefined;

  constructor(info: ErrorInfo, retryAfter?: number) {
    super(info);
    this.name = "MetricsisRetryableError";
    this.retryAfter = retryAfter;
  }
}
