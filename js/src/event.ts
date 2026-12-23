// Building and checking one event before it enters the buffer.
//
// Every rule here mirrors a rule the server enforces, so a malformed event is refused at track() with
// a field name instead of coming back as a per-event 400. The checks are stricter
// than the server where leniency would hide a mistake.

import {
  DEVICE_ID_MAX_BYTES,
  EVENT_ID_REGEX,
  EVENT_TYPE_REGEX,
  MAX_FUTURE_SECONDS,
  MAX_PAST_SECONDS,
  MAX_PAYLOAD_BYTES,
  RESERVED_PAYLOAD_KEYS,
} from "./contract.js";

const ENCODER = new TextEncoder();

/** UTF-8 length of a string: the size the server sees, which is what its limits count. */
export function byteLength(text: string): number {
  return ENCODER.encode(text).length;
}

// A lone surrogate half cannot be encoded as UTF-8; encodeURIComponent is the one
// standard call that says so, and a regular expression for it needs lookbehind,
// which older Safari lacks.
function isWellFormed(text: string): boolean {
  try {
    encodeURIComponent(text);
    return true;
  } catch {
    return false;
  }
}

/** An event the SDK will not accept. `field` and `reason` use the same words as
 * the server's field errors. */
export class EventValidationError extends Error {
  readonly field: string;
  readonly reason: string;

  constructor(field: string, reason: string) {
    super(`${field}: ${reason.replace(/_/g, " ")}`);
    this.name = "EventValidationError";
    this.field = field;
    this.reason = reason;
  }
}

/** RFC 3339 in UTC with milliseconds, fixed width. */
export function formatTime(epochMs: number): string {
  return new Date(epochMs).toISOString();
}

/** One event held in the buffer. `timeMs` is the device clock when the event
 * happened; the learned offset is applied only when the event is sent, so an event
 * buffered before the offset was known is still corrected. */
export class BufferedEvent {
  readonly eventId: string;
  readonly eventType: string;
  readonly deviceId: string;
  readonly timeMs: number;
  readonly payloadJson: string;
  readonly deviceJson: string;
  /** Serialized size in bytes. It never changes: the time string is fixed width. */
  readonly size: number;

  constructor(eventId: string, eventType: string, deviceId: string, timeMs: number, payloadJson: string) {
    this.eventId = eventId;
    this.eventType = eventType;
    this.deviceId = deviceId;
    this.timeMs = timeMs;
    this.payloadJson = payloadJson;
    this.deviceJson = JSON.stringify(deviceId);
    this.size = byteLength(this.toJson(0));
  }

  toJson(offsetMs: number): string {
    return (
      `{"event_id":"${this.eventId}","event_type":"${this.eventType}","device_id":${this.deviceJson},` +
      `"event_time":"${formatTime(this.timeMs + offsetMs)}","payload":${this.payloadJson}}`
    );
  }
}

// Room kept for the two reserved keys the SDK appends to every payload
// (`,"_seq":<16 digits>,"_boot_id":"<32 hex>"` is 67 bytes at most).
const STAMP_RESERVE = 96;

// Set by the replacer when it meets a NUL, so encodePayload can name the refusal.
let sawNul = false;

function strictReplacer(key: string, value: unknown): unknown {
  // JSON.stringify turns NaN and Infinity into null without a word; the platform
  // would store a reading the device never had.
  if (typeof value === "number" && !Number.isFinite(value)) {
    throw new RangeError("a number is not finite");
  }
  // The server refuses a NUL in any string or key (nul_character), so the SDK does
  // too. The replacer sees every key and every string, nested ones included.
  if (key.includes("\u0000") || (typeof value === "string" && value.includes("\u0000"))) {
    sawNul = true;
  }
  if (value instanceof Map || value instanceof Set || value instanceof WeakMap || value instanceof WeakSet) {
    throw new TypeError("not JSON");
  }
  return value;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

/** Serializes the caller's payload without changing its structure (it is never
 * flattened). The reserved keys are dropped from it: the SDK owns them.
 *
 * Throws EventValidationError for anything the server would refuse: not an
 * object, not JSON, a non-finite number, a NUL, or more than the payload ceiling. */
export function encodePayload(payload: unknown): string {
  if (payload === undefined || payload === null) {
    return "{}";
  }
  if (!isPlainObject(payload)) {
    throw new EventValidationError("payload", "invalid_type");
  }
  let text: string;
  sawNul = false;
  try {
    // A null-prototype copy keeps an own "__proto__" key an ordinary key.
    const body: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const key of Object.keys(payload)) {
      if (!RESERVED_PAYLOAD_KEYS.includes(key)) {
        body[key] = payload[key];
      }
    }
    text = JSON.stringify(body, strictReplacer);
  } catch {
    throw new EventValidationError("payload", "invalid_json");
  }
  // A payload with its own toJSON can come out as anything, undefined included, and
  // one that is not an object would make the whole batch invalid JSON.
  if (typeof text !== "string" || !text.startsWith("{")) {
    throw new EventValidationError("payload", "invalid_type");
  }
  if (sawNul) {
    throw new EventValidationError("payload", "nul_character");
  }
  if (byteLength(text) + STAMP_RESERVE > MAX_PAYLOAD_BYTES) {
    throw new EventValidationError("payload", "too_large");
  }
  return text;
}

/** Appends the SDK's sequence number and boot id to an encoded payload.
 *
 * They show lost events (a gap in `_seq`) and restarts (a new `_boot_id`). They go
 * in as the last two keys, so the caller's own structure is untouched. */
export function stampPayload(raw: string, seq: number, bootId: string): string {
  const suffix = `"_seq":${seq},"_boot_id":"${bootId}"}`;
  if (raw === "{}") {
    return "{" + suffix;
  }
  return raw.slice(0, -1) + "," + suffix;
}

export function checkIdentity(eventType: unknown, deviceId: unknown): void {
  if (typeof eventType !== "string" || eventType.trim() === "") {
    throw new EventValidationError("event_type", "required");
  }
  if (!EVENT_TYPE_REGEX.test(eventType)) {
    if (eventType.length > 100) {
      throw new EventValidationError("event_type", "too_long");
    }
    throw new EventValidationError("event_type", "invalid_format");
  }
  if (typeof deviceId !== "string" || deviceId.trim() === "") {
    throw new EventValidationError("device_id", "required");
  }
  if (!isWellFormed(deviceId)) {
    throw new EventValidationError("device_id", "invalid_format");
  }
  if (byteLength(deviceId) > DEVICE_ID_MAX_BYTES) {
    throw new EventValidationError("device_id", "too_long");
  }
  if (deviceId.includes("\u0000")) {
    throw new EventValidationError("device_id", "nul_character");
  }
}

/** Returns the event time as epoch milliseconds, or `nowMs` when none is given. */
export function checkEventTime(eventTime: unknown, nowMs: number): number {
  if (eventTime === undefined || eventTime === null) {
    return nowMs;
  }
  if (!(eventTime instanceof Date)) {
    throw new EventValidationError("event_time", "invalid_type");
  }
  const ms = eventTime.getTime();
  if (!Number.isFinite(ms)) {
    throw new EventValidationError("event_time", "invalid_format");
  }
  if (ms > nowMs + MAX_FUTURE_SECONDS * 1000) {
    throw new EventValidationError("event_time", "too_far_future");
  }
  if (ms < nowMs - MAX_PAST_SECONDS * 1000) {
    throw new EventValidationError("event_time", "too_far_past");
  }
  return ms;
}

export function isEventId(value: string): boolean {
  return EVENT_ID_REGEX.test(value);
}
