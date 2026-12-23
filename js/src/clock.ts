// Learning and applying the device clock's offset.
//
// The server corrects event times only on the single-event endpoint and only when
// the request carries X-Client-Time. A batch gets no correction, so the SDK is the
// only place it can happen: it learns the offset and applies it to every event time
// it sends afterwards.
//
// Two ways to learn it, as in the Node SDK. The clock check (GET /v1/time) runs
// before the first send and every six hours: the skew is the server's time minus the
// midpoint of the device's own send and receive times, so it works however far off
// the device is (the single-event answer refuses a clock more than 24 hours off). The
// first single-event send stays as the fallback for when the check gets no answer, and
// remeasures every hour. Until a measurement succeeds the device clock is the only
// reference and `source` says so.
//
// All times here are milliseconds; the monotonic ones come from performance.now().

import {
  CLOCK_CHECK_RETRY_SECONDS,
  CLOCK_CHECK_SECONDS,
  CLOCK_MAX_ROUND_TRIP_SECONDS,
  CLOCK_REMEASURE_SECONDS,
  CLOCK_TOO_FAR_SECONDS,
  CLOCK_WARN_SECONDS,
} from "./contract.js";

// 2020-01-01 and 2200-01-01 UTC: a time outside them is not a real clock reading.
const MIN_UNIX_MS = 1_577_836_800_000;
const MAX_UNIX_MS = 7_258_118_400_000;
const HOUR_MS = 3_600_000;
const TOO_FAR_MS = CLOCK_TOO_FAR_SECONDS * 1000;

/** The device clock's skew from the platform's, in milliseconds (positive: the
 * device is behind), from the answer to GET /v1/time. null when the answer cannot
 * be trusted: the round trip is negative (the wall clock stepped) or too long to
 * place the server's reading in it, or `unix_ms` is not a whole number of a real
 * date. Pure, so the shared vectors can drive it. */
export function skewFromTimeAnswer(sentMs: number, receivedMs: number, body: unknown): number | null {
  const roundTrip = receivedMs - sentMs;
  // Written as "not inside" so a NaN from either reading is refused too.
  if (!(roundTrip >= 0 && roundTrip <= CLOCK_MAX_ROUND_TRIP_SECONDS * 1000)) {
    return null;
  }
  // A primitive or an array answers undefined here, which the integer test refuses.
  const unixMs = (body as { data?: { unix_ms?: unknown } } | null | undefined)?.data?.unix_ms;
  if (typeof unixMs !== "number" || !Number.isInteger(unixMs) || unixMs < MIN_UNIX_MS || unixMs >= MAX_UNIX_MS) {
    return null;
  }
  return unixMs - Math.floor((sentMs + receivedMs) / 2);
}

/** Whether a skew is large enough to tell the user about. */
export function isTooFar(skewMs: number): boolean {
  return Math.abs(skewMs) > TOO_FAR_MS;
}

/** Whether a skew is a whole number of hours (1 to 26) within the too-far margin:
 * the usual signature of a wrong time zone setting rather than a drifting clock.
 * The nearest whole hour is the only candidate, because the margin is far less
 * than half an hour. */
export function zoneHint(skewMs: number): boolean {
  const size = Math.abs(skewMs);
  const hours = Math.round(size / HOUR_MS);
  return hours >= 1 && hours <= 26 && Math.abs(size - hours * HOUR_MS) <= TOO_FAR_MS;
}

export class ClockSync {
  private offsetMs_: number | null = null;
  private measuredAt: number | null = null;
  private retryAt = 0;
  // Whether the stored measurement came from the clock check, and when the next
  // check is due (minus infinity: none has run yet).
  private fromCheck = false;
  private nextCheckAt = -Infinity;

  private readonly warnMs = CLOCK_WARN_SECONDS * 1000;
  private readonly remeasureMs = CLOCK_REMEASURE_SECONDS * 1000;

  get offsetMs(): number | null {
    return this.offsetMs_;
  }

  /** "server" once an offset was measured, else "device". */
  get source(): "device" | "server" {
    return this.offsetMs_ === null ? "device" : "server";
  }

  /** The correction added to event times: zero until measured, and zero while the
   * device clock is within the warning threshold of the server's. */
  appliedMs(): number {
    if (this.offsetMs_ === null) {
      return 0;
    }
    return Math.abs(this.offsetMs_) > this.warnMs ? this.offsetMs_ : 0;
  }

  /** Whether the single-event probe should run. A measurement made by the clock
   * check holds for the check's own period, so no probe follows a good check. */
  needsProbe(monotonicMs: number): boolean {
    if (this.measuredAt === null) {
      return true;
    }
    return monotonicMs - this.measuredAt >= (this.fromCheck ? CLOCK_CHECK_SECONDS * 1000 : this.remeasureMs);
  }

  /** Stores a measurement; returns true when it newly turns the correction on or
   * changes it, so the caller can log once. `check` marks one made by the clock
   * check, whose next run is then a full period away. */
  record(offsetMs: number | null, monotonicMs: number, check = false): boolean {
    const before = this.appliedMs();
    this.offsetMs_ = offsetMs === null ? 0 : offsetMs;
    this.measuredAt = monotonicMs;
    this.retryAt = 0;
    this.fromCheck = check;
    if (check) {
      this.nextCheckAt = monotonicMs + CLOCK_CHECK_SECONDS * 1000;
    }
    const after = this.appliedMs();
    return after !== before && after !== 0;
  }

  /** Stores the skew a clock check measured (see `record`). */
  recordCheck(skewMs: number, monotonicMs: number): boolean {
    return this.record(skewMs, monotonicMs, true);
  }

  /** True when no clock check has run yet or the next one is due. */
  checkDue(monotonicMs: number): boolean {
    return this.nextCheckAt <= monotonicMs;
  }

  /** The check got no answer: try again after the short retry period. */
  checkFailed(monotonicMs: number): void {
    this.nextCheckAt = monotonicMs + CLOCK_CHECK_RETRY_SECONDS * 1000;
  }

  /** The server refused the client time (offset beyond 24 hours): probe again
   * after `retryMs` rather than on every event. */
  refused(monotonicMs: number, retryMs: number): void {
    this.retryAt = monotonicMs + retryMs;
  }

  retryRemaining(monotonicMs: number): number {
    return Math.max(0, this.retryAt - monotonicMs);
  }
}
