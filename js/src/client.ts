// The client: buffer, background flush, state machine, page lifecycle.
//
// The flow is the shared SDK contract (contract/): track() validates and
// buffers, a timer flushes in batches (20 events or 10 seconds), failures are
// retried with exponential backoff and jitter, and what the platform answers
// decides the state: running, paused_rate (429), paused_plan (402, or a suspended
// account), halted (the key is refused) or closed.
//
// On top of that, a page has a lifetime of its own: when it is hidden or unloaded the
// client queues what it has in localStorage and sends with `fetch keepalive`, so
// the last events of a visit are not lost, and a visitor can opt out of tracking.

import { EventBuffer } from "./buffer.js";
import { ClockSync, isTooFar, skewFromTimeAnswer, zoneHint } from "./clock.js";
import * as contract from "./contract.js";
import type { State } from "./contract.js";
import {
  type ErrorInfo,
  MetricsisAuthError,
  MetricsisConfigError,
  MetricsisError,
  MetricsisPlanLimitError,
  MetricsisRetryableError,
  type RejectedEvent,
} from "./errors.js";
import { BufferedEvent, checkEventTime, checkIdentity, encodePayload, EventValidationError, formatTime, stampPayload } from "./event.js";
import {
  browserStorage,
  DEFAULT_SPILL_MAX_BYTES,
  DEFAULT_SPILL_MAX_EVENTS,
  type KeyValueStore,
  OPT_OUT_KEY,
  queueKey,
  SpillStore,
} from "./storage.js";
import { classify, type Decision, FetchTransport, parseJson, type Transport, TransportError } from "./transport.js";
import { UlidFactory } from "./ulid.js";
import { VERSION } from "./version.js";

export const DEFAULT_ENDPOINT = "https://api.metricsis.com";
const DEFAULT_MAX_BUFFER_EVENTS = 1000;
const DEFAULT_MAX_BUFFER_BYTES = 4 * 1024 * 1024;
const THROTTLE_MS = 60_000;

/** A span for the clock warning, which only ever reports more than 5 minutes:
 * "20 minutes", "3 hours", "3.5 days". */
function readableAmount(ms: number): string {
  const [value, unit]: [number, string] =
    ms < 3_600_000 ? [ms / 60_000, "minute"] : ms < 172_800_000 ? [ms / 3_600_000, "hour"] : [ms / 86_400_000, "day"];
  const rounded = Math.round(value * 10) / 10;
  return `${rounded} ${unit}${rounded === 1 ? "" : "s"}`;
}

/** Where the SDK writes what it has to say. Both console and most loggers fit. */
export interface Logger {
  warn(message: string): void;
  error(message: string): void;
}

export interface PersistenceOptions {
  /** Most events kept in localStorage, oldest dropped first. Default 200. */
  maxEvents?: number;
  /** Most bytes kept in localStorage. Default 256 KB. */
  maxBytes?: number;
}

export interface MetricsisOptions {
  /** The project's ingest key (`mts_k_` and 32 hex characters). In a browser it is public. */
  apiKey: string;
  endpoint?: string;
  flushSize?: number;
  /** Milliseconds. */
  flushInterval?: number;
  /** Allow `http://` (local development): the key and every event then travel unencrypted. */
  allowInsecureHttp?: boolean;
  sessionStartEvent?: boolean;
  /** Flush from a timer. Off, only `flush()` sends. */
  background?: boolean;
  /** The offline queue in localStorage; `false` keeps undelivered events in memory only. */
  persistence?: false | PersistenceOptions;
  /** Called for an event the SDK or the platform refused for good. Never gets the payload. */
  onEventRejected?: (event: RejectedEvent, error: ErrorInfo) => void;
  /** Called once per state that needs a person: the key was refused, the plan or the
   * account paused ingestion, the device clock was refused. */
  onError?: (error: MetricsisError) => void;
  /** Called with the platform's text when the monthly quota is nearly used. */
  onUsageWarning?: (text: string) => void;
  /** Receives warnings and errors. Default: `console`. `null` is silent. */
  logger?: Logger | null;
  /** Replaces the fetch transport (tests, a caller's own HTTP stack). */
  transport?: Transport;
}

export interface TrackOptions {
  /** When the event happened. Default: now. */
  eventTime?: Date;
}

export interface FlushResult {
  /** Events the platform accepted. */
  delivered: number;
  /** Events the platform already had (a repeat of a lost answer). */
  duplicates: number;
  /** Events dropped for good (each was also reported to `onEventRejected`). */
  rejected: number;
  /** Events put back because the platform's queue was full. */
  requeued: number;
  /** Events still buffered. */
  pending: number;
}

/** The clocks and the pause the client uses. Replaceable in tests. */
/** @internal */
export interface Env {
  /** Wall clock, epoch milliseconds. */
  now(): number;
  /** Monotonic, milliseconds. */
  mono(): number;
  sleep(ms: number): Promise<void>;
  random(): number;
}

class Stop extends Error {
  readonly error: MetricsisError;

  constructor(error: MetricsisError) {
    super(error.message);
    this.error = error;
  }
}

/** How one flush behaves. */
interface Mode {
  /** Epoch of the monotonic clock after which the flush gives up; null waits as long as it takes. */
  deadline: number | null;
  /** A caller asked: refusals are thrown to it. */
  explicit: boolean;
  /** A closing client cuts the flush short. */
  interruptible: boolean;
  /** The page is going away: small bodies, no clock probe. */
  keepalive: boolean;
}

/** The events a flush has taken out of the buffer and not yet decided. A page that is
 * unloading must queue these too, or an in-flight request that the browser cancels
 * would lose them. */
interface Flight {
  current: BufferedEvent[];
  pending: BufferedEvent[][];
  deferred: BufferedEvent[];
  /** The visitor opted out meanwhile: nothing of it is sent again or kept. */
  withdrawn: boolean;
}

const OPTION_NAMES = new Set([
  "apiKey",
  "endpoint",
  "flushSize",
  "flushInterval",
  "allowInsecureHttp",
  "sessionStartEvent",
  "background",
  "persistence",
  "onEventRejected",
  "onError",
  "onUsageWarning",
  "logger",
  "transport",
]);

function validateEndpoint(endpoint: unknown, allowInsecure: boolean): string {
  const bad = new MetricsisConfigError("endpoint must be an https URL without credentials, query or fragment");
  if (typeof endpoint !== "string" || endpoint !== endpoint.trim() || /[?#]/.test(endpoint)) {
    throw bad;
  }
  let url: URL;
  try {
    url = new URL(endpoint);
  } catch {
    throw bad;
  }
  if ((url.protocol !== "http:" && url.protocol !== "https:") || url.hostname === "" || url.username !== "" || url.password !== "") {
    throw bad;
  }
  if (url.protocol === "http:" && !allowInsecure) {
    throw new MetricsisConfigError("endpoint uses http: the API key would travel unencrypted (allowInsecureHttp: true accepts that)");
  }
  return endpoint.replace(/\/+$/, "");
}

/** Exported for the contract's vectors. Returns the key and the endpoint without a trailing slash. */
export function validateConfig(apiKey: unknown, endpoint: unknown, allowInsecure: boolean): [string, string] {
  if (typeof apiKey !== "string" || !contract.KEY_REGEX.test(apiKey)) {
    // The message never echoes what was given: a mistyped secret stays out of logs.
    throw new MetricsisConfigError("apiKey must look like mts_k_ followed by 32 lowercase hex characters");
  }
  return [apiKey, validateEndpoint(endpoint, allowInsecure)];
}

/** A failure that loses nothing: the events are back in the buffer. */
function stay(code: string, message: string): MetricsisRetryableError {
  return new MetricsisRetryableError({ code, message: message + " The events stay in the buffer." });
}

// Only if a pause has no recorded cause, which the state machine does not allow.
const PAUSED: ErrorInfo = { code: "SDK_PAUSED", message: "Ingestion is paused." };

function bounded(name: string, value: unknown, low: number, high: number, integer = false): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < low || value > high || (integer && !Number.isInteger(value))) {
    throw new MetricsisConfigError(`${name} must be ${integer ? "a whole number " : "a number "}between ${low} and ${high}`);
  }
  return value;
}

const CONSOLE_LOGGER: Logger = {
  warn: (message) => console.warn(message),
  error: (message) => console.error(message),
};

const SILENT_LOGGER: Logger = {
  warn: () => undefined,
  error: () => undefined,
};

type LogLevel = "warn" | "error";
type Timer = ReturnType<typeof setTimeout>;

// A timer must not keep a Node process alive by itself (this package also runs there).
// A browser timer is a number and has no unref.
function unref(timer: Timer): void {
  (timer as { unref?: () => void }).unref?.();
}

/** Sends events to a Metricsis project.
 *
 * The API key identifies the project: there is no project argument anywhere.
 * `track()` never throws and never waits for the network. `flush()` rejects when the
 * caller asks for certainty and the platform cannot give it.
 *
 * Delivery is effectively exactly-once inside the platform's 24 hour deduplication
 * window: every event carries an id minted when it is tracked and resent unchanged on
 * every retry. An event replayed after that window (a queue that sat in localStorage
 * for more than a day) can be stored a second time. */
export class Metricsis {
  readonly #key: string;
  readonly #base: string;
  readonly #flushSize: number;
  readonly #flushIntervalMs: number;
  readonly #background: boolean;
  readonly #onRejected: ((event: RejectedEvent, error: ErrorInfo) => void) | undefined;
  readonly #onError: ((error: MetricsisError) => void) | undefined;
  readonly #onUsage: ((text: string) => void) | undefined;
  readonly #log: Logger;
  readonly #transport: Transport;
  readonly #buffer: EventBuffer;
  readonly #clock = new ClockSync();
  readonly #ulid = new UlidFactory();
  readonly #spill: SpillStore | null;
  readonly #store: KeyValueStore | null;
  readonly #bootId: string;
  readonly #throttle = new Map<string, number>();
  readonly #stats = {
    tracked: 0,
    delivered: 0,
    duplicates: 0,
    rejected: 0,
    retries: 0,
    flushes: 0,
    internalErrors: 0,
    // Events lost without being sent: buffer full, client closed, visitor opted out.
    dropped: 0,
    queueErrors: 0,
    replayedEvents: 0,
  };

  #seq = 0;
  #sessionPending: boolean;
  #accepting = true;
  #closing = false;
  #closePromise: Promise<void> | null = null;
  #state: State = "running";
  #lastError: ErrorInfo | null = null;
  #pausedUntil = 0;
  #probeAt = 0;
  #surfaced: string | null = null;
  #lastWarning: { text: string; at: number } | null = null;
  #spillOnDisk = false;
  #optedOut = false;
  #flushing: Promise<void> | null = null;
  #flight: Flight | null = null;
  #timer: Timer | null = null;
  #closingSignal: (() => void) | null = null;
  readonly #closingPromise: Promise<void>;
  #detach: (() => void) | null = null;

  /** @internal Replaceable in tests. */
  _env: Env = {
    now: () => Date.now(),
    mono: () => (typeof performance === "object" && performance !== null ? performance.now() : Date.now()),
    sleep: (ms) =>
      new Promise<void>((resolve) => {
        setTimeout(resolve, ms);
      }),
    random: () => Math.random(),
  };

  constructor(options: MetricsisOptions) {
    if (typeof options !== "object" || options === null || Array.isArray(options)) {
      throw new MetricsisConfigError("options must be an object with at least apiKey");
    }
    for (const name of Object.keys(options)) {
      if (!OPTION_NAMES.has(name)) {
        throw new MetricsisConfigError(`unknown option "${name.slice(0, 40)}"`);
      }
    }
    const o: Record<string, unknown> = { ...options };
    const [key, base] = validateConfig(o["apiKey"], o["endpoint"] ?? DEFAULT_ENDPOINT, o["allowInsecureHttp"] === true);
    this.#key = key;
    this.#base = base;
    this.#flushSize = bounded("flushSize", o["flushSize"] ?? contract.FLUSH_SIZE, 1, contract.MAX_BATCH_EVENTS, true);
    this.#flushIntervalMs = bounded("flushInterval", o["flushInterval"] ?? contract.FLUSH_INTERVAL_SECONDS * 1000, 50, 3_600_000);
    this.#sessionPending = o["sessionStartEvent"] !== false;
    this.#background = o["background"] !== false;
    this.#onRejected = o["onEventRejected"] as MetricsisOptions["onEventRejected"];
    this.#onError = o["onError"] as MetricsisOptions["onError"];
    this.#onUsage = o["onUsageWarning"] as MetricsisOptions["onUsageWarning"];
    const logger = o["logger"];
    this.#log = logger === null ? SILENT_LOGGER : ((logger as Logger | undefined) ?? CONSOLE_LOGGER);
    if (base.startsWith("http://")) {
      this.#say("warn", "plain http: the key and events travel unencrypted");
    }
    this.#transport = (o["transport"] as Transport | undefined) ?? new FetchTransport();
    this.#buffer = new EventBuffer(DEFAULT_MAX_BUFFER_EVENTS, DEFAULT_MAX_BUFFER_BYTES);
    this.#closingPromise = new Promise<void>((resolve) => {
      this.#closingSignal = resolve;
    });
    const rand = new Uint8Array(16);
    globalThis.crypto.getRandomValues(rand);
    this.#bootId = Array.from(rand, (b) => b.toString(16).padStart(2, "0")).join("");

    // Constructing does no network I/O. Reading localStorage is local, and it is how a
    // reload finds the visitor's opt-out and the events the last page could not send.
    const persistence = o["persistence"];
    const p = (persistence ?? {}) as PersistenceOptions;
    // Checked even when there is no storage to use, so a wrong setting shows up in
    // development and not only in the browsers that have localStorage.
    const queueEvents = bounded("persistence.maxEvents", p.maxEvents ?? DEFAULT_SPILL_MAX_EVENTS, 1, 10_000, true);
    const queueBytes = bounded("persistence.maxBytes", p.maxBytes ?? DEFAULT_SPILL_MAX_BYTES, 1024, 4 * 1024 * 1024, true);
    this.#store = browserStorage();
    if (this.#store !== null) {
      this.#optedOut = this.#readOptOut();
    }
    if (persistence === false || this.#store === null) {
      this.#spill = null;
    } else {
      this.#spill = new SpillStore(this.#store, queueKey(key), queueEvents, queueBytes);
      if (this.#optedOut) {
        this.#discardQueue();
      } else {
        this.#replay();
      }
    }
    this.#attachPageHooks();
    this.#arm();
  }

  // ------------------------------------------------------------------ public

  /** `running`, `paused_rate`, `paused_plan`, `halted` or `closed`. */
  get state(): State {
    return this.#state;
  }

  /** The last thing the platform refused, with its request id. */
  get lastError(): ErrorInfo | null {
    return this.#lastError;
  }

  /** Whether this visitor has opted out. Nothing is tracked while it is true. */
  get optedOut(): boolean {
    return this.#optedOut;
  }

  stats(): Record<string, number | string | null> {
    return {
      ...this.#stats,
      state: this.#state,
      buffered: this.#buffer.length,
      bufferedBytes: this.#buffer.sizeBytes,
      clockSource: this.#clock.source,
      clockOffsetMs: this.#clock.offsetMs,
    };
  }

  /** Buffers one event and returns its id, or null when it was not accepted
   * (malformed, the visitor opted out, or the client is closed). Never throws, never
   * waits for the network. The caller's payload is not changed or kept. */
  track(eventType: string, deviceId: string, payload?: Record<string, unknown> | null, options?: TrackOptions): string | null {
    try {
      return this.#track(eventType, deviceId, payload, options?.eventTime);
    } catch {
      this.#stats.internalErrors++;
      this.#throttled("track-internal", "error", "internal error in track()");
      return null;
    }
  }

  /** Stops tracking for this visitor and forgets what was waiting to be sent. The
   * choice is kept in localStorage, so it holds after a reload and in other tabs of the
   * site; call `optIn()` to undo it. Nothing is sent after it: a request on its way is
   * aborted, though the platform may already have received it. */
  optOut(): void {
    this.#optedOut = true;
    this.#writeOptOut(true);
    this.#withdraw();
    this.#discardQueue();
  }

  /** Forgets what waits in memory and stops the flush that is running. */
  #withdraw(): void {
    this.#buffer.clear();
    this.#cancelTimer();
    if (this.#flight !== null) {
      this.#flight.withdrawn = true;
    }
    this.#transport.abort?.();
  }

  /** Allows tracking again after `optOut()`. */
  optIn(): void {
    this.#optedOut = false;
    this.#writeOptOut(false);
  }

  /** Sends everything buffered now and waits for the answer.
   *
   * Resolves when every event that was buffered at the call is delivered or dropped
   * for good. Rejects with MetricsisAuthError, MetricsisPlanLimitError or
   * MetricsisRetryableError when it cannot, after putting the undelivered events
   * back in the buffer (nothing is lost by the rejection). */
  async flush(): Promise<FlushResult> {
    return this.#flush({ deadline: null, explicit: true, interruptible: false, keepalive: false });
  }

  /** Stops the timer and makes a last, bounded attempt to send what is buffered; what
   * could not be sent goes to the localStorage queue when there is one. Safe to call
   * twice; `track()` afterwards returns null. Never rejects. */
  shutdown(timeoutMs?: number): Promise<void> {
    if (this.#closePromise === null) {
      const budget = timeoutMs === undefined ? contract.CLOSE_TIMEOUT_SECONDS * 1000 : bounded("timeoutMs", timeoutMs, 0, 300_000);
      this.#closePromise = this.#doShutdown(budget);
    }
    return this.#closePromise;
  }

  // ------------------------------------------------------------------ track

  #track(eventType: unknown, deviceId: unknown, payload: unknown, eventTime: unknown): string | null {
    if (!this.#accepting) {
      this.#stats.dropped++;
      return null;
    }
    if (this.#optedOut) {
      this.#stats.dropped++;
      return null;
    }
    let moment: number;
    let raw: string;
    try {
      checkIdentity(eventType, deviceId);
      moment = checkEventTime(eventTime, this._env.now());
      raw = encodePayload(payload);
    } catch (err) {
      if (err instanceof EventValidationError) {
        this.#rejectAtTrack(eventType, deviceId, err);
        return null;
      }
      throw err;
    }
    let dropped = 0;
    if (this.#sessionPending) {
      // One session event per client, first in the sequence: it carries the SDK and
      // runtime context so no later event has to.
      this.#sessionPending = false;
      dropped += this.#append(contract.SESSION_EVENT_TYPE, "metricsis-js", this._env.now(), this.#sessionPayload())[1];
    }
    const [eventId, more] = this.#append(eventType as string, deviceId as string, moment, raw);
    dropped += more;
    this.#stats.tracked++;
    if (dropped > 0) {
      this.#stats.dropped += dropped;
      this.#throttled(
        "overflow",
        "warn",
        "buffer full, dropping the oldest events",
      );
    }
    this.#arm(this.#buffer.length >= this.#flushSize && this.#state === "running");
    return eventId;
  }

  #sessionPayload(): string {
    return encodePayload({
      sdk: { name: "metricsis-js", version: VERSION },
      runtime: { language: "javascript", implementation: typeof document === "object" ? "browser" : "other" },
    });
  }

  #append(eventType: string, deviceId: string, moment: number, raw: string): [string, number] {
    const eventId = this.#ulid.next(this._env.now());
    const stamped = stampPayload(raw, this.#seq, this.#bootId);
    this.#seq++;
    const dropped = this.#buffer.append(new BufferedEvent(eventId, eventType, deviceId, moment, stamped));
    return [eventId, dropped];
  }

  #rejectAtTrack(eventType: unknown, deviceId: unknown, err: EventValidationError): void {
    this.#stats.rejected++;
    this.#throttled("track-invalid", "warn", `an event was refused at track(): ${err.field} (${err.reason})`);
    const hook = this.#onRejected;
    if (hook !== undefined) {
      const seen: RejectedEvent = {
        eventId: null,
        eventType: typeof eventType === "string" ? eventType.slice(0, 100) : "",
        deviceId: typeof deviceId === "string" ? deviceId.slice(0, 255) : "",
      };
      this.#callHook("onEventRejected", () => hook(seen, { code: "SDK_VALIDATION_FAILED", message: err.message }));
    }
  }

  // ------------------------------------------------------------ opt-out

  #readOptOut(): boolean {
    try {
      return this.#store?.getItem(OPT_OUT_KEY) === "1";
    } catch {
      return false;
    }
  }

  #writeOptOut(value: boolean): void {
    try {
      if (value) {
        this.#store?.setItem(OPT_OUT_KEY, "1");
      } else {
        this.#store?.removeItem(OPT_OUT_KEY);
      }
    } catch {
      // Storage refused: the choice holds for this page only, and the log says so.
      this.#stats.queueErrors++;
      this.#throttled("optout-storage", "warn", "the opt-out could not be stored; it lasts until the page closes");
    }
  }

  /** The whole stored queue goes, other tabs' events included: a visitor who opts out
   * withdraws every event that was waiting. */
  #discardQueue(): void {
    try {
      this.#store?.removeItem(queueKey(this.#key));
    } catch {
      this.#stats.queueErrors++;
    }
    this.#spillOnDisk = false;
  }

  // ------------------------------------------------------------- the queue

  #replay(): void {
    const spill = this.#spill;
    if (spill === null) {
      return;
    }
    const loaded = spill.load();
    let dropped = 0;
    for (const event of loaded.events) {
      dropped += this.#buffer.append(event);
    }
    this.#stats.replayedEvents += loaded.events.length;
        this.#stats.dropped += dropped;
    this.#spillOnDisk = loaded.events.length > 0;
    if (loaded.skipped > 0) {
      this.#say("warn", `${loaded.skipped} stored entries were not events and were skipped`);
    }
  }

  /** Writes `pending` as this tab's share of the stored queue (the events delivered
   * since are removed from it). Never throws: a queue that cannot be written must not
   * stop ingestion. False when the events are not stored. */
  #writeQueue(pending: readonly BufferedEvent[]): boolean {
    const spill = this.#spill;
    if (spill === null || this.#optedOut) {
      return false;
    }
    try {
      const { dropped } = spill.sync(pending);
      this.#spillOnDisk = pending.length > 0;
      if (dropped > 0) {
        this.#throttled("queue-cap", "warn", "stored queue full, the oldest events were left out");
      }
      return true;
    } catch {
      this.#stats.queueErrors++;
      // The error's text is not used: it names a storage quota, not a cause the caller can act on.
      this.#throttled("queue-error", "warn", "the stored queue could not be written; events are in memory only");
      return false;
    }
  }

  // After a flush that could not deliver everything, what is buffered is queued in
  // localStorage. Once something is stored, every flush brings this tab's share up to
  // date with what still has no answer, so an answer removes the events it was for and
  // nothing else (a flush that ends after shutdown() saved the queue included).
  #afterFlush(failed: boolean): void {
    if (this.#spill === null) {
      return;
    }
    if (this.#spillOnDisk || (failed && this.#buffer.length > 0)) {
      this.#writeQueue(this.#buffer.snapshot());
    }
  }

  // ------------------------------------------------------------ page hooks

  #attachPageHooks(): void {
    const doc = (globalThis as { document?: Document }).document;
    const win = (globalThis as { window?: Window }).window;
    if (typeof doc !== "object" || doc === null || typeof doc.addEventListener !== "function") {
      return;
    }
    const hide = (): void => {
      if (doc.visibilityState === "hidden") {
        this.#onPageHide();
      }
    };
    const unload = (): void => this.#onPageHide();
    const storageChanged = (event: StorageEvent): void => {
      // Another tab opted out or back in: this one follows at once.
      if (event.key === OPT_OUT_KEY) {
        this.#optedOut = this.#readOptOut();
        if (this.#optedOut) {
          this.#withdraw();
        }
      }
    };
    doc.addEventListener("visibilitychange", hide);
    win?.addEventListener?.("pagehide", unload);
    win?.addEventListener?.("storage", storageChanged);
    this.#detach = () => {
      doc.removeEventListener("visibilitychange", hide);
      win?.removeEventListener?.("pagehide", unload);
      win?.removeEventListener?.("storage", storageChanged);
    };
  }

  /** The page is hidden (a tab switch, a minimise) or unloading. Browsers run this and
   * then may freeze or kill the page, so it does two things at once: the events that
   * have no answer yet are queued in localStorage (synchronously, the only write
   * that is certain to finish), and the buffer is sent with `keepalive`, which the
   * browser completes after the page is gone. If the page lives on, the answer
   * arrives and the queue entry is removed; if it does not, the next page load finds
   * the queue and sends it again, and the platform answers a repeat as a duplicate. */
  #onPageHide(): void {
    if (!this.#accepting || this.#optedOut) {
      return;
    }
    const inFlight = this.#inFlight();
    const waiting = this.#buffer.snapshot();
    if (inFlight.length + waiting.length === 0) {
      return;
    }
    this.#writeQueue([...inFlight, ...waiting]);
    this.#flush({ deadline: null, explicit: false, interruptible: false, keepalive: true }).catch(() => undefined);
  }

  // ------------------------------------------------------------------ flush

  #inFlight(): BufferedEvent[] {
    const flight = this.#flight;
    return flight === null || flight.withdrawn ? [] : [...flight.current, ...flight.deferred, ...flight.pending.flat()];
  }

  async #acquire(deadline: number | null): Promise<(() => void) | null> {
    while (this.#flushing !== null) {
      const running = this.#flushing;
      if (deadline === null) {
        await running;
        continue;
      }
      const remaining = deadline - this._env.mono();
      if (remaining <= 0) {
        return null;
      }
      let timer: Timer | undefined;
      await Promise.race([
        running,
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, remaining);
        }),
      ]);
      clearTimeout(timer);
      if (this.#flushing !== null && this._env.mono() >= deadline) {
        return null;
      }
    }
    let release: () => void = () => undefined;
    this.#flushing = new Promise<void>((resolve) => {
      release = () => {
        this.#flushing = null;
        resolve();
      };
    });
    return release;
  }

  async #flush(mode: Mode): Promise<FlushResult> {
    const release = await this.#acquire(mode.deadline);
    if (release === null) {
      if (mode.explicit) {
        throw new MetricsisRetryableError({ code: "SDK_FLUSH_BUSY", message: "Another flush is running." });
      }
      return { delivered: 0, duplicates: 0, rejected: 0, requeued: 0, pending: this.#buffer.length };
    }
    try {
      return await this.#flushLocked(mode);
    } finally {
      release();
    }
  }

  async #flushLocked(mode: Mode): Promise<FlushResult> {
    const result: FlushResult = { delivered: 0, duplicates: 0, rejected: 0, requeued: 0, pending: 0 };
    if (this.#blocked(mode.explicit) !== null) {
      result.pending = this.#buffer.length;
      return result;
    }
    // A page that is going away, or a client that is closing, has no time for it.
    if (this.#buffer.length > 0 && !mode.keepalive && !this.#closing && this.#clock.checkDue(this._env.mono())) {
      await this.#checkClock(mode.deadline);
    }
    const budget = this.#buffer.length;
    let taken = 0;
    // A closing client cut this flush short: what is left is shutdown()'s to send or save.
    let cut = false;
    const flight: Flight = { current: [], pending: [], deferred: [], withdrawn: false };
    this.#flight = flight;
    this.#stats.flushes++;
    try {
      for (;;) {
        this.#stopIfOver(flight);
        if (flight.pending.length === 0) {
          if (taken >= budget) {
            break;
          }
          if (mode.deadline !== null && this._env.mono() >= mode.deadline) {
            throw new Stop(
              stay("SDK_DEADLINE", "The flush ran out of time."),
            );
          }
          if (mode.interruptible && this.#closing) {
            cut = true;
            break;
          }
          // The first send of a page goes alone through the single-event endpoint to
          // learn the clock offset. A page that is going away has no time for that.
          const probe = !mode.keepalive && this.#clock.needsProbe(this._env.mono());
          const cap = probe ? 1 : contract.MAX_BATCH_EVENTS;
          // Batches stay small enough for `keepalive` (see KEEPALIVE_MAX_BYTES), so that
          // whichever request is in flight when the page closes finishes after it.
          const batch = this.#buffer.take(Math.min(cap, budget - taken), contract.KEEPALIVE_MAX_BYTES);
          if (batch.length === 0) {
            break;
          }
          taken += batch.length;
          flight.pending.push(batch);
        }
        flight.current = flight.pending.shift() ?? [];
        await this.#send(flight.current, mode, result, flight);
        flight.current = [];
      }
    } catch (caught) {
      // Anything that is not a deliberate stop is a fault in the SDK or in a custom
      // transport; the events taken for this flush must not go with it.
      let err: Stop;
      if (caught instanceof Stop) {
        err = caught;
      } else {
        this.#stats.internalErrors++;
        this.#throttled("flush-internal", "error", "internal error in flush");
        err = new Stop(
          stay("SDK_INTERNAL", "An internal error stopped the flush."),
        );
      }
      const leftover: BufferedEvent[] = [...flight.deferred, ...flight.current];
      for (const chunk of flight.pending) {
        leftover.push(...chunk);
      }
      this.#flight = null;
      this.#requeue(leftover, flight);
      result.requeued = leftover.length;
      result.pending = this.#buffer.length;
      this.#afterFlush(true);
      this.#arm();
      // Events the visitor withdrew are dropped for good, which is no failure to report.
      if (mode.explicit && !flight.withdrawn) {
        throw err.error;
      }
      return result;
    }
    this.#flight = null;
    this.#requeue(flight.deferred, flight);
    result.requeued = flight.deferred.length;
    result.pending = this.#buffer.length;
    if (!cut) {
      this.#afterFlush(flight.deferred.length > 0);
    }
    this.#arm();
    if (flight.deferred.length > 0 && mode.explicit && !flight.withdrawn) {
      throw new MetricsisRetryableError({
        code: "QUEUE_FULL",
        message: `${flight.deferred.length} event(s) were not queued by the platform and stay in the buffer.`,
      });
    }
    return result;
  }

  /** Nothing more is sent once shutdown() has saved the events or the visitor opted out. */
  #stopIfOver(flight: Flight): void {
    if (this.#state === "closed" || flight.withdrawn) {
      throw new Stop(new MetricsisRetryableError({ code: "SDK_CLOSED", message: "The flush was cut short." }));
    }
  }

  /** The clock check: one GET /v1/time, no retries, no API key. The skew
   * is learned from the answer however far off the device is, so the first batch
   * already carries corrected times. It never throws, never changes the client's
   * state and never holds events back: without an answer the single-event probe
   * learns the offset as before, and the check is asked again after a short
   * wait. */
  async #checkClock(deadline: number | null): Promise<void> {
    const env = this._env;
    const transport = this.#transport;
    const timeout = Math.min(contract.REQUEST_TIMEOUT_SECONDS * 1000, deadline === null ? Infinity : deadline - env.mono());
    if (transport.get === undefined || timeout <= 0) {
      return;
    }
    try {
      let skew: number | null = null;
      try {
        const sent = env.now();
        const response = await transport.get(this.#base + contract.PATH_TIME, { Accept: "application/json" }, timeout);
        if (response.status === 200) {
          skew = skewFromTimeAnswer(sent, env.now(), parseJson(response.body));
        }
      } catch {
        // No answer: the fallback probe covers it.
      }
      if (skew === null) {
        this.#clock.checkFailed(env.mono());
        return;
      }
      this.#clock.recordCheck(skew, env.mono());
      if (isTooFar(skew)) {
        // Only the measured amount is logged: no URL, key or server text.
        this.#say(
          "warn",
          `the device's clock${zoneHint(skew) ? " (or its time zone)" : ""} is ${readableAmount(Math.abs(skew))} ` +
            `${skew > 0 ? "behind" : "ahead of"} the platform's; check the device's date, time and time zone. ` +
            "Event times are corrected by that amount",
        );
      }
    } catch {
      // The check must never stop a flush (a broken clock).
    }
  }

  /** null when a flush may go ahead. When the state forbids it: throws for an
   * explicit flush, returns the reason for a background one. */
  #blocked(explicit: boolean): MetricsisError | null {
    const now = this._env.mono();
    const state = this.#state;
    let error: MetricsisError | null = null;
    if (state === "closed") {
      return new MetricsisRetryableError({ code: "SDK_CLOSED", message: "The client is closed." });
    }
    if (state === "halted") {
      error = new MetricsisAuthError(this.#lastError ?? PAUSED);
    } else if (state === "paused_plan" && now < this.#probeAt) {
      error = new MetricsisPlanLimitError(this.#lastError ?? PAUSED);
    } else if (state === "paused_rate" && now < this.#pausedUntil) {
      error = new MetricsisRetryableError(this.#lastError ?? PAUSED, (this.#pausedUntil - now) / 1000);
    } else {
      const wait = this.#clock.retryRemaining(now);
      if (wait > 0 && this.#clock.needsProbe(now)) {
        error = new MetricsisRetryableError(this.#lastError ?? PAUSED, wait / 1000);
      }
    }
    if (error !== null && explicit) {
      throw error;
    }
    return error;
  }

  #requeue(events: BufferedEvent[], flight: Flight): void {
    if (flight.withdrawn) {
      // The visitor withdrew while these were on their way: they are not kept.
      this.#stats.dropped += events.length;
      return;
    }
    const dropped = this.#buffer.pushFront(events);
    if (dropped > 0) {
      this.#stats.dropped += dropped;
    }
  }

  // -------------------------------------------------------------- send path

  async #send(events: BufferedEvent[], mode: Mode, result: FlushResult, flight: Flight): Promise<void> {
    const first = events[0];
    const single = !mode.keepalive && this.#clock.needsProbe(this._env.mono()) && events.length === 1 && first !== undefined;
    let body: string;
    let path: string;
    if (single && first !== undefined) {
      body = first.toJson(0);
      path = contract.PATH_SINGLE;
    } else {
      const offset = this.#clock.appliedMs();
      body = `{"events":[${events.map((e) => e.toJson(offset)).join(",")}]}`;
      path = contract.PATH_BATCH;
    }
    // Every send that fits is marked keepalive, not only the last one of a page: a request
    // already in flight when the page is closed is cancelled by the browser unless it is.
    // Only a single event over the limit does not fit.
    const bytes = events.reduce((n, e) => n + e.size + 1, 14);
    const decision = await this.#postWithRetries(path, body, single, events.length, flight, {
      ...mode,
      keepalive: mode.keepalive || bytes <= contract.KEEPALIVE_MAX_BYTES,
    });
    const action = decision.action;
    if (action === "deliver") {
      this.#onDelivered(events, decision, single, result, flight.deferred);
    } else if (action === "split" && events.length > 1) {
      const middle = Math.floor(events.length / 2);
      flight.pending.unshift(events.slice(0, middle), events.slice(middle));
    } else if (single && first !== undefined && this.#isClockFault(first, decision)) {
      this.#clock.refused(this._env.mono(), contract.CLOCK_RETRY_SECONDS * 1000);
      const info = this.#info(decision);
      const error = new MetricsisRetryableError(info, contract.CLOCK_RETRY_SECONDS);
      this.#setLastError(
        "running",
        info,
        "error",
        `the platform refused the device clock (over 24 hours off); probing again in ${contract.CLOCK_RETRY_SECONDS} s`,
        error,
      );
      throw new Stop(error);
    } else if (action === "drop" || action === "split") {
      this.#drop(events, decision, result);
    } else if (action === "pause_rate") {
      this.#pauseRate(decision);
    } else if (action === "pause_plan" || action === "halt") {
      const info = this.#info(decision);
      const plan = action === "pause_plan";
      if (plan) {
        this.#probeAt = this._env.mono() + contract.PLAN_PROBE_SECONDS * 1000;
      }
      const error = plan ? new MetricsisPlanLimitError(info) : new MetricsisAuthError(info);
      this.#setLastError(
        decision.state,
        info,
        plan ? "warn" : "error",
        plan ? `paused: ${info.message}` : `halted: ${info.message}. Replace the API key`,
        error,
      );
      throw new Stop(error);
    } else {
      // a retry that ran out of attempts
      const info = this.#info(decision);
      this.#lastError = info;
      this.#throttled(
        "retry-exhausted",
        "warn",
        `the platform could not be reached (${info.code}); ${events.length} event(s) kept`,
      );
      throw new Stop(new MetricsisRetryableError(info));
    }
  }

  /** Whether a 400 on the first single send is the device clock's fault.
   *
   * The platform corrects a clock of any offset today. An older one either refuses the
   * offset itself (more than 24 hours), or, when the clock runs ahead, refuses the
   * event's time as too far in the future before it ever looks at the offset. In that
   * second case the event's time is within bounds by the device's own clock, which is how
   * it is told apart from an event whose time is bad on its own. */
  #isClockFault(probe: BufferedEvent, decision: Decision): boolean {
    // Not a drop: a 400 without a code, which the platform did not write.
    if (decision.status !== 400 || decision.action !== "drop") {
      return false;
    }
    if (decision.clockRefused) {
      return true;
    }
    return decision.fields.includes("event_time") && Math.abs(probe.timeMs - this._env.now()) <= contract.MAX_FUTURE_SECONDS * 1000;
  }

  /** One request, retried while the answer is retryable. Returns the last decision;
   * an action other than `retry` is final, a `retry` means the attempts (or the
   * deadline) ran out. */
  async #postWithRetries(path: string, body: string, single: boolean, count: number, flight: Flight, mode: Mode): Promise<Decision> {
    let last = await this.#attempt(path, body, single, count, flight, mode);
    for (let attempt = 0; attempt < contract.MAX_RETRIES; attempt++) {
      if (last.action !== "retry") {
        return last;
      }
      this.#stopIfOver(flight);
      const delay = this._backoff(attempt);
      if (mode.deadline !== null && this._env.mono() + delay >= mode.deadline) {
        return last;
      }
      this.#stats.retries++;
      if (mode.interruptible) {
        if (await this.#waitInterruptibly(delay)) {
          throw new Stop(
            stay("SDK_CLOSING", "The client is closing."),
          );
        }
      } else {
        await this._env.sleep(delay);
      }
      last = await this.#attempt(path, body, single, count, flight, mode);
    }
    return last;
  }

  async #attempt(path: string, body: string, single: boolean, count: number, flight: Flight, mode: Mode): Promise<Decision> {
    this.#stopIfOver(flight);
    const headers: Record<string, string> = {
      [contract.KEY_HEADER]: this.#key,
      "Content-Type": "application/json",
      Accept: "application/json",
    };
    if (single) {
      headers["X-Client-Time"] = formatTime(this._env.now());
    }
    let timeout = contract.REQUEST_TIMEOUT_SECONDS * 1000;
    if (mode.deadline !== null) {
      timeout = Math.min(timeout, mode.deadline - this._env.mono());
      if (timeout <= 0) {
        throw new Stop(
          stay("SDK_DEADLINE", "The flush ran out of time."),
        );
      }
    }
    try {
      const response = await this.#transport.post(this.#base + path, headers, body, timeout, mode.keepalive);
      return classify(response.status, response.headers, response.body, !single, count);
    } catch (err) {
      // Only a TransportError's own text is used: anything else could carry request details.
      return this.#networkFailure(err instanceof TransportError ? err.message : "The request failed.");
    }
  }

  #networkFailure(message: string): Decision {
    return { ...classify(0, {}, new Uint8Array(0), true, 0), code: "SDK_NETWORK_ERROR", message };
  }

  /** Waits `ms`; true when the client started closing meanwhile. */
  async #waitInterruptibly(ms: number): Promise<boolean> {
    if (this.#closing) {
      return true;
    }
    let timer: Timer | undefined;
    const slept = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), ms);
    });
    const interrupted = await Promise.race([slept, this.#closingPromise.then(() => true)]);
    clearTimeout(timer);
    return interrupted;
  }

  /** Milliseconds. Full jitter, drawn from [base/2, base*1.5]: a plant of devices
   * reconnecting after a power cut must not retry in step.
   * @internal */
  _backoff(attempt: number): number {
    const base = contract.BACKOFF_SECONDS[Math.min(attempt, contract.BACKOFF_SECONDS.length - 1)] ?? 1;
    return base * 1000 * (contract.JITTER_LOW + (contract.JITTER_HIGH - contract.JITTER_LOW) * this._env.random());
  }

  // ----------------------------------------------------------- outcomes

  #onDelivered(events: BufferedEvent[], decision: Decision, single: boolean, result: FlushResult, deferred: BufferedEvent[]): void {
    if (single) {
      const changed = this.#clock.record(decision.timeOffsetMs, this._env.mono());
      if (changed) {
        this.#say("warn", `the device clock is ${((decision.timeOffsetMs ?? 0) / 1000).toFixed(1)} s off the platform's; ` +
            `event times are corrected by that amount (offsetMs=${decision.timeOffsetMs})`,
        );
      }
    }
    const requeue = [...new Set(decision.requeue)].sort((a, b) => a - b);
    for (const index of requeue) {
      const event = events[index];
      if (event !== undefined) {
        deferred.push(event);
      }
    }
    for (const [index, code, message] of decision.dropped) {
      const event = events[index];
      if (event !== undefined) {
        this.#reportRejected(event, { code, message, status: 202, ...(decision.requestId ? { requestId: decision.requestId } : {}) });
      }
    }
    const duplicates = decision.duplicates;
    const delivered = Math.max(0, events.length - requeue.length - decision.dropped.length - duplicates);
    result.delivered += delivered;
    result.duplicates += duplicates;
    result.rejected += decision.dropped.length;
    this.#stats.delivered += delivered;
    this.#stats.duplicates += duplicates;
    this.#stats.rejected += decision.dropped.length;
    if (decision.usageWarning) {
      this.#usageWarning(decision.usageWarning);
    }
    if (this.#state === "paused_rate" || this.#state === "paused_plan") {
      this.#state = "running";
      this.#surfaced = null;
    }
  }

  #drop(events: BufferedEvent[], decision: Decision, result: FlushResult): void {
    const info = this.#info(decision);
    this.#lastError = info;
    for (const event of events) {
      this.#reportRejected(event, info);
    }
    result.rejected += events.length;
    this.#stats.rejected += events.length;
    this.#throttled(
      "drop",
      "warn",
      `the platform refused ${events.length} event(s) for good (${info.code}, request_id ${info.requestId ?? "none"}): ${info.message}`,
    );
  }

  #pauseRate(decision: Decision): never {
    const info = this.#info(decision);
    const wait = decision.retryAfter ?? contract.RATE_LIMIT_FALLBACK_SECONDS;
    this.#pausedUntil = this._env.mono() + wait * 1000;
    const error = new MetricsisRetryableError(info, wait);
    this.#setLastError(
      "paused_rate",
      info,
      "warn",
      `rate limited, pausing ${Math.round(wait)} s`,
      null,
    );
    throw new Stop(error);
  }

  #info(decision: Decision): ErrorInfo {
    return {
      code: decision.code ?? "SDK_ERROR",
      message: decision.message,
      ...(decision.status ? { status: decision.status } : {}),
      ...(decision.requestId ? { requestId: decision.requestId } : {}),
    };
  }

  /** Records the platform's refusal; moves the state when it is not `running`; says
   * it once per state and code, in the log and (when `emit` is an error) to `onError`. */
  #setLastError(state: State, info: ErrorInfo, level: LogLevel, text: string, emit: MetricsisError | null): void {
    this.#lastError = info;
    const key = `${state}:${info.code}`;
    if (state !== "running" && this.#state !== "closed") {
      this.#state = state;
    }
    if (this.#surfaced !== key) {
      this.#surfaced = key;
      this.#say(level, `${text} (${info.code}${info.requestId ? ", request_id " + info.requestId : ""})`);
      const hook = this.#onError;
      if (emit !== null && hook !== undefined) {
        this.#callHook("onError", () => hook(emit));
      }
    }
  }

  #reportRejected(event: BufferedEvent, info: ErrorInfo): void {
    const hook = this.#onRejected;
    if (hook !== undefined) {
      this.#callHook("onEventRejected", () => hook({ eventId: event.eventId, eventType: event.eventType, deviceId: event.deviceId }, info));
    }
  }

  #usageWarning(text: string): void {
    const now = this._env.mono();
    const last = this.#lastWarning;
    if (last !== null && last.text === text && now - last.at < contract.USAGE_WARNING_REPEAT_SECONDS * 1000) {
      return;
    }
    this.#lastWarning = { text, at: now };
    this.#say("warn", `usage warning from the platform: ${text}`);
    const hook = this.#onUsage;
    if (hook !== undefined) {
      this.#callHook("onUsageWarning", () => hook(text));
    }
  }

  // A caller's hook must not stop the flusher: whatever it throws, or rejects with,
  // is counted out of the way.
  #callHook(name: string, call: () => unknown): void {
    try {
      const out = call();
      if (typeof out === "object" && out !== null && typeof (out as { then?: unknown }).then === "function") {
        (out as Promise<unknown>).then(undefined, () => {
          this.#throttled(`hook-${name}`, "error", `the ${name} hook rejected`);
        });
      }
    } catch {
      this.#throttled(`hook-${name}`, "error", `the ${name} hook threw an exception`);
    }
  }

  // ------------------------------------------------------------ background

  /** Makes sure a timer will flush what is buffered: at the flush interval, at once
   * when the buffer holds a full batch, and after the pause the state imposes. */
  #arm(immediate = false): void {
    if (!this.#background || !this.#accepting || this.#optedOut || this.#buffer.length === 0 || this.#state === "halted") {
      return;
    }
    if (this.#timer !== null && !immediate) {
      return;
    }
    this.#cancelTimer();
    const delay = immediate ? 0 : this.#flushIntervalMs;
    this.#timer = setTimeout(() => {
      this.#timer = null;
      void this.#tick();
    }, Math.max(delay, this.#blockedFor()));
    unref(this.#timer);
  }

  #cancelTimer(): void {
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
  }

  async #tick(): Promise<void> {
    if (this.#closing || this.#blockedFor() > 0) {
      this.#arm();
      return;
    }
    try {
      await this.#flush({ deadline: null, explicit: false, interruptible: true, keepalive: false });
    } catch (err) {
      if (!(err instanceof MetricsisError)) {
        this.#throttled("flusher", "error", "the background flush failed unexpectedly");
      }
    }
    this.#arm();
  }

  /** Milliseconds the state still forbids a flush attempt. */
  #blockedFor(): number {
    const now = this._env.mono();
    switch (this.#state) {
      case "paused_plan":
        return Math.max(0, this.#probeAt - now);
      case "paused_rate":
        return Math.max(0, this.#pausedUntil - now);
      default:
        return this.#clock.needsProbe(now) ? this.#clock.retryRemaining(now) : 0;
    }
  }

  // ----------------------------------------------------------- shutdown

  async #doShutdown(budgetMs: number): Promise<void> {
    const deadline = this._env.mono() + budgetMs;
    this.#accepting = false;
    this.#closing = true;
    this.#closingSignal?.();
    this.#cancelTimer();
    this.#detach?.();
    this.#detach = null;
    try {
      await this.#flush({ deadline, explicit: false, interruptible: false, keepalive: false });
    } catch {
      // already logged and recorded by the state machine
    }
    // The events of a flush still waiting for an answer are kept too: if the platform did
    // take them, the repeat is a duplicate.
    const leftover = [...this.#inFlight(), ...this.#buffer.snapshot()];
    if (leftover.length > 0 && !this.#writeQueue(leftover)) {
      this.#stats.dropped += leftover.length;
      this.#say("warn", `closed with ${leftover.length} event(s) still undelivered`);
    }
    this.#state = "closed";
  }

  // ----------------------------------------------------------- housekeeping

  /** Logs at most once a minute per key: a bulk path never logs per item. */
  #throttled(key: string, level: LogLevel, message: string): void {
    const now = this._env.mono();
    const last = this.#throttle.get(key);
    if (last !== undefined && now - last < THROTTLE_MS) {
      return;
    }
    this.#throttle.set(key, now);
    this.#say(level, message);
  }

  #say(level: LogLevel, message: string): void {
    try {
      const out: unknown = this.#log[level]("metricsis: " + message);
      if (out instanceof Promise) {
        out.catch(() => undefined);
      }
    } catch {
      // A caller's logger must not reach track() or stop a flush.
    }
  }
}

export { Metricsis as MetricsisClient };
