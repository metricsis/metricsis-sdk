// The client: buffer, background flush, state machine.
//
// The flow is the shared SDK contract (contract/): track() validates and
// buffers, a background loop flushes in batches (20 events or 10 seconds), failures
// are retried with exponential backoff and jitter, and what the platform answers
// decides the state: running, paused_rate (429), paused_plan (402, or a suspended
// account), halted (the key is refused) or closed.

import { EventEmitter } from "node:events";
import { randomBytes } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { inspect } from "node:util";
import { performance } from "node:perf_hooks";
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
import {
  BufferedEvent,
  checkEventTime,
  checkIdentity,
  encodePayload,
  EventValidationError,
  formatTime,
  stampPayload,
} from "./event.js";
import { DEFAULT_SPILL_MAX_BYTES, defaultSpillPath, ForeignSpillError, keyMark, LEGACY_SPILL_PATH, SpillFile } from "./persistence.js";
import { bodyTimeoutMs, classify, type Decision, HttpTransport, type Transport, TransportError } from "./transport.js";
import { UnitCreationWatcher } from "./unit_creations.js";
import { UlidFactory } from "./ulid.js";
import { VERSION } from "./version.js";

export const DEFAULT_ENDPOINT = "https://api.metricsis.com";
const DEFAULT_MAX_BUFFER_EVENTS = 10000;
const DEFAULT_MAX_BUFFER_BYTES = 32 * 1024 * 1024;
const THROTTLE_MS = 60_000;

/** Where the SDK writes what it has to say. Both console and most loggers fit. */
export interface Logger {
  debug(message: string): void;
  info(message: string): void;
  warn(message: string): void;
  error(message: string): void;
}

export interface PersistenceOptions {
  /** The spill file. Default `.metricsis/queue-<16 hex>.ndjson` under the working
   * directory, one per API key. The file belongs to the key that wrote it: a client
   * with another key neither replays nor overwrites it. */
  path?: string;
  /** Cap on the file, oldest events dropped first. Default 10 MB. */
  maxBytes?: number;
}

export interface MetricsisOptions {
  /** The project's ingest key (`mts_k_` and 32 hex characters). */
  apiKey: string;
  endpoint?: string;
  /** The device id of the one `sdk_session_start` event this client sends. */
  deviceId?: string;
  flushSize?: number;
  /** Milliseconds. */
  flushInterval?: number;
  maxRetries?: number;
  /** Milliseconds. */
  requestTimeout?: number;
  /** Milliseconds `shutdown()` and the exit drain may take. */
  shutdownTimeout?: number;
  maxBufferEvents?: number;
  maxBufferBytes?: number;
  /** Allow `http://`: the key and every event then travel unencrypted. */
  allowInsecureHttp?: boolean;
  sessionStartEvent?: boolean;
  /** Flush from a timer. Off, only `flush()` sends. */
  background?: boolean;
  /** The offline spill file; `false` keeps undelivered events in memory only. */
  persistence?: false | PersistenceOptions;
  /** Called for an event the SDK or the platform refused for good. Never gets the payload. */
  onEventRejected?: (event: RejectedEvent, error: ErrorInfo) => void;
  /** Receives warnings and errors. Default: `console`. `null` is silent. */
  logger?: Logger | null;
  /** Replaces the HTTP transport (tests, proxies). */
  transport?: Transport;
  /** Say, once per unit, when the platform created a unit from an event you sent
   * because its identifier named none. One extra GET per flush window. Default
   * `true`; `false` makes no such request. */
  unitCreationNotice?: boolean;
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

export interface StateChange {
  from: State;
  to: State;
  error?: ErrorInfo;
}

export interface MetricsisEventMap {
  /** A state that needs a person: the key was refused, the plan or the account paused ingestion, the device clock was refused. Emitted once per state and code. */
  error: [error: MetricsisError];
  /** The platform said the monthly quota is nearly used. */
  usageWarning: [text: string];
  stateChange: [change: StateChange];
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
  /** The unit creation notice's timer. Without it a real, unref'd timer is used. */
  setTimer?(run: () => void, ms: number): unknown;
  clearTimer?(handle: unknown): void;
}

/** The JSON of a clock check's answer, or null when it is not JSON. */
function parseAnswer(body: Uint8Array): unknown {
  try {
    return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body)) as unknown;
  } catch {
    return null;
  }
}

/** A span for a log line: "45 seconds", "20 minutes", "3 hours", "3.5 days". */
function readableAmount(ms: number): string {
  const [value, unit]: [number, string] =
    ms < 60_000 ? [ms / 1000, "second"] : ms < 3_600_000 ? [ms / 60_000, "minute"] : ms < 172_800_000 ? [ms / 3_600_000, "hour"] : [ms / 86_400_000, "day"];
  const rounded = Math.round(value * 10) / 10;
  return `${rounded} ${unit}${rounded === 1 ? "" : "s"}`;
}

class Stop extends Error {
  readonly error: MetricsisError;

  constructor(error: MetricsisError) {
    super(error.message);
    this.error = error;
  }
}

const OPTION_NAMES = new Set([
  "apiKey",
  "endpoint",
  "deviceId",
  "flushSize",
  "flushInterval",
  "maxRetries",
  "requestTimeout",
  "shutdownTimeout",
  "maxBufferEvents",
  "maxBufferBytes",
  "allowInsecureHttp",
  "sessionStartEvent",
  "background",
  "persistence",
  "onEventRejected",
  "logger",
  "transport",
  "unitCreationNotice",
]);

function validateEndpoint(endpoint: unknown, allowInsecure: boolean): string {
  if (typeof endpoint !== "string") {
    throw new MetricsisConfigError("endpoint must be a URL string");
  }
  let url: URL;
  try {
    url = new URL(endpoint);
  } catch {
    throw new MetricsisConfigError("endpoint is not a valid URL");
  }
  if (endpoint !== endpoint.trim()) {
    throw new MetricsisConfigError("endpoint is not a valid URL");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new MetricsisConfigError("endpoint must start with https:// (or http:// with allowInsecureHttp)");
  }
  if (url.hostname === "") {
    throw new MetricsisConfigError("endpoint has no host name");
  }
  if (url.username !== "" || url.password !== "") {
    throw new MetricsisConfigError("endpoint must not contain credentials");
  }
  if (url.search !== "" || url.hash !== "" || endpoint.includes("?") || endpoint.includes("#")) {
    throw new MetricsisConfigError("endpoint must not contain a query or a fragment");
  }
  if (url.protocol === "http:" && !allowInsecure) {
    throw new MetricsisConfigError(
      "endpoint uses http: the API key would travel unencrypted. Use https, or pass allowInsecureHttp: true if you accept that",
    );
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

function bounded(name: string, value: unknown, low: number, high: number, integer = false): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < low || value > high || (integer && !Number.isInteger(value))) {
    throw new MetricsisConfigError(`${name} must be ${integer ? "a whole number " : "a number "}between ${low} and ${high}`);
  }
  return value;
}

const CONSOLE_LOGGER: Logger = {
  debug: () => undefined,
  info: () => undefined,
  warn: (message) => console.warn(message),
  error: (message) => console.error(message),
};

const SILENT_LOGGER: Logger = {
  debug: () => undefined,
  info: () => undefined,
  warn: () => undefined,
  error: () => undefined,
};

type LogLevel = "debug" | "info" | "warn" | "error";

/** The caller's logger, made safe to call anywhere: what it throws, or rejects with,
 * must not reach track() or stop a flush. */
function safeLogger(logger: Logger): Logger {
  const call = (level: LogLevel, message: string): void => {
    try {
      const out: unknown = logger[level](message);
      if (out instanceof Promise) {
        out.catch(() => undefined);
      }
    } catch {
      // There is nowhere left to report it.
    }
  };
  return {
    debug: (message) => call("debug", message),
    info: (message) => call("info", message),
    warn: (message) => call("warn", message),
    error: (message) => call("error", message),
  };
}

/** The events a flush has taken out of the buffer and not yet decided. A shutdown that
 * runs out of time must keep these too, or the batch on the wire would be lost. */
interface Flight {
  current: BufferedEvent[];
  pending: BufferedEvent[][];
  deferred: BufferedEvent[];
}

const LIVE = new Set<WeakRef<Metricsis>>();
let exitHooked = false;

// The process is about to end because nothing else keeps it alive: give every client
// that is still open its bounded last flush (and its spill file). `process.exit()`
// skips this event: call `await client.shutdown()` first.
function hookExit(): void {
  if (exitHooked) {
    return;
  }
  exitHooked = true;
  process.on("beforeExit", () => {
    const drains: Array<Promise<void>> = [];
    for (const ref of LIVE) {
      const client = ref.deref();
      if (client === undefined) {
        LIVE.delete(ref);
        continue;
      }
      drains.push(client.shutdown().catch(() => undefined));
    }
    void Promise.all(drains);
  });
}

/** Sends events to a Metricsis project.
 *
 * The API key identifies the project: there is no project argument anywhere.
 * `track()` never throws and never waits for the network. `flush()` rejects when the
 * caller asks for certainty and the platform cannot give it.
 *
 * Delivery is effectively exactly-once inside the platform's 24 hour deduplication
 * window: every event carries an id minted when it is tracked and resent unchanged on
 * every retry. An event replayed after that window (a spill file that sat for more
 * than a day) can be stored a second time. */
export class Metricsis extends EventEmitter<MetricsisEventMap> {
  readonly #key: string;
  readonly #base: string;
  readonly #flushSize: number;
  readonly #flushIntervalMs: number;
  readonly #maxRetries: number;
  readonly #timeoutMs: number;
  readonly #shutdownMs: number;
  readonly #sessionDevice: string;
  readonly #background: boolean;
  readonly #onRejected: ((event: RejectedEvent, error: ErrorInfo) => void) | undefined;
  readonly #log: Logger;
  readonly #transport: Transport;
  readonly #ownsTransport: boolean;
  // Null when the notice is off or the transport cannot GET.
  readonly #unitWatch: UnitCreationWatcher | null;
  readonly #buffer: EventBuffer;
  readonly #clock = new ClockSync();
  readonly #ulid = new UlidFactory();
  // Set to null when the file on the path belongs to another key: that file is
  // kept as it is and this client holds undelivered events in memory only.
  #spill: SpillFile | null;
  readonly #ref: WeakRef<Metricsis>;
  readonly #bootId = randomBytes(16).toString("hex");
  readonly #throttle = new Map<string, number>();
  readonly #stats = {
    tracked: 0,
    delivered: 0,
    duplicates: 0,
    rejected: 0,
    droppedOverflow: 0,
    droppedClosed: 0,
    droppedOnClose: 0,
    retries: 0,
    flushes: 0,
    internalErrors: 0,
    spilledEvents: 0,
    replayedEvents: 0,
    replaySkipped: 0,
    droppedSpillCap: 0,
    spillErrors: 0,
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
  #lastFlushAt: number;
  #lastWarning: { text: string; at: number } | null = null;
  #spillOnDisk = false;
  #flushing: Promise<void> | null = null;
  #flight: Flight | null = null;
  // The last write or removal of the spill file; the next one waits for it.
  #storing: Promise<boolean> = Promise.resolve(true);
  #loop: Promise<void> | null = null;
  #wakePending = false;
  #wakeNow: (() => void) | null = null;
  #closingSignal: (() => void) | null = null;
  readonly #closingPromise: Promise<void>;

  /** @internal Replaceable in tests. */
  _env: Env = {
    now: () => Date.now(),
    mono: () => performance.now(),
    sleep: (ms) =>
      new Promise<void>((resolve) => {
        setTimeout(resolve, ms);
      }),
    random: () => Math.random(),
    setTimer: (run, ms) => {
      const timer = setTimeout(run, ms);
      // A pending notice must not keep the process alive.
      timer.unref();
      return timer;
    },
    clearTimer: (handle) => {
      clearTimeout(handle as NodeJS.Timeout);
    },
  };

  constructor(options: MetricsisOptions) {
    super();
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
    this.#maxRetries = bounded("maxRetries", o["maxRetries"] ?? contract.MAX_RETRIES, 0, 10, true);
    this.#timeoutMs = bounded("requestTimeout", o["requestTimeout"] ?? contract.REQUEST_TIMEOUT_SECONDS * 1000, 100, 120_000);
    this.#shutdownMs = bounded("shutdownTimeout", o["shutdownTimeout"] ?? contract.CLOSE_TIMEOUT_SECONDS * 1000, 0, 300_000);
    const eventsCap = bounded("maxBufferEvents", o["maxBufferEvents"] ?? DEFAULT_MAX_BUFFER_EVENTS, 1, 10_000_000, true);
    const bytesCap = bounded("maxBufferBytes", o["maxBufferBytes"] ?? DEFAULT_MAX_BUFFER_BYTES, 1024, 2 ** 34, true);
    if (eventsCap < this.#flushSize) {
      throw new MetricsisConfigError("maxBufferEvents must be at least flushSize");
    }
    const deviceId = o["deviceId"];
    if (deviceId !== undefined) {
      try {
        checkIdentity("x", deviceId);
      } catch (err) {
        if (err instanceof EventValidationError) {
          throw new MetricsisConfigError(err.message);
        }
        throw err;
      }
    }
    this.#sessionDevice = typeof deviceId === "string" ? deviceId : "metricsis-node";
    this.#sessionPending = o["sessionStartEvent"] !== false;
    this.#background = o["background"] !== false;
    const hook = o["onEventRejected"];
    if (hook !== undefined && typeof hook !== "function") {
      throw new MetricsisConfigError("onEventRejected must be a function");
    }
    this.#onRejected = hook as MetricsisOptions["onEventRejected"];
    const logger = o["logger"];
    this.#log = logger === null ? SILENT_LOGGER : safeLogger((logger as Logger | undefined) ?? CONSOLE_LOGGER);
    if (base.startsWith("http://")) {
      this.#warn(
        "metricsis: the endpoint uses plain http, so the API key and every event travel unencrypted (allowInsecureHttp was set)",
      );
    }
    const transport = o["transport"] as Transport | undefined;
    this.#ownsTransport = transport === undefined;
    this.#transport = transport ?? new HttpTransport(`metricsis-node/${VERSION} node/${process.versions.node}`);
    const notice = o["unitCreationNotice"];
    if (notice !== undefined && typeof notice !== "boolean") {
      throw new MetricsisConfigError("unitCreationNotice must be true or false");
    }
    this.#unitWatch =
      notice === false || logger === null || this.#transport.get === undefined
        ? null
        : new UnitCreationWatcher({
            transport: this.#transport,
            base,
            key,
            timeoutMs: this.#timeoutMs,
            env: () => this._env,
            info: (message) => this.#log.info(message),
          });
    this.#buffer = new EventBuffer(eventsCap, bytesCap);
    this.#lastFlushAt = this._env.mono();
    this.#closingPromise = new Promise<void>((resolve) => {
      this.#closingSignal = resolve;
    });

    const persistence = o["persistence"];
    if (persistence === false) {
      this.#spill = null;
    } else {
      const p = (persistence ?? {}) as PersistenceOptions;
      if (typeof p !== "object" || p === null) {
        throw new MetricsisConfigError("persistence must be false or an object");
      }
      const mark = keyMark(key);
      const spillPath = p.path ?? defaultSpillPath(mark);
      if (typeof spillPath !== "string" || spillPath === "" || spillPath.includes("\u0000")) {
        throw new MetricsisConfigError("persistence.path must be a file path");
      }
      const maxBytes = bounded("persistence.maxBytes", p.maxBytes ?? DEFAULT_SPILL_MAX_BYTES, 1024, 2 ** 30, true);
      this.#spill = new SpillFile(spillPath, maxBytes, mark);
      this.#replay();
      if (p.path === undefined) {
        this.#warnLegacySpill();
      }
    }
    this.#ref = new WeakRef(this);
    LIVE.add(this.#ref);
    hookExit();
    if (this.#buffer.length > 0) {
      this.#ensureLoop();
    }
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
   * (malformed, or the client is closed). Never throws, never waits for the
   * network. The caller's payload is not changed or kept. */
  track(eventType: string, deviceId: string, payload?: Record<string, unknown> | null, options?: TrackOptions): string | null {
    try {
      return this.#track(eventType, deviceId, payload, options?.eventTime);
    } catch {
      this.#stats.internalErrors++;
      this.#throttled("track-internal", "error", "metricsis: an internal error stopped an event from being tracked");
      return null;
    }
  }

  /** Sends everything buffered now and waits for the answer.
   *
   * Resolves when every event that was buffered at the call is delivered or dropped
   * for good. Rejects with MetricsisAuthError, MetricsisPlanLimitError or
   * MetricsisRetryableError when it cannot, after putting the undelivered events
   * back in the buffer (nothing is lost by the rejection). */
  async flush(timeoutMs?: number): Promise<FlushResult> {
    if (timeoutMs !== undefined) {
      bounded("timeoutMs", timeoutMs, 0, 3_600_000);
    }
    const deadline = timeoutMs === undefined ? null : this._env.mono() + timeoutMs;
    return this.#flush(deadline, true, false);
  }

  /** Stops the background loop and makes a last, bounded attempt to send what is
   * buffered; what could not be sent goes to the spill file when there is one. Safe
   * to call twice; `track()` afterwards returns null. */
  shutdown(timeoutMs?: number): Promise<void> {
    if (this.#closePromise === null) {
      const budget = timeoutMs === undefined ? this.#shutdownMs : bounded("timeoutMs", timeoutMs, 0, 300_000);
      this.#closePromise = this.#doShutdown(budget);
    }
    return this.#closePromise;
  }

  toJSON(): Record<string, unknown> {
    return { endpoint: this.#base, state: this.#state, buffered: this.#buffer.length };
  }

  [inspect.custom](): string {
    return `Metricsis { endpoint: '${this.#base}', state: '${this.#state}', buffered: ${this.#buffer.length} }`;
  }

  // ------------------------------------------------------------------ track

  #track(eventType: unknown, deviceId: unknown, payload: unknown, eventTime: unknown): string | null {
    if (!this.#accepting) {
      this.#stats.droppedClosed++;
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
      dropped += this.#append(contract.SESSION_EVENT_TYPE, this.#sessionDevice, this._env.now(), this.#sessionPayload())[1];
    }
    const [eventId, more] = this.#append(eventType as string, deviceId as string, moment, raw);
    dropped += more;
    this.#ensureLoop();
    this.#stats.tracked++;
    if (dropped > 0) {
      this.#stats.droppedOverflow += dropped;
      this.#throttled(
        "overflow",
        "warn",
        "metricsis: the buffer is full, the oldest events are being dropped (droppedOverflow in stats())",
      );
    }
    if (this.#buffer.length >= this.#flushSize && this.#state === "running") {
      this.#wake();
    }
    return eventId;
  }

  #sessionPayload(): string {
    return encodePayload({
      sdk: { name: "metricsis-node", version: VERSION },
      runtime: { language: "javascript", version: process.versions.node, implementation: "node", system: process.platform },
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
    this.#throttled("track-invalid", "warn", `metricsis: an event was refused at track(): ${err.field} (${err.reason})`);
    const hook = this.#onRejected;
    if (hook !== undefined) {
      const seen: RejectedEvent = {
        eventId: null,
        eventType: typeof eventType === "string" ? eventType.slice(0, 100) : "",
        deviceId: typeof deviceId === "string" ? deviceId.slice(0, 255) : "",
      };
      this.#callHook(hook, seen, { code: "SDK_VALIDATION_FAILED", message: `${err.field}: ${err.message}` });
    }
  }

  // ------------------------------------------------------------------ spill

  #replay(): void {
    const spill = this.#spill;
    if (spill === null) {
      return;
    }
    const loaded = spill.load();
    if (loaded.refused) {
      this.#stats.spillErrors++;
      this.#warn("metricsis: the spill file was not read: it is not a regular file of this user that only this user can write");
      return;
    }
    if (loaded.foreign) {
      // Replaying would send another project's events into this one; writing over
      // it would lose them. Neither: the file stays for the key that wrote it.
      this.#spill = null;
      this.#stats.spillErrors++;
      this.#warn(
        "metricsis: the spill file belongs to another API key (or was written by an older SDK version) and was not read; " +
          "undelivered events of this client are kept in memory only. Give each key its own persistence.path",
      );
      return;
    }
    let dropped = 0;
    for (const event of loaded.events) {
      dropped += this.#buffer.append(event);
    }
    this.#stats.replayedEvents += loaded.events.length;
    this.#stats.replaySkipped += loaded.skipped;
    this.#stats.droppedOverflow += dropped;
    this.#spillOnDisk = loaded.events.length > 0 || loaded.skipped > 0;
    if (loaded.skipped > 0) {
      this.#warn(`metricsis: ${loaded.skipped} line(s) of the spill file were not events and were skipped`);
    }
    if (loaded.events.length > 0) {
      this.#log.info(`metricsis: ${loaded.events.length} event(s) from an earlier run were loaded from the spill file`);
    }
  }

  // The file an SDK version before the key mark wrote by default. Its key cannot be
  // proved, so it is never replayed; saying so once lets the owner start a client with
  // the right key and an explicit path to it, or remove it.
  #warnLegacySpill(): void {
    try {
      fs.lstatSync(path.resolve(LEGACY_SPILL_PATH));
    } catch {
      return; // not there (the usual case), or not readable: nothing to say
    }
    this.#warn(
      "metricsis: .metricsis/queue.ndjson from an older SDK version was found and not replayed: which API key wrote it cannot be proved",
    );
  }

  // After a flush that could not deliver everything, what is buffered is written to
  // the spill file; after one that could, the file is removed: its events are
  // delivered. Never throws: a queue that cannot be written must not stop ingestion.
  async #afterFlush(failed: boolean): Promise<void> {
    // Once the client is closed the file holds what shutdown() saved, and a client
    // started since may own it: a flush that ends late leaves it alone. At worst an
    // event answered meanwhile is sent again and comes back as a duplicate.
    if (this.#state !== "closed") {
      await this.#store(failed ? this.#buffer.snapshot() : []);
    }
  }

  /** Makes the spill file hold `events`, or removes it when there are none. One call at
   * a time, in order, so a removal never overtakes a later save. False when the events
   * are not in the file. */
  #store(events: readonly BufferedEvent[]): Promise<boolean> {
    this.#storing = this.#storing.then(() => this.#writeSpill(events));
    return this.#storing;
  }

  async #writeSpill(events: readonly BufferedEvent[]): Promise<boolean> {
    const spill = this.#spill;
    if (spill === null) {
      return false;
    }
    try {
      if (events.length > 0) {
        const { written, dropped } = await spill.save(events);
        this.#stats.spilledEvents = written;
        this.#stats.droppedSpillCap += dropped;
        this.#spillOnDisk = written > 0;
        if (dropped > 0) {
          this.#throttled("spill-cap", "warn", "metricsis: the spill file is full, the oldest events were left out of it");
        }
      } else if (this.#spillOnDisk) {
        await spill.clear();
        this.#stats.spilledEvents = 0;
        this.#spillOnDisk = false;
      }
      return true;
    } catch (err) {
      this.#stats.spillErrors++;
      if (err instanceof ForeignSpillError) {
        // Another key wrote the path after this client started: leave its file be.
        this.#spill = null;
        this.#spillOnDisk = false;
        this.#warn(
          "metricsis: the spill file now belongs to another API key and was left as it is; " +
            "undelivered events of this client are kept in memory only. Give each key its own persistence.path",
        );
        return false;
      }
      // The error's text is not used: it names a path and a system call, not a cause the caller can act on.
      this.#throttled("spill-error", "warn", "metricsis: the spill file could not be written; undelivered events are in memory only");
      return false;
    }
  }

  // ------------------------------------------------------------------ flush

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
      let timer: NodeJS.Timeout | undefined;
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

  async #flush(deadline: number | null, explicit: boolean, interruptible: boolean): Promise<FlushResult> {
    const release = await this.#acquire(deadline);
    if (release === null) {
      if (explicit) {
        throw new MetricsisRetryableError({ code: "SDK_FLUSH_BUSY", message: "Another flush is still running; try again." });
      }
      return { delivered: 0, duplicates: 0, rejected: 0, requeued: 0, pending: this.#buffer.length };
    }
    try {
      return await this.#flushLocked(deadline, explicit, interruptible);
    } finally {
      release();
    }
  }

  async #flushLocked(deadline: number | null, explicit: boolean, interruptible: boolean): Promise<FlushResult> {
    const result: FlushResult = { delivered: 0, duplicates: 0, rejected: 0, requeued: 0, pending: 0 };
    if (this.#blocked(explicit) !== null) {
      result.pending = this.#buffer.length;
      return result;
    }
    if (this.#buffer.length > 0 && !this.#closing && this.#clock.checkDue(this._env.mono())) {
      await this.#checkClock(deadline);
    }
    const budget = this.#buffer.length;
    let taken = 0;
    // A closing client cut this flush short: what is left is shutdown()'s to send or save.
    let cut = false;
    const flight: Flight = { current: [], pending: [], deferred: [] };
    const { pending, deferred } = flight;
    this.#flight = flight;
    this.#stats.flushes++;
    const started = this._env.mono();
    try {
      for (;;) {
        this.#stopIfClosed();
        if (pending.length === 0) {
          if (taken >= budget) {
            break;
          }
          if (deadline !== null && this._env.mono() >= deadline) {
            throw new Stop(
              new MetricsisRetryableError({ code: "SDK_DEADLINE", message: "The flush ran out of time; the events stay in the buffer." }),
            );
          }
          if (interruptible && this.#closing) {
            cut = true;
            break;
          }
          const probe = this.#clock.needsProbe(this._env.mono());
          const cap = probe ? 1 : contract.MAX_BATCH_EVENTS;
          const batch = this.#buffer.take(Math.min(cap, budget - taken), contract.MAX_BATCH_BYTES);
          if (batch.length === 0) {
            break;
          }
          taken += batch.length;
          pending.push(batch);
        }
        flight.current = pending.shift() ?? [];
        await this.#send(flight.current, deadline, interruptible, result, deferred, pending);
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
        this.#throttled("flush-internal", "error", "metricsis: an internal error stopped a flush; the events stay in the buffer");
        err = new Stop(
          new MetricsisRetryableError({ code: "SDK_INTERNAL", message: "An internal error stopped the flush; the events stay in the buffer." }),
        );
      }
      const leftover: BufferedEvent[] = [...deferred, ...flight.current, ...pending.flat()];
      this.#flight = null;
      this.#requeue(leftover);
      result.requeued = leftover.length;
      result.pending = this.#buffer.length;
      this.#finishFlush(result, started);
      await this.#afterFlush(true);
      if (explicit) {
        throw err.error;
      }
      return result;
    }
    this.#flight = null;
    this.#requeue(deferred);
    result.requeued = deferred.length;
    result.pending = this.#buffer.length;
    this.#finishFlush(result, started);
    if (!cut) {
      await this.#afterFlush(deferred.length > 0);
    }
    if (deferred.length > 0 && explicit) {
      throw new MetricsisRetryableError({
        code: "QUEUE_FULL",
        message: `${deferred.length} event(s) were not queued by the platform and stay in the buffer.`,
      });
    }
    return result;
  }

  /** A flush that outlived shutdown() sends nothing more: its events were already saved
   * (or counted as lost) there. */
  #stopIfClosed(): void {
    if (this.#state === "closed") {
      throw new Stop(new MetricsisRetryableError({ code: "SDK_CLOSED", message: "The client was closed before the flush finished." }));
    }
  }

  /** The clock check: one GET /v1/time, no retries, no API key. The skew
   * is learned from the answer however far off the device is, so the first batch
   * already carries corrected times. It never throws, never changes the client's
   * state and never holds events back: without an answer the single-event probe
   * learns the offset as before, and the check is asked again after a short
   * wait. */
  async #checkClock(deadline: number | null): Promise<void> {
    const get = this.#transport.get;
    if (get === undefined) {
      return;
    }
    try {
      let timeout = this.#timeoutMs;
      if (deadline !== null) {
        timeout = Math.min(timeout, deadline - this._env.mono());
        if (timeout <= 0) {
          return;
        }
      }
      let skew: number | null = null;
      try {
        const sent = this._env.now();
        const response = await get.call(this.#transport, this.#base + contract.PATH_TIME, { Accept: "application/json" }, timeout);
        const received = this._env.now();
        if (response.status === 200) {
          skew = skewFromTimeAnswer(sent, received, parseAnswer(response.body));
        }
      } catch {
        // No answer: the fallback probe covers it.
      }
      const mono = this._env.mono();
      if (skew === null) {
        this.#clock.checkFailed(mono);
        return;
      }
      this.#clock.recordCheck(skew, mono);
      if (isTooFar(skew)) {
        // Only the measured amount is logged: no URL, key or server text.
        const where = skew > 0 ? "behind" : "ahead of";
        const zone = zoneHint(skew) ? " (or its time zone)" : "";
        this.#warn(
          `metricsis: the device's clock${zone} is ${readableAmount(Math.abs(skew))} ${where} the platform's; ` +
            `check the device's date, time and time zone. Event times are corrected by that amount`,
        );
      }
    } catch {
      try {
        this.#clock.checkFailed(this._env.mono());
      } catch {
        // The check must never stop a flush.
      }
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
      error = new MetricsisAuthError(this.#lastError ?? { code: "AUTH_INVALID_API_KEY", message: "The key was refused." });
    } else if (state === "paused_plan" && now < this.#probeAt) {
      error = new MetricsisPlanLimitError(this.#lastError ?? { code: "PLAN_LIMIT_REACHED", message: "The plan limit was reached." });
    } else if (state === "paused_rate" && now < this.#pausedUntil) {
      error = new MetricsisRetryableError(
        this.#lastError ?? { code: "ING_RATE_LIMITED", message: "Rate limited." },
        (this.#pausedUntil - now) / 1000,
      );
    } else {
      const wait = this.#clock.retryRemaining(now);
      if (wait > 0 && this.#clock.needsProbe(now)) {
        error = new MetricsisRetryableError(
          this.#lastError ?? { code: "VALIDATION_FAILED", message: "The device clock is refused." },
          wait / 1000,
        );
      }
    }
    if (error !== null && explicit) {
      throw error;
    }
    return error;
  }

  #requeue(events: BufferedEvent[]): void {
    const dropped = this.#buffer.pushFront(events);
    if (dropped > 0) {
      this.#stats.droppedOverflow += dropped;
    }
  }

  #finishFlush(result: FlushResult, started: number): void {
    this.#lastFlushAt = this._env.mono();
    this.#log.debug(
      `metricsis: flush delivered=${result.delivered} duplicates=${result.duplicates} rejected=${result.rejected} ` +
        `requeued=${result.requeued} pending=${result.pending} in ${Math.round(this.#lastFlushAt - started)} ms`,
    );
  }

  // -------------------------------------------------------------- send path

  async #send(
    events: BufferedEvent[],
    deadline: number | null,
    interruptible: boolean,
    result: FlushResult,
    deferred: BufferedEvent[],
    pending: BufferedEvent[][],
  ): Promise<void> {
    const first = events[0];
    const single = this.#clock.needsProbe(this._env.mono()) && events.length === 1 && first !== undefined;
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
    const decision = await this.#postWithRetries(path, Buffer.from(body, "utf8"), single, events.length, deadline, interruptible);
    const action = decision.action;
    if (action === "deliver") {
      this.#onDelivered(events, decision, single, result, deferred);
    } else if (action === "split" && events.length > 1) {
      const middle = Math.floor(events.length / 2);
      pending.unshift(events.slice(0, middle), events.slice(middle));
    } else if (single && first !== undefined && this.#isClockFault(first, decision)) {
      this.#clock.refused(this._env.mono(), contract.CLOCK_RETRY_SECONDS * 1000);
      const info = this.#info(decision);
      const error = new MetricsisRetryableError(info, contract.CLOCK_RETRY_SECONDS);
      this.#setLastError(
        "running",
        info,
        "error",
        `metricsis: the platform refused the device clock (more than 24 hours off); events stay buffered and the clock is probed again in ${contract.CLOCK_RETRY_SECONDS} s`,
        error,
      );
      throw new Stop(error);
    } else if (action === "drop" || action === "split") {
      this.#drop(events, decision, result);
    } else if (action === "pause_rate") {
      this.#pauseRate(decision);
    } else if (action === "pause_plan") {
      const info = this.#info(decision);
      this.#probeAt = this._env.mono() + contract.PLAN_PROBE_SECONDS * 1000;
      const error = new MetricsisPlanLimitError(info);
      this.#setLastError(
        "paused_plan",
        info,
        "warn",
        `metricsis: ingestion is paused (${info.code}): ${info.message} [request_id=${info.requestId ?? ""}]`,
        error,
      );
      throw new Stop(error);
    } else if (action === "halt") {
      const info = this.#info(decision);
      const error = new MetricsisAuthError(info);
      this.#setLastError(
        "halted",
        info,
        "error",
        `metricsis: ingestion is halted (${info.code}): ${info.message} [request_id=${info.requestId ?? ""}]. Replace the API key; events keep buffering until the buffer is full`,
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
        `metricsis: the platform could not be reached (${info.code}); ${events.length} event(s) stay in the buffer`,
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
  async #postWithRetries(
    path: string,
    body: Uint8Array,
    single: boolean,
    count: number,
    deadline: number | null,
    interruptible: boolean,
  ): Promise<Decision> {
    let last = await this.#attempt(path, body, single, count, deadline);
    for (let attempt = 0; attempt < this.#maxRetries; attempt++) {
      if (last.action !== "retry") {
        return last;
      }
      this.#stopIfClosed();
      const delay = this._backoff(attempt);
      if (deadline !== null && this._env.mono() + delay >= deadline) {
        return last;
      }
      this.#stats.retries++;
      if (interruptible) {
        if (await this.#waitInterruptibly(delay)) {
          throw new Stop(
            new MetricsisRetryableError({ code: "SDK_CLOSING", message: "The client is closing; the events stay in the buffer." }),
          );
        }
      } else {
        await this._env.sleep(delay);
      }
      last = await this.#attempt(path, body, single, count, deadline);
    }
    return last;
  }

  async #attempt(path: string, body: Uint8Array, single: boolean, count: number, deadline: number | null): Promise<Decision> {
    this.#stopIfClosed();
    const headers: Record<string, string> = {
      [contract.KEY_HEADER]: this.#key,
      "Content-Type": "application/json",
      Accept: "application/json",
    };
    if (single) {
      headers["X-Client-Time"] = formatTime(this._env.now());
    }
    // Grows with the body: a fixed timeout cut a large backlog batch on a slow
    // line every time. A flush deadline still caps it.
    let timeout = bodyTimeoutMs(this.#timeoutMs, body.length);
    if (deadline !== null) {
      timeout = Math.min(timeout, deadline - this._env.mono());
      if (timeout <= 0) {
        throw new Stop(
          new MetricsisRetryableError({ code: "SDK_DEADLINE", message: "The flush ran out of time; the events stay in the buffer." }),
        );
      }
    }
    try {
      const response = await this.#transport.post(this.#base + path, headers, body, timeout);
      return classify(response.status, response.headers, response.body, !single, count);
    } catch (err) {
      // Only a TransportError's own text is used: anything else could carry request details.
      return this.#networkFailure(err instanceof TransportError ? err.message : "The request failed.");
    }
  }

  #networkFailure(message: string): Decision {
    return {
      action: "retry",
      state: "running",
      status: 0,
      code: "SDK_NETWORK_ERROR",
      message,
      requestId: null,
      retryAfter: null,
      requeue: [],
      dropped: [],
      duplicates: 0,
      timeOffsetMs: null,
      usageWarning: null,
      clockRefused: false,
      anomalies: 0,
      fields: [],
    };
  }

  /** Waits `ms`; true when the client started closing meanwhile. The timer does not
   * keep the process alive: the exit drain flushes what is left. */
  async #waitInterruptibly(ms: number): Promise<boolean> {
    if (this.#closing) {
      return true;
    }
    let timer: NodeJS.Timeout | undefined;
    const slept = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), ms);
      timer.unref();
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
        this.#warn(
          `metricsis: the device clock is ${((decision.timeOffsetMs ?? 0) / 1000).toFixed(1)} s off the platform's; ` +
            `event times are corrected by that amount (offsetMs=${decision.timeOffsetMs})`,
        );
      }
    }
    const requeue = [...new Set(decision.requeue)].sort((a, b) => a - b);
    if (this.#unitWatch !== null) {
      // Every event the platform took, duplicates included (they cannot be told apart).
      const left = new Set<number>(requeue);
      for (const [index] of decision.dropped) {
        left.add(index);
      }
      this.#unitWatch.add(events.filter((_, index) => !left.has(index)).map((e) => e.eventId));
    }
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
    if (decision.anomalies > 0) {
      this.#throttled("anomaly", "warn", `metricsis: the platform's batch answer had ${decision.anomalies} entries the SDK could not use`);
    }
    if (decision.usageWarning) {
      this.#usageWarning(decision.usageWarning);
    }
    if (this.#state === "paused_rate" || this.#state === "paused_plan") {
      this.#log.info("metricsis: ingestion resumed");
      this.#setState("running");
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
      `metricsis: the platform refused ${events.length} event(s) for good (${info.code}): ${info.message} [request_id=${info.requestId ?? ""}]`,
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
      "info",
      `metricsis: rate limited, pausing ${Math.round(wait)} s [request_id=${info.requestId ?? ""}]`,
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

  #setState(next: State, error?: ErrorInfo): void {
    const from = this.#state;
    if (from === next || from === "closed") {
      return;
    }
    this.#state = next;
    this.#safeEmit("stateChange", error === undefined ? { from, to: next } : { from, to: next, error });
  }

  /** Records the platform's refusal; moves the state when it is not `running`; says
   * it once per state and code, in the log and (when `emit` is an error) as an
   * `error` event. */
  #setLastError(state: State, info: ErrorInfo, level: LogLevel, text: string, emit: MetricsisError | null): void {
    this.#lastError = info;
    const key = `${state}:${info.code}`;
    if (state !== "running") {
      this.#setState(state, info);
    }
    if (this.#surfaced !== key) {
      this.#surfaced = key;
      this.#log[level](text);
      if (emit !== null && this.listenerCount("error") > 0) {
        this.#safeEmit("error", emit);
      }
    }
  }

  #reportRejected(event: BufferedEvent, info: ErrorInfo): void {
    const hook = this.#onRejected;
    if (hook !== undefined) {
      this.#callHook(hook, { eventId: event.eventId, eventType: event.eventType, deviceId: event.deviceId }, info);
    }
  }

  #usageWarning(text: string): void {
    const now = this._env.mono();
    const last = this.#lastWarning;
    if (last !== null && last.text === text && now - last.at < contract.USAGE_WARNING_REPEAT_SECONDS * 1000) {
      return;
    }
    this.#lastWarning = { text, at: now };
    this.#log.info(`metricsis: usage warning from the platform: ${text}`);
    this.#safeEmit("usageWarning", text);
  }

  // A caller's listener or hook must not stop the flusher: whatever it throws, or
  // rejects with, is counted out of the way.
  #callHook(hook: (...args: never[]) => unknown, ...args: unknown[]): void {
    try {
      const out: unknown = (hook as (...a: unknown[]) => unknown)(...args);
      if (typeof out === "object" && out !== null && typeof (out as { then?: unknown }).then === "function") {
        (out as Promise<unknown>).then(undefined, () => {
          this.#throttled("hook", "error", "metricsis: the onEventRejected hook rejected");
        });
      }
    } catch {
      this.#throttled("hook", "error", "metricsis: the onEventRejected hook threw an exception");
    }
  }

  #safeEmit<K extends keyof MetricsisEventMap>(name: K, ...args: MetricsisEventMap[K]): void {
    try {
      (this.emit as (event: string, ...payload: unknown[]) => boolean)(name, ...args);
    } catch {
      this.#throttled(`listener-${String(name)}`, "error", `metricsis: a '${String(name)}' listener threw an exception`);
    }
  }

  // ------------------------------------------------------------ background

  #ensureLoop(): void {
    if (!this.#background || this.#loop !== null || !this.#accepting) {
      return;
    }
    this.#loop = this.#run();
  }

  #wake(): void {
    const now = this.#wakeNow;
    if (now === null) {
      this.#wakePending = true;
    } else {
      now();
    }
  }

  /** Waits until woken or `ms` passes. The timer does not keep the process alive. */
  #waitForWake(ms: number): Promise<void> {
    if (this.#wakePending) {
      this.#wakePending = false;
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      const timer = setTimeout(done, ms);
      timer.unref();
      this.#wakeNow = done;
      function done(): void {
        clearTimeout(timer);
        resolve();
      }
    }).finally(() => {
      this.#wakeNow = null;
    });
  }

  async #run(): Promise<void> {
    while (!this.#closing) {
      await this.#waitForWake(Math.max(this.#msUntilDue(), 1));
      if (this.#closing) {
        break;
      }
      if (this.#blockedFor() > 0 || !this.#due()) {
        continue;
      }
      try {
        await this.#flush(null, false, true);
      } catch (err) {
        if (!(err instanceof MetricsisError)) {
          this.#throttled("flusher", "error", "metricsis: the background flush failed unexpectedly");
        }
      }
      this.#lastFlushAt = this._env.mono();
    }
  }

  #due(): boolean {
    return this.#buffer.length >= this.#flushSize || this._env.mono() - this.#lastFlushAt >= this.#flushIntervalMs;
  }

  #msUntilDue(): number {
    const untilInterval = this.#lastFlushAt + this.#flushIntervalMs - this._env.mono();
    return Math.max(untilInterval, this.#blockedFor());
  }

  /** Milliseconds the state still forbids a flush attempt. */
  #blockedFor(): number {
    const now = this._env.mono();
    switch (this.#state) {
      case "halted":
        return this.#flushIntervalMs;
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
    // No request after close; ids delivered by the last flush are not asked about.
    this.#unitWatch?.stop();
    this.#closingSignal?.();
    this.#wake();
    const loop = this.#loop;
    if (loop !== null) {
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([
        loop,
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, Math.max(0, deadline - this._env.mono()));
        }),
      ]);
      clearTimeout(timer);
    }
    try {
      await this.#flush(deadline, false, false);
    } catch {
      // already logged and recorded by the state machine
    }
    // Closed before the save: from here a flush still waiting for an answer sends
    // nothing more and leaves the file alone. The events it holds have no answer yet, so
    // they are saved too; if the platform did take them, the repeat is a duplicate.
    this.#state = "closed";
    const flight = this.#flight;
    const inFlight = flight === null ? [] : [...flight.deferred, ...flight.current, ...flight.pending.flat()];
    const leftover = [...inFlight, ...this.#buffer.snapshot()];
    if (leftover.length > 0) {
      // False without a file, when the path was taken by another key, or on a failed write.
      if (await this.#store(leftover)) {
        this.#log.info(`metricsis: closed with ${leftover.length} undelivered event(s), kept in the spill file`);
      } else {
        this.#stats.droppedOnClose += leftover.length;
        this.#warn(`metricsis: closed with ${leftover.length} event(s) still undelivered`);
      }
    }
    LIVE.delete(this.#ref);
    if (this.#ownsTransport) {
      this.#transport.close?.();
    }
  }

  // ----------------------------------------------------------- housekeeping

  #warn(message: string): void {
    this.#log.warn(message);
  }

  /** Logs at most once a minute per key: a bulk path never logs per item. */
  #throttled(key: string, level: LogLevel, message: string): void {
    const now = this._env.mono();
    const last = this.#throttle.get(key);
    if (last !== undefined && now - last < THROTTLE_MS) {
      return;
    }
    this.#throttle.set(key, now);
    this.#log[level](message);
  }
}

export { Metricsis as MetricsisClient };
