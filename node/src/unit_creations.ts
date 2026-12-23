// The unit creation notice.
//
// An event the platform accepts (202) whose identifier names no unit makes the
// platform create the unit later, in a worker, so the 202 cannot say so. The sender
// asks GET /v1/key/unit-creations a little later and the SDK writes one
// info line per unit that was created from its events. A mistyped identifier then
// shows up as "created" instead of staying silent.
//
// The rules are the shared contract's (contract/vectors.json, unit_creations):
// every event id is asked about once, `unit_creation_delay_seconds` after it was
// accepted, requests are at least `unit_creation_min_gap_seconds` apart and carry at
// most `unit_creation_max_ids` ids. This file has a pure part (query string and
// answer reading) and a small watcher that schedules the asking.

import {
  EVENT_ID_REGEX,
  KEY_HEADER,
  PATH_UNIT_CREATIONS,
  UNIT_CREATION_DELAY_SECONDS,
  UNIT_CREATION_MAX_IDS,
  UNIT_CREATION_MAX_PENDING,
  UNIT_CREATION_MIN_GAP_SECONDS,
  UNIT_CREATION_TEXT_MAX_CHARS,
} from "./contract.js";
import type { Transport } from "./transport.js";

// Not in the contract: how many announced unit ids are remembered. Bounded so a
// long-running process cannot grow without limit; the oldest are forgotten first.
const SEEN_MAX = 10_000;
// C0, DEL and C1 (U+0080 to U+009F): an 8-bit terminal acts on U+009B as on ESC [.
const CONTROL = /[\x00-\x1f\x7f-\x9f]/g;
// The answers that mean this key will never be allowed to ask (or the platform has
// no such route): asking again would only repeat the refusal.
const STOP_STATUSES = new Set([401, 403, 404, 405]);

/** One unit the platform created from an event of ours. */
export interface CreatedUnit {
  eventId: string;
  uniqueId: string;
  unitId: string;
}

export interface UnitCreationAnswer {
  /** The key may not use this route (or the server has none): never ask again. */
  stop: boolean;
  /** The units to announce from this answer, in the answer's order, one per unit id. */
  rows: CreatedUnit[];
  /** The asked ids that appear in a kept row. */
  answered: string[];
}

/** The query string (no question mark) for a request: one `event_id` parameter per
 * id. Only ids shaped like event ids are sent. */
export function unitCreationQuery(ids: readonly string[]): string {
  return ids
    .filter((id) => EVENT_ID_REGEX.test(id))
    .map((id) => `event_id=${id}`)
    .join("&");
}

/** The line the SDK logs for one created unit. */
export function unitCreationNotice(row: CreatedUnit): string {
  return `metricsis: You sent ${row.uniqueId}. It did not exist, so it was created (event_id=${row.eventId})`;
}

/** Text from the platform made safe for a log line: control characters (a terminal
 * escape included) become spaces, the ends are trimmed, the length is capped. */
function cleanText(text: string): string {
  return Array.from(text.replace(CONTROL, " ").trim())
    .slice(0, UNIT_CREATION_TEXT_MAX_CHARS)
    .join("");
}

/** Reads an answer to a request for `asked`. Pure and total: anything unexpected is
 * an answer with no rows, never a throw. */
export function readUnitCreations(status: number, body: unknown, asked: readonly string[]): UnitCreationAnswer {
  const none: UnitCreationAnswer = { stop: false, rows: [], answered: [] };
  if (STOP_STATUSES.has(status)) {
    return { stop: true, rows: [], answered: [] };
  }
  if (status !== 200 || typeof body !== "object" || body === null || Array.isArray(body)) {
    return none;
  }
  const data = (body as Record<string, unknown>)["data"];
  if (!Array.isArray(data)) {
    return none;
  }
  const wanted = new Set(asked);
  const units = new Set<string>();
  const rows: CreatedUnit[] = [];
  const answered = new Set<string>();
  for (const item of data as unknown[]) {
    if (typeof item !== "object" || item === null || Array.isArray(item)) {
      continue;
    }
    const row = item as Record<string, unknown>;
    const eventId = row["event_id"];
    const unitId = row["unit_id"];
    const uniqueId = row["unique_id"];
    if (typeof eventId !== "string" || !wanted.has(eventId)) {
      continue;
    }
    if (typeof unitId !== "string" || unitId === "" || typeof uniqueId !== "string") {
      continue;
    }
    const text = cleanText(uniqueId);
    if (text === "" || units.has(unitId)) {
      continue;
    }
    units.add(unitId);
    answered.add(eventId);
    rows.push({ eventId, uniqueId: text, unitId });
  }
  return { stop: false, rows, answered: asked.filter((id) => answered.has(id)) };
}

/** The clock and timers the watcher uses; the client passes its own `_env`, so a
 * test controls time. Without the timer functions the real, unref'd ones are used. */
export interface WatcherEnv {
  /** Monotonic, milliseconds. */
  mono(): number;
  setTimer?(run: () => void, ms: number): unknown;
  clearTimer?(handle: unknown): void;
}

export interface WatcherSettings {
  transport: Transport;
  /** The endpoint without a trailing slash. */
  base: string;
  /** Goes in the request header only, never in a URL or a log line. */
  key: string;
  timeoutMs: number;
  /** The client's current env, read on every use (tests replace it). */
  env: () => WatcherEnv;
  info: (message: string) => void;
}

interface Waiting {
  id: string;
  dueAt: number;
}

/** Asks which of the events the client delivered created a unit, and says so.
 * It never throws, never retries, never touches the client's state or buffer: a
 * request that fails loses only its own ids. */
export class UnitCreationWatcher {
  readonly #settings: WatcherSettings;
  #waiting: Waiting[] = [];
  readonly #seen = new Set<string>();
  #timer: unknown = null;
  #timerIsReal = false;
  #lastRequestAt: number | null = null;
  #inFlight = false;
  #stopped = false;

  constructor(settings: WatcherSettings) {
    this.#settings = settings;
  }

  /** Ids of events the platform accepted just now. */
  add(ids: readonly string[]): void {
    if (this.#stopped || ids.length === 0) {
      return;
    }
    try {
      const dueAt = this.#settings.env().mono() + UNIT_CREATION_DELAY_SECONDS * 1000;
      for (const id of ids) {
        this.#waiting.push({ id, dueAt });
      }
      if (this.#waiting.length > UNIT_CREATION_MAX_PENDING) {
        this.#waiting.splice(0, this.#waiting.length - UNIT_CREATION_MAX_PENDING);
      }
      this.#arm();
    } catch {
      // The notice is a courtesy: it must never disturb delivery.
    }
  }

  /** Cancels the timer for good. A request already on the wire is not waited for
   * and its answer is ignored. */
  stop(): void {
    this.#stopped = true;
    this.#waiting = [];
    this.#disarm();
  }

  #disarm(): void {
    if (this.#timer === null) {
      return;
    }
    const handle = this.#timer;
    this.#timer = null;
    try {
      const clear = this.#settings.env().clearTimer;
      if (this.#timerIsReal || clear === undefined) {
        clearTimeout(handle as NodeJS.Timeout);
      } else {
        clear(handle);
      }
    } catch {
      // Nothing to cancel.
    }
  }

  /** Sets the one timer for the earliest moment a request may go out. */
  #arm(): void {
    this.#disarm();
    const first = this.#waiting[0];
    if (this.#stopped || this.#inFlight || first === undefined) {
      return;
    }
    const env = this.#settings.env();
    let at = first.dueAt;
    if (this.#lastRequestAt !== null) {
      at = Math.max(at, this.#lastRequestAt + UNIT_CREATION_MIN_GAP_SECONDS * 1000);
    }
    const delay = Math.max(0, at - env.mono());
    const run = (): void => {
      this.#timer = null;
      void this.#fire();
    };
    if (env.setTimer !== undefined) {
      this.#timerIsReal = false;
      this.#timer = env.setTimer(run, delay);
    } else {
      this.#timerIsReal = true;
      const real = setTimeout(run, delay);
      // A pending notice must not keep the process alive.
      real.unref();
      this.#timer = real;
    }
  }

  async #fire(): Promise<void> {
    try {
      if (this.#stopped || this.#inFlight) {
        return;
      }
      const now = this.#settings.env().mono();
      const last = this.#lastRequestAt;
      const first = this.#waiting[0];
      if (first === undefined) {
        return;
      }
      if (first.dueAt > now || (last !== null && now - last < UNIT_CREATION_MIN_GAP_SECONDS * 1000)) {
        this.#arm();
        return;
      }
      let count = 0;
      while (count < this.#waiting.length && count < UNIT_CREATION_MAX_IDS && (this.#waiting[count]?.dueAt ?? Infinity) <= now) {
        count++;
      }
      const asked = this.#waiting.splice(0, count).map((w) => w.id);
      const query = unitCreationQuery(asked);
      this.#lastRequestAt = now;
      if (query !== "") {
        this.#inFlight = true;
        try {
          await this.#ask(query, asked);
        } finally {
          this.#inFlight = false;
        }
      }
      this.#arm();
    } catch {
      // Never throws: the ids of this request are simply lost.
      this.#inFlight = false;
      try {
        this.#arm();
      } catch {
        // Nothing more to do.
      }
    }
  }

  async #ask(query: string, asked: readonly string[]): Promise<void> {
    const get = this.#settings.transport.get;
    if (get === undefined) {
      return;
    }
    let status = 0;
    let body: unknown = null;
    try {
      const response = await get.call(
        this.#settings.transport,
        `${this.#settings.base}${PATH_UNIT_CREATIONS}?${query}`,
        { Accept: "application/json", [KEY_HEADER]: this.#settings.key },
        this.#settings.timeoutMs,
      );
      status = response.status;
      body = parseJson(response.body);
    } catch {
      // A network failure: this request's ids are dropped, nothing is said.
      return;
    }
    if (this.#stopped) {
      return;
    }
    const answer = readUnitCreations(status, body, asked);
    if (answer.stop) {
      this.stop();
      return;
    }
    for (const row of answer.rows) {
      if (this.#seen.has(row.unitId)) {
        continue;
      }
      this.#seen.add(row.unitId);
      if (this.#seen.size > SEEN_MAX) {
        const oldest = this.#seen.values().next();
        if (oldest.done !== true) {
          this.#seen.delete(oldest.value);
        }
      }
      try {
        this.#settings.info(unitCreationNotice(row));
      } catch {
        // A logger that throws must not stop the other notices.
      }
    }
  }
}

function parseJson(body: Uint8Array): unknown {
  try {
    return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body)) as unknown;
  } catch {
    return null;
  }
}
