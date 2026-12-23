// The browser's offline queue: events that could not be delivered, kept in
// localStorage so a reload, a closed tab or a crash does not lose them.
//
// The queue is one JSON value under one key. The key is derived from the API key by
// a short hash (never the key itself), so two clients on one page with different
// keys (different projects) never replay each other's events into the wrong project.
// The value holds event data and never the API key.
//
// Several tabs of one site share the value. A tab only ever removes the events it
// put there or loaded from there (`touched`) and keeps the rest, so a second tab
// writing its own undelivered events does not wipe the first tab's. Two tabs that
// load the same events both send them; the platform answers the second as a duplicate
// because the ids are the same. Reads and writes are not locked across tabs: two
// tabs failing at the very same instant can overwrite each other. That is documented.
//
// Everything here is best effort: storage can be missing (private modes, blocked by
// the user, a server-side runtime) or full, and an SDK that cannot write its queue
// must not stop the page from working.

import { EVENT_ID_REGEX, MAX_PAYLOAD_BYTES } from "./contract.js";
import { BufferedEvent, byteLength, checkIdentity, EventValidationError } from "./event.js";

export const DEFAULT_SPILL_MAX_EVENTS = 200;
export const DEFAULT_SPILL_MAX_BYTES = 256 * 1024;
export const OPT_OUT_KEY = "metricsis:opt-out";

const FORMAT_VERSION = 1;
// Per event, what the stored form adds to the wire form (keys and punctuation).
const STORED_OVERHEAD = 48;

/** The part of the Storage interface the SDK uses. */
export interface KeyValueStore {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

/** localStorage when the page may use it, else null. Reading the property alone can
 * throw (a blocked-storage browser setting), and a quota-less private mode throws on
 * the first write, so both are tried once. */
export function browserStorage(): KeyValueStore | null {
  try {
    const store = (globalThis as { localStorage?: KeyValueStore }).localStorage;
    if (store === undefined || store === null) {
      return null;
    }
    const probe = "metricsis:probe";
    store.setItem(probe, "1");
    store.removeItem(probe);
    return store;
  } catch {
    return null;
  }
}

/** A 32-bit FNV-1a of the API key as eight hex characters. It only separates queues;
 * 32 bits of a 128-bit secret is no way to recover it. */
export function queueKey(apiKey: string): string {
  let hash = 0x811c9dc5;
  for (let i = 0; i < apiKey.length; i++) {
    hash ^= apiKey.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return `metricsis:queue:v${FORMAT_VERSION}:${hash.toString(16).padStart(8, "0")}`;
}

export interface LoadResult {
  events: BufferedEvent[];
  /** Entries that were not a valid event (corrupt value, a bad field). */
  skipped: number;
}

export interface SyncResult {
  written: number;
  /** Events the caps left out of the stored queue, oldest first. */
  dropped: number;
}

function parseEvent(entry: unknown): BufferedEvent | null {
  if (typeof entry !== "object" || entry === null || Array.isArray(entry)) {
    return null;
  }
  const { id, type, device, ts, payload } = entry as Record<string, unknown>;
  if (typeof id !== "string" || !EVENT_ID_REGEX.test(id)) {
    return null;
  }
  if (typeof ts !== "number" || !Number.isSafeInteger(ts) || ts < 0 || ts > 8.64e15) {
    return null;
  }
  if (typeof payload !== "object" || payload === null || Array.isArray(payload)) {
    return null;
  }
  try {
    checkIdentity(type, device);
  } catch (err) {
    if (err instanceof EventValidationError) {
      return null;
    }
    throw err;
  }
  const payloadJson = JSON.stringify(payload);
  if (byteLength(payloadJson) > MAX_PAYLOAD_BYTES) {
    return null;
  }
  return new BufferedEvent(id, type as string, device as string, ts, payloadJson);
}

export class SpillStore {
  /** Ids this tab loaded from the queue or wrote to it: the only ones it removes. */
  private readonly touched = new Set<string>();

  constructor(
    private readonly store: KeyValueStore,
    private readonly key: string,
    private readonly maxEvents: number,
    private readonly maxBytes: number,
  ) {}

  /** Every valid event in the stored queue, oldest first. The tab takes ownership of
   * them (it will remove them once delivered). Never throws. */
  load(): LoadResult {
    const stored = this.read();
    for (const event of stored.events) {
      this.touched.add(event.eventId);
    }
    return stored;
  }

  /** Makes the stored queue "the other tabs' events plus `pending`". Events this tab
   * knows about that are no longer pending (delivered, or dropped for good) leave the
   * queue; with nothing left the value is removed. Throws when storage refuses the
   * write; the caller counts that. */
  sync(pending: readonly BufferedEvent[]): SyncResult {
    const others = this.read().events.filter((event) => !this.touched.has(event.eventId));
    for (const event of pending) {
      this.touched.add(event.eventId);
    }
    // Ids are ULIDs: sorting them is sorting by when they were minted.
    const merged = others.concat(pending).sort((a, b) => +(a.eventId > b.eventId) - +(a.eventId < b.eventId));
    let start = 0;
    let bytes = 0;
    for (const event of merged) {
      bytes += event.size + STORED_OVERHEAD;
    }
    while (start < merged.length && (merged.length - start > this.maxEvents || bytes > this.maxBytes)) {
      const old = merged[start];
      bytes -= (old?.size ?? 0) + STORED_OVERHEAD;
      start++;
    }
    const kept = merged.slice(start);
    if (kept.length === 0) {
      this.store.removeItem(this.key);
    } else {
      const entries = kept.map(
        (e) => `{"id":"${e.eventId}","type":"${e.eventType}","device":${e.deviceJson},"ts":${e.timeMs},"payload":${e.payloadJson}}`,
      );
      this.store.setItem(this.key, `{"v":${FORMAT_VERSION},"events":[${entries.join(",")}]}`);
    }
    return { written: kept.length, dropped: start };
  }

  private read(): LoadResult {
    let raw: string | null;
    try {
      raw = this.store.getItem(this.key);
    } catch {
      raw = null;
    }
    if (raw === null) {
      return { events: [], skipped: 0 };
    }
    let list: { v?: unknown; events?: unknown } | null = null;
    try {
      list = JSON.parse(raw) as { v?: unknown; events?: unknown } | null;
    } catch {
      // not JSON: skipped below
    }
    if (typeof list !== "object" || list === null || list.v !== FORMAT_VERSION || !Array.isArray(list.events)) {
      return { events: [], skipped: 1 };
    }
    const events: BufferedEvent[] = [];
    let skipped = 0;
    // The value is untrusted (any script of the same origin can write it), so it is
    // read with the same checks as track() and bounded by the same caps.
    for (const entry of (list.events as unknown[]).slice(0, this.maxEvents * 2)) {
      const event = parseEvent(entry);
      if (event === null) {
        skipped++;
      } else {
        events.push(event);
      }
    }
    return { events, skipped };
  }
}
