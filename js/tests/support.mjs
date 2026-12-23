// Shared helpers for the tests: the contract files, a scripted transport, and a fake
// page (document, window, localStorage) so the browser behaviour can be driven from Node.
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { Metricsis } from "../dist/esm/index.js";

const here = dirname(fileURLToPath(import.meta.url));
export const CONTRACT_DIR = join(here, "..", "..", "contract");
export const KEY = "mts_k_" + "0123456789abcdef".repeat(2);
export const OTHER_KEY = "mts_k_" + "fedcba9876543210".repeat(2);
export const T0 = 1_800_000_000; // seconds
export const BASE = "https://api.example.test";

/** Replaces {"$repeat": [text, count]} with the repeated text, recursively. */
export function expand(value) {
  if (Array.isArray(value)) {
    return value.map(expand);
  }
  if (value !== null && typeof value === "object") {
    const keys = Object.keys(value);
    if (keys.length === 1 && keys[0] === "$repeat") {
      const [text, count] = value.$repeat;
      return text.repeat(count);
    }
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, expand(v)]));
  }
  return value;
}

function loadJson(name) {
  return JSON.parse(readFileSync(join(CONTRACT_DIR, name), "utf8"));
}

export const CONTRACT = loadJson("contract.json");
export const VECTORS = expand(loadJson("vectors.json"));

const encoder = new TextEncoder();

/** A transport response as the API would send it. */
export function reply(status, body, headers = {}) {
  const raw = body instanceof Uint8Array ? body : encoder.encode(typeof body === "string" ? body : JSON.stringify(body ?? ""));
  return { status, headers: { ...headers }, body: raw };
}

export function acceptedBatch(count, { errors = null, duplicates = 0, requestId = "req-1" } = {}) {
  const rejected = (errors ?? []).length;
  return reply(202, {
    data: { accepted: count - rejected - duplicates, duplicates, rejected, errors },
    meta: { request_id: requestId },
  });
}

export function acceptedSingle({ offsetMs = 0, duplicate = false } = {}) {
  return reply(202, {
    data: { event_id: "X", accepted: true, duplicate, time_offset_ms: offsetMs },
    meta: { request_id: "req-s" },
  });
}

export function refusal(status, code, message = "refused", headers = {}, requestId = "req-e") {
  return reply(status, { error: { code, message }, meta: { request_id: requestId } }, headers);
}

export class NetworkDown extends Error {
  constructor() {
    super("The connection failed.");
    this.name = "TransportError";
    this.kind = "connection";
  }
}

/** Answers each post() from a queue (a response, an Error to throw, or a function)
 * and records every request. When the queue is empty it accepts everything. */
export class ScriptedTransport {
  constructor(...script) {
    this.script = [...script];
    this.calls = [];
  }

  async post(url, headers, body, timeoutMs, keepalive) {
    this.calls.push({ url, headers: { ...headers }, body, timeoutMs, keepalive });
    const step = this.script.shift();
    if (step instanceof Error) {
      throw step;
    }
    if (typeof step === "function") {
      return step(url, headers, body, timeoutMs, keepalive);
    }
    if (step) {
      return step;
    }
    const parsed = JSON.parse(body);
    return parsed.events ? acceptedBatch(parsed.events.length) : acceptedSingle();
  }

  bodies() {
    return this.calls.map((call) => JSON.parse(call.body));
  }

  eventsSent() {
    return this.bodies().flatMap((body) => body.events ?? [body]);
  }
}

/** A logger that keeps what it is given. */
export function recordingLogger() {
  const records = [];
  const make = (level) => (message) => records.push({ level, message });
  return { records, warn: make("warn"), error: make("error") };
}

/** A client with a scripted transport, no timer, no stored queue and no real sleeping:
 * `client.slept` lists the pauses it asked for, `client.time` is the clock. */
export function makeClient(transport, options = {}) {
  const logger = recordingLogger();
  const client = new Metricsis({
    apiKey: KEY,
    endpoint: BASE,
    background: false,
    persistence: false,
    logger,
    transport: transport ?? new ScriptedTransport(),
    ...options,
  });
  fakeTime(client);
  client.logs = logger.records;
  return client;
}

/** Replaces a client's clocks: wall and monotonic time only move when the test says so. */
export function fakeTime(client) {
  const time = { wall: T0 * 1000, mono: 1000 };
  client.slept = [];
  client.time = time;
  client._env = {
    now: () => time.wall,
    mono: () => time.mono,
    sleep: async (ms) => {
      client.slept.push(ms);
      time.mono += ms;
    },
    random: () => 0.5,
  };
  return client;
}

export function trackN(client, n, device = "dev-1") {
  const ids = [];
  for (let i = 0; i < n; i++) {
    ids.push(client.track("reading", device, { i }));
  }
  return ids;
}

export async function rejection(promise) {
  try {
    await promise;
  } catch (err) {
    return err;
  }
  throw new Error("expected the promise to reject");
}

export async function waitFor(condition, timeoutMs = 5000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (condition()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error("timed out waiting for the condition");
}

/** The answer of GET /v1/time for a platform clock reading `unixMs`. */
export function timeAnswer(unixMs) {
  return reply(200, {
    data: { server_time: new Date(unixMs).toISOString(), unix_ms: unixMs },
    meta: { request_id: "req-t" },
  });
}

/** A scripted transport that also has `get` (so the client runs the clock check).
 * `getScript` steps are a response, an Error to throw or a function; when it is
 * empty the answer is `timeAnswer(clock())`. `order` lists "GET" and "POST" in the
 * order the client made them. */
export class ClockTransport extends ScriptedTransport {
  constructor(clock, ...script) {
    super(...script);
    this.clock = clock;
    this.getScript = [];
    this.getCalls = [];
    this.order = [];
  }

  async post(url, headers, body, timeoutMs, keepalive) {
    this.order.push("POST");
    return super.post(url, headers, body, timeoutMs, keepalive);
  }

  async get(url, headers, timeoutMs) {
    this.order.push("GET");
    this.getCalls.push({ url, headers: { ...headers }, timeoutMs });
    const step = this.getScript.shift();
    if (step instanceof Error) {
      throw step;
    }
    if (typeof step === "function") {
      return step(url, headers, timeoutMs);
    }
    return step ?? timeAnswer(this.clock());
  }
}

/** localStorage in memory. `shared` lets two "tabs" see the same data. */
export class FakeStorage {
  constructor(data = new Map()) {
    this.data = data;
    this.failWrites = false;
    this.writes = 0;
  }

  getItem(key) {
    return this.data.has(key) ? this.data.get(key) : null;
  }

  setItem(key, value) {
    if (this.failWrites && !key.endsWith("probe")) {
      const err = new Error("quota");
      err.name = "QuotaExceededError";
      throw err;
    }
    if (!key.endsWith("probe")) {
      this.writes++;
    }
    this.data.set(key, String(value));
  }

  removeItem(key) {
    this.data.delete(key);
  }

  keys() {
    return [...this.data.keys()];
  }
}

/** document + window for one "tab". Install with `page.install()`, remove with `page.uninstall()`. */
export class FakePage {
  constructor(storage = new FakeStorage()) {
    this.storage = storage;
    this.visibilityState = "visible";
    this.docListeners = new Map();
    this.winListeners = new Map();
    const add = (map) => (type, fn) => {
      map.set(type, [...(map.get(type) ?? []), fn]);
    };
    const remove = (map) => (type, fn) => {
      map.set(type, (map.get(type) ?? []).filter((f) => f !== fn));
    };
    const self = this;
    this.document = {
      get visibilityState() {
        return self.visibilityState;
      },
      addEventListener: add(this.docListeners),
      removeEventListener: remove(this.docListeners),
    };
    this.window = { addEventListener: add(this.winListeners), removeEventListener: remove(this.winListeners) };
  }

  install() {
    this.saved = {
      document: Object.getOwnPropertyDescriptor(globalThis, "document"),
      window: Object.getOwnPropertyDescriptor(globalThis, "window"),
      localStorage: Object.getOwnPropertyDescriptor(globalThis, "localStorage"),
    };
    Object.defineProperty(globalThis, "document", { value: this.document, configurable: true, writable: true });
    Object.defineProperty(globalThis, "window", { value: this.window, configurable: true, writable: true });
    Object.defineProperty(globalThis, "localStorage", { value: this.storage, configurable: true, writable: true });
    return this;
  }

  uninstall() {
    for (const [name, descriptor] of Object.entries(this.saved ?? {})) {
      if (descriptor === undefined) {
        delete globalThis[name];
      } else {
        Object.defineProperty(globalThis, name, descriptor);
      }
    }
  }

  listeners(kind, type) {
    return (kind === "document" ? this.docListeners : this.winListeners).get(type) ?? [];
  }

  hide() {
    this.visibilityState = "hidden";
    for (const fn of this.listeners("document", "visibilitychange")) {
      fn({});
    }
  }

  show() {
    this.visibilityState = "visible";
    for (const fn of this.listeners("document", "visibilitychange")) {
      fn({});
    }
  }

  pagehide() {
    for (const fn of this.listeners("window", "pagehide")) {
      fn({ persisted: false });
    }
  }

  /** Another tab changed `key` in localStorage. */
  storageEvent(key) {
    for (const fn of this.listeners("window", "storage")) {
      fn({ key });
    }
  }
}

/** A client in a fake page with a stored queue and fake time. */
export function pageClient(page, transport, options = {}) {
  const logger = recordingLogger();
  const client = new Metricsis({
    apiKey: KEY,
    endpoint: BASE,
    background: false,
    logger,
    transport: transport ?? new ScriptedTransport(),
    sessionStartEvent: false,
    ...options,
  });
  fakeTime(client);
  client.logs = logger.records;
  return client;
}
