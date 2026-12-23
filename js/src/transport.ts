// The wire: one HTTP call, and what each answer means.
//
// `classify` is a pure function over (status, headers, body) so the shared
// contract's vectors can drive it without a network. `FetchTransport` is the
// default, built on fetch (every browser, and Node 18 and later).

import {
  MAX_RESPONSE_BYTES,
  RATE_LIMIT_FALLBACK_SECONDS,
  RETRY_AFTER_MAX_SECONDS,
  type State,
} from "./contract.js";

export type Action = "deliver" | "drop" | "halt" | "pause_plan" | "pause_rate" | "split" | "retry";

// Mirrors `status_table` in contract/contract.json; a test keeps the two equal.
// [status, code or null, action]. A row with a code wins over the same status
// without one. The state each action leads to is STATE_OF.
export const STATUS_TABLE: ReadonlyArray<readonly [number, string | null, Action]> = [
  [202, null, "deliver"],
  [400, "INVALID_JSON", "drop"],
  [400, "VALIDATION_FAILED", "drop"],
  [401, null, "halt"],
  [402, null, "pause_plan"],
  [403, "AUTH_TENANT_SUSPENDED", "pause_plan"],
  [403, null, "halt"],
  [408, null, "retry"],
  [413, null, "split"],
  [415, null, "halt"],
  [429, null, "pause_rate"],
  [500, null, "retry"],
  [503, null, "retry"],
];

export const STATE_OF: Readonly<Record<Action, State>> = {
  deliver: "running",
  drop: "running",
  split: "running",
  retry: "running",
  halt: "halted",
  pause_plan: "paused_plan",
  pause_rate: "paused_rate",
};

// Mirrors `answers_without_a_code` in contract/contract.json; a test keeps the two
// equal. A 3xx or 4xx without a readable error.code was written by something between
// the SDK and the platform (a proxy, a firewall, a Wi-Fi login page): it decides
// nothing about the events or the key, so they are kept and sent again.
export const WITHOUT_A_CODE: {
  readonly from: number;
  readonly to: number;
  readonly except: readonly number[];
  readonly action: Action;
} = { from: 300, to: 499, except: [402, 408, 413, 429], action: "retry" };

const SAFE_ID = /^[A-Za-z0-9._-]{1,64}$/;
const SAFE_CODE = /^[A-Z0-9_]{1,64}$/;
const SAFE_FIELD = /^[A-Za-z0-9_.[\]-]{1,64}$/;
// C0, DEL and C1 (U+0080 to U+009F): an 8-bit terminal acts on U+009B as on ESC [.
const CONTROL = /[\x00-\x1f\x7f-\x9f]/g;
// The contract takes no offset over 24 hours from an answer: a wrong one would push
// event times out of range. A clock that far off is learned from GET /v1/time instead.
const MAX_OFFSET_MS = 86_400_000;

export interface TransportResponse {
  readonly status: number;
  /** Header names in lower case. */
  readonly headers: Readonly<Record<string, string>>;
  readonly body: Uint8Array;
}

/** What the client needs from the wire. The default is FetchTransport; a test or a
 * caller with its own HTTP stack can supply another. `keepalive` is set for the
 * last send of a page that is going away. */
export interface Transport {
  post(
    url: string,
    headers: Readonly<Record<string, string>>,
    body: string,
    timeoutMs: number,
    keepalive: boolean,
  ): Promise<TransportResponse>;
  /** Optional: GET without a body. Without it the clock check (GET /v1/time) is
   * skipped. The caller sends no API key with it. */
  get?(url: string, headers: Readonly<Record<string, string>>, timeoutMs: number): Promise<TransportResponse>;
  /** Optional: gives up every request still running. Called when the visitor opts out. */
  abort?(): void;
}

/** The request did not produce an answer. The text never includes the URL or any
 * header, so it is safe to log. */
export class TransportError extends Error {
  readonly kind: string;

  constructor(kind: string, message: string) {
    super(message);
    this.name = "TransportError";
    this.kind = kind;
  }
}

export interface Decision {
  action: Action;
  state: State;
  status: number;
  code: string | null;
  message: string;
  requestId: string | null;
  /** Seconds, on a 429. */
  retryAfter: number | null;
  // 202 only
  requeue: number[];
  dropped: Array<[number, string, string]>;
  duplicates: number;
  timeOffsetMs: number | null;
  usageWarning: string | null;
  clockRefused: boolean;
  anomalies: number;
  /** Names of the fields a 400 complained about (error.details[].field). */
  fields: string[];
}

type Json = Record<string, unknown>;

function isRecord(value: unknown): value is Json {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Server text made safe to log or show: printable, bounded. */
export function cleanText(value: unknown, limit = 300): string {
  if (typeof value !== "string") {
    return "";
  }
  return value.replace(CONTROL, " ").slice(0, limit);
}

/** `Retry-After` seconds, clamped; an absent or unreadable value (the HTTP date
 * form included) falls back to the next minute window. */
export function parseRetryAfter(headers: Readonly<Record<string, string>>): number {
  const raw = (headers["retry-after"] ?? "").trim();
  if (/^\d{1,9}$/.test(raw)) {
    return Math.min(Math.max(Number(raw), 1), RETRY_AFTER_MAX_SECONDS);
  }
  return RATE_LIMIT_FALLBACK_SECONDS;
}

function lookup(status: number, code: string | null): Action {
  const rule = WITHOUT_A_CODE;
  if (code === null && status >= rule.from && status <= rule.to && !rule.except.includes(status)) {
    return rule.action;
  }
  let generic: Action | null = null;
  for (const [rowStatus, rowCode, action] of STATUS_TABLE) {
    if (rowStatus !== status) {
      continue;
    }
    if (rowCode !== null && rowCode === code) {
      return action;
    }
    if (rowCode === null) {
      generic = action;
    }
  }
  if (generic !== null) {
    return generic;
  }
  if (status >= 400 && status < 500) {
    return "drop";
  }
  if (status >= 500 && status < 600) {
    return "retry";
  }
  // Status 0 is "no answer" (the transport failed): try again. A redirect with a code,
  // 1xx and anything else: the endpoint is not the API. Fail closed.
  return status === 0 ? "retry" : "halt";
}

export function parseJson(body: Uint8Array): Json | null {
  if (body.length === 0) {
    return null;
  }
  try {
    const parsed: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
    return isRecord(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function requestIdOf(parsed: Json | null, headers: Readonly<Record<string, string>>): string | null {
  const candidates: unknown[] = [];
  if (parsed !== null && isRecord(parsed["meta"])) {
    candidates.push(parsed["meta"]["request_id"]);
  }
  candidates.push(headers["x-request-id"]);
  for (const candidate of candidates) {
    if (typeof candidate === "string" && SAFE_ID.test(candidate)) {
      return candidate;
    }
  }
  return null;
}

/** (field, message) pairs from error.details, bounded and cleaned. */
function detailFields(error: unknown): Array<[string, string]> {
  const details = isRecord(error) ? error["details"] : undefined;
  if (!Array.isArray(details)) {
    return [];
  }
  const pairs: Array<[string, string]> = [];
  for (const entry of details.slice(0, 20) as unknown[]) {
    const name = isRecord(entry) ? entry["field"] : undefined;
    if (isRecord(entry) && typeof name === "string" && SAFE_FIELD.test(name)) {
      pairs.push([name, cleanText(entry["message"], 200)]);
    }
  }
  return pairs;
}

function isCount(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value);
}

function readAccepted(
  decision: Decision,
  parsed: Json | null,
  headers: Readonly<Record<string, string>>,
  batch: boolean,
  count: number,
): void {
  const data = parsed !== null ? parsed["data"] : undefined;
  if (!isRecord(data)) {
    // A 202 we cannot read: keep the events and send them again. Every event has a
    // client id, so the repeat is answered as a duplicate, not stored twice.
    decision.action = "retry";
    decision.state = STATE_OF.retry;
    decision.code = "SDK_UNREADABLE_RESPONSE";
    decision.message = "The answer could not be read.";
    return;
  }
  const warning = headers["x-usage-warning"];
  if (warning) {
    decision.usageWarning = cleanText(warning);
  }
  if (!batch) {
    if (data["duplicate"] === true) {
      decision.duplicates = 1;
    }
    const offset = data["time_offset_ms"];
    if (isCount(offset) && Math.abs(offset) <= MAX_OFFSET_MS) {
      decision.timeOffsetMs = offset;
    }
    return;
  }
  const duplicates = data["duplicates"];
  if (isCount(duplicates) && duplicates >= 0) {
    decision.duplicates = duplicates;
  }
  const errors = Array.isArray(data["errors"]) ? (data["errors"] as unknown[]) : []; // null when nothing was rejected
  const seen = new Set<number>();
  for (const entry of errors) {
    const index = isRecord(entry) ? entry["index"] : undefined;
    if (!isRecord(entry) || !isCount(index) || index < 0 || index >= count || seen.has(index)) {
      decision.anomalies++;
      continue;
    }
    seen.add(index);
    const entryCode = typeof entry["code"] === "string" ? entry["code"] : "UNKNOWN";
    const entryMessage = cleanText(entry["message"]);
    // Only QUEUE_FULL is worth another try. Any other code, an unknown one included,
    // is dropped: retrying a refusal we do not understand could loop forever.
    if (entryCode === "QUEUE_FULL") {
      decision.requeue.push(index);
    } else {
      decision.dropped.push([index, cleanText(entryCode, 64), entryMessage]);
    }
  }
}

/** Decides what a response means for the `count` events that were sent.
 *
 * `headers` must have lower-case names. For a 202 the decision lists which indices
 * to put back and which to drop; every index it does not list is delivered. */
export function classify(
  status: number,
  headers: Readonly<Record<string, string>>,
  body: Uint8Array,
  batch: boolean,
  count: number,
): Decision {
  const parsed = parseJson(body);
  const requestId = requestIdOf(parsed, headers);
  const error = parsed !== null ? parsed["error"] : undefined;
  let code: string | null = null;
  let message = "";
  if (isRecord(error)) {
    const rawCode = error["code"];
    code = typeof rawCode === "string" && SAFE_CODE.test(rawCode) ? rawCode : null;
    message = cleanText(error["message"]);
  }
  const action = lookup(status, code);
  const details = detailFields(error);
  if (details.length > 0 && message) {
    // The field detail is what tells the caller which input to fix.
    const shown = details
      .slice(0, 3)
      .map(([name, text]) => (text ? `${name}: ${text}` : name))
      .join("; ");
    message = cleanText(`${message} (${shown})`, 500);
  }
  const decision: Decision = {
    action,
    state: STATE_OF[action],
    status,
    code,
    message,
    requestId,
    retryAfter: null,
    requeue: [],
    dropped: [],
    duplicates: 0,
    timeOffsetMs: null,
    usageWarning: null,
    clockRefused: false,
    anomalies: 0,
    fields: details.map(([name]) => name),
  };
  if (status === 202) {
    readAccepted(decision, parsed, headers, batch, count);
  } else if (action === "pause_rate") {
    decision.retryAfter = parseRetryAfter(headers);
  } else if (status === 400 && action === "drop" && !batch && message.includes("client time offset")) {
    decision.clockRefused = true;
  }
  if (!decision.code) {
    decision.code = `HTTP_${status}`;
  }
  if (!decision.message) {
    decision.message = `HTTP status ${status}.`;
  }
  return decision;
}

/** fetch with the settings that keep the API key where it belongs.
 *
 * - `credentials: "omit"`: no cookie of the page's site goes to the API.
 * - `redirect: "manual"`: a redirect would carry the X-API-Key header to wherever it
 *   points. A browser answers `opaqueredirect` (status 0), Node answers the 3xx
 *   itself; both are reported as a redirect status, which the client tries again.
 * - `referrerPolicy: "no-referrer"` and `cache: "no-store"`: the page's address is not
 *   sent along, and an answer is never reused for another event.
 *
 * `get` (the clock check) goes through the same settings with no body and without
 * `keepalive`. It carries only the headers it is given, so a GET with `Accept` alone
 * needs no CORS preflight. */
export class FetchTransport implements Transport {
  private readonly running = new Set<AbortController>();

  post(
    url: string,
    headers: Readonly<Record<string, string>>,
    body: string,
    timeoutMs: number,
    keepalive: boolean,
  ): Promise<TransportResponse> {
    return request(this.running, "POST", url, headers, body, timeoutMs, keepalive);
  }

  get(url: string, headers: Readonly<Record<string, string>>, timeoutMs: number): Promise<TransportResponse> {
    return request(this.running, "GET", url, headers, undefined, timeoutMs, false);
  }

  abort(): void {
    for (const controller of this.running) {
      controller.abort();
    }
  }
}

/** The answer's body, or null as soon as it is over the limit: the rest is not read. */
async function readBody(reply: Response): Promise<Uint8Array | null> {
  if (Number(reply.headers.get("content-length")) > MAX_RESPONSE_BYTES) {
    return null;
  }
  const reader = reply.body?.getReader();
  if (reader === undefined) {
    // No stream (an empty body, or a runtime without them): only the whole can be read.
    const whole = new Uint8Array(await reply.arrayBuffer());
    return whole.length > MAX_RESPONSE_BYTES ? null : whole;
  }
  const chunks: Uint8Array[] = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }
    size += value.length;
    if (size > MAX_RESPONSE_BYTES) {
      return null;
    }
    chunks.push(value);
  }
  const data = new Uint8Array(size);
  let at = 0;
  for (const chunk of chunks) {
    data.set(chunk, at);
    at += chunk.length;
  }
  return data;
}

async function request(
  running: Set<AbortController>,
  method: "GET" | "POST",
  url: string,
  headers: Readonly<Record<string, string>>,
  body: string | undefined,
  timeoutMs: number,
  keepalive: boolean,
): Promise<TransportResponse> {
  if (typeof globalThis.fetch !== "function") {
    throw new TransportError("unsupported", "This environment has no fetch.");
  }
  const controller = new AbortController();
  running.add(controller);
  const timer = setTimeout(() => controller.abort(), Math.max(1, timeoutMs));
  // The error's own text is never used: some runtimes put the URL in it. A browser
  // does not say why a request failed (offline, blocked by CORS, refused certificate).
  const failed = (): TransportError =>
    controller.signal.aborted
      ? new TransportError("timeout", "The request timed out.")
      : new TransportError("connection", "The request failed (network, CORS or certificate).");
  try {
    let reply: Response;
    try {
      reply = await globalThis.fetch(url, {
        method,
        headers: { ...headers },
        body,
        mode: "cors",
        credentials: "omit",
        cache: "no-store",
        redirect: "manual",
        referrerPolicy: "no-referrer",
        keepalive,
        signal: controller.signal,
      });
    } catch {
      throw failed();
    }
    if (reply.type === "opaqueredirect") {
      return { status: 302, headers: {}, body: new Uint8Array(0) };
    }
    let data: Uint8Array | null;
    try {
      // A half answer must not be read as a decision about the events.
      data = await readBody(reply);
    } catch {
      throw failed();
    }
    if (data === null) {
      controller.abort();
      throw new TransportError("too_large", "The answer is too large.");
    }
    const lower: Record<string, string> = Object.create(null) as Record<string, string>;
    reply.headers.forEach((value, name) => {
      lower[name.toLowerCase()] = value;
    });
    return { status: reply.status, headers: lower, body: data };
  } finally {
    clearTimeout(timer);
    running.delete(controller);
  }
}
