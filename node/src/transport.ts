// The wire: one HTTP call, and what each answer means.
//
// `classify` is a pure function over (status, headers, body) so the shared
// contract's vectors can drive it without a network. `HttpTransport` is the
// default, built on node:http and node:https with a keep-alive agent.

import * as http from "node:http";
import * as https from "node:https";
import {
  MAX_RESPONSE_BYTES,
  RATE_LIMIT_FALLBACK_SECONDS,
  RETRY_AFTER_MAX_SECONDS,
  type State,
} from "./contract.js";

export type Action = "deliver" | "drop" | "halt" | "pause_plan" | "pause_rate" | "split" | "retry";

// Mirrors `status_table` in contract/contract.json; a test keeps the two equal.
// [status, code or null, action, state]. A row with a code wins over the same
// status without one.
export const STATUS_TABLE: ReadonlyArray<readonly [number, string | null, Action, State]> = [
  [202, null, "deliver", "running"],
  [400, "INVALID_JSON", "drop", "running"],
  [400, "VALIDATION_FAILED", "drop", "running"],
  [401, "AUTH_REQUIRED", "halt", "halted"],
  [401, "AUTH_INVALID_API_KEY", "halt", "halted"],
  [401, null, "halt", "halted"],
  [402, "PLAN_LIMIT_REACHED", "pause_plan", "paused_plan"],
  [402, null, "pause_plan", "paused_plan"],
  [403, "AUTH_INSUFFICIENT_SCOPE", "halt", "halted"],
  [403, "AUTH_FORBIDDEN", "halt", "halted"],
  [403, "AUTH_TENANT_SUSPENDED", "pause_plan", "paused_plan"],
  [403, null, "halt", "halted"],
  [408, null, "retry", "running"],
  [413, "PAYLOAD_TOO_LARGE", "split", "running"],
  [413, null, "split", "running"],
  [415, "UNSUPPORTED_MEDIA_TYPE", "halt", "halted"],
  [429, "ING_RATE_LIMITED", "pause_rate", "paused_rate"],
  [429, null, "pause_rate", "paused_rate"],
  [500, null, "retry", "running"],
  [503, "QUEUE_FULL", "retry", "running"],
  [503, "SERVICE_UNAVAILABLE", "retry", "running"],
  [503, null, "retry", "running"],
];

const BATCH_ERROR_CODES: Readonly<Record<string, "drop" | "requeue">> = {
  VALIDATION_FAILED: "drop",
  INTERNAL_ERROR: "drop",
  QUEUE_FULL: "requeue",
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
  readonly state: State;
} = { from: 300, to: 499, except: [402, 408, 413, 429], action: "retry", state: "running" };

const SAFE_ID = /^[A-Za-z0-9._-]{1,64}$/;
const SAFE_CODE = /^[A-Z0-9_]{1,64}$/;
const SAFE_FIELD = /^[A-Za-z0-9_.[\]-]{1,64}$/;
// C0, DEL and C1 (U+0080 to U+009F): an 8-bit terminal acts on U+009B as on ESC [.
const CONTROL = /[\x00-\x1f\x7f-\x9f]/g;
// The contract takes no offset over 24 hours from an answer: a wrong one would push
// event times out of range. A clock that far off is learned from GET /v1/time instead.
const MAX_OFFSET_MS = 86_400_000;

// The server reads an ingest body for 10 s plus its size at 16 KiB/s (10 minutes
// at most) before it answers 408. A fixed client
// timeout ended a large batch on a slow line first, and the batch was resent whole,
// every time. The SDK adds the body's size at half the server's rate to its own
// timeout, so the server's answer (a 202, or a 408 that is retried) decides.
export const BODY_BYTES_PER_SECOND = 8 * 1024;
export const BODY_EXTRA_MAX_MS = 600_000;

/** The timeout for one request carrying `bodyBytes`: `baseMs` plus the time the
 * body takes at BODY_BYTES_PER_SECOND, the addition capped at BODY_EXTRA_MAX_MS.
 * A small body adds well under a second. */
export function bodyTimeoutMs(baseMs: number, bodyBytes: number): number {
  const extra = (Math.max(0, bodyBytes) / BODY_BYTES_PER_SECOND) * 1000;
  return baseMs + Math.min(extra, BODY_EXTRA_MAX_MS);
}

export interface TransportResponse {
  readonly status: number;
  /** Header names in lower case. */
  readonly headers: Readonly<Record<string, string>>;
  readonly body: Uint8Array;
}

/** What the client needs from the wire. The default is HttpTransport; a test or a
 * proxy-aware caller can supply another. */
export interface Transport {
  post(url: string, headers: Readonly<Record<string, string>>, body: Uint8Array, timeoutMs: number): Promise<TransportResponse>;
  /** Optional: GET without a body. Without it the clock check (GET /v1/time) and the
   * unit creation notice are skipped. The clock check sends no API key; the notice
   * sends it in the X-API-Key header, never in the URL. */
  get?(url: string, headers: Readonly<Record<string, string>>, timeoutMs: number): Promise<TransportResponse>;
  close?(): void;
}

/** The request did not produce an answer. The text never includes the URL's
 * credentials or any header, so it is safe to log. */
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

function lookup(status: number, code: string | null): [Action, State] {
  const rule = WITHOUT_A_CODE;
  if (code === null && status >= rule.from && status <= rule.to && !rule.except.includes(status)) {
    return [rule.action, rule.state];
  }
  let generic: [Action, State] | null = null;
  for (const [rowStatus, rowCode, action, state] of STATUS_TABLE) {
    if (rowStatus !== status) {
      continue;
    }
    if (rowCode !== null && rowCode === code) {
      return [action, state];
    }
    if (rowCode === null) {
      generic = [action, state];
    }
  }
  if (generic !== null) {
    return generic;
  }
  if (status >= 400 && status < 500) {
    return ["drop", "running"];
  }
  if (status >= 500 && status < 600) {
    return ["retry", "running"];
  }
  // A redirect with a code, 1xx and anything else: the endpoint is not the API. Fail closed.
  return ["halt", "halted"];
}

function parseJson(body: Uint8Array): Json | null {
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
    decision.state = "running";
    decision.code = "SDK_UNREADABLE_RESPONSE";
    decision.message = "The server accepted the request but the answer could not be read.";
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
    // An unknown code is dropped, not retried: retrying a refusal we do not
    // understand could loop forever.
    if (Object.hasOwn(BATCH_ERROR_CODES, entryCode) && BATCH_ERROR_CODES[entryCode] === "requeue") {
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
  const [action, state] = lookup(status, code);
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
    state,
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
    decision.message = `The server answered with HTTP status ${status}.`;
  }
  return decision;
}

const TLS_CODES = new Set([
  "CERT_HAS_EXPIRED",
  "CERT_NOT_YET_VALID",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "ERR_TLS_CERT_ALTNAME_INVALID",
  "ERR_SSL_WRONG_VERSION_NUMBER",
  "ERR_SSL_PROTOCOL_VERSION_TOO_LOW",
]);

function describe(err: unknown): TransportError {
  const code = typeof err === "object" && err !== null && "code" in err ? String((err as { code: unknown }).code) : "";
  if (TLS_CODES.has(code) || code.startsWith("ERR_SSL_") || code.startsWith("ERR_TLS_") || code.startsWith("CERT_")) {
    return new TransportError("tls", "The TLS handshake failed or the certificate was refused.");
  }
  if (code === "ETIMEDOUT" || code === "ESOCKETTIMEDOUT") {
    return new TransportError("timeout", "The request timed out.");
  }
  if (code === "ENOTFOUND" || code === "EAI_AGAIN" || code === "EAI_FAIL") {
    return new TransportError("dns", "The endpoint host name could not be resolved.");
  }
  return new TransportError("connection", "The connection failed.");
}

/** node:http and node:https with a keep-alive agent. Verifies TLS certificates
 * against the system store (there is no switch to turn that off, and
 * NODE_TLS_REJECT_UNAUTHORIZED=0 does not either; TLS 1.2 is the floor) and follows no redirects: a redirect would carry the X-API-Key header to
 * wherever it points. */
export class HttpTransport implements Transport {
  private readonly httpAgent = new http.Agent({ keepAlive: true, maxSockets: 4 });
  // rejectUnauthorized is set because its default follows the environment variable
  // NODE_TLS_REJECT_UNAUTHORIZED. A private CA still works through NODE_EXTRA_CA_CERTS.
  private readonly httpsAgent = new https.Agent({ keepAlive: true, maxSockets: 4, minVersion: "TLSv1.2", rejectUnauthorized: true });

  constructor(private readonly userAgent: string) {}

  post(
    url: string,
    headers: Readonly<Record<string, string>>,
    body: Uint8Array,
    timeoutMs: number,
  ): Promise<TransportResponse> {
    return this.request("POST", url, headers, body, timeoutMs);
  }

  /** The same wire handling as `post` (TLS, no redirects, size cap, timeout); the
   * caller decides which headers go with it. */
  get(url: string, headers: Readonly<Record<string, string>>, timeoutMs: number): Promise<TransportResponse> {
    return this.request("GET", url, headers, null, timeoutMs);
  }

  private request(
    method: "GET" | "POST",
    url: string,
    headers: Readonly<Record<string, string>>,
    body: Uint8Array | null,
    timeoutMs: number,
  ): Promise<TransportResponse> {
    return new Promise<TransportResponse>((resolve, reject) => {
      let target: URL;
      try {
        target = new URL(url);
      } catch {
        reject(new TransportError("connection", "The endpoint is not a valid URL."));
        return;
      }
      const secure = target.protocol === "https:";
      let settled = false;
      let timer: NodeJS.Timeout | undefined;
      const finish = (action: () => void): void => {
        if (settled) {
          return;
        }
        settled = true;
        if (timer !== undefined) {
          clearTimeout(timer);
        }
        action();
      };
      let request: http.ClientRequest;
      try {
        request = (secure ? https : http).request(
          {
            method,
            hostname: target.hostname.replace(/^\[|\]$/g, ""),
            port: target.port === "" ? undefined : Number(target.port),
            path: target.pathname + target.search,
            agent: secure ? this.httpsAgent : this.httpAgent,
            headers:
              body === null
                ? { ...headers, "User-Agent": this.userAgent }
                : { ...headers, "User-Agent": this.userAgent, "Content-Length": String(body.length) },
          },
          (reply) => {
            const chunks: Uint8Array[] = [];
            let received = 0;
            const tooLarge = (): void => {
              finish(() => reject(new TransportError("too_large", "The answer is larger than the SDK accepts.")));
              request.destroy();
            };
            if (Number(reply.headers["content-length"]) > MAX_RESPONSE_BYTES) {
              reply.on("error", () => undefined); // the destroy below may report itself here
              tooLarge();
              return;
            }
            reply.on("data", (chunk: Uint8Array) => {
              received += chunk.length;
              if (received > MAX_RESPONSE_BYTES) {
                tooLarge();
                return;
              }
              chunks.push(chunk);
            });
            reply.on("error", () => {
              finish(() => reject(new TransportError("connection", "The connection failed while reading the answer.")));
            });
            reply.on("end", () => {
              const declared = reply.headers["content-length"];
              const whole = reply.complete && !(typeof declared === "string" && /^\d+$/.test(declared) && received < Number(declared));
              if (!whole) {
                // A half answer must not be read as a decision about the events.
                finish(() => reject(new TransportError("connection", "The connection ended before the whole answer arrived.")));
                return;
              }
              const lower: Record<string, string> = Object.create(null) as Record<string, string>;
              for (const [name, value] of Object.entries(reply.headers)) {
                if (value !== undefined) {
                  lower[name.toLowerCase()] = Array.isArray(value) ? value.join(", ") : value;
                }
              }
              const data = new Uint8Array(received);
              let at = 0;
              for (const chunk of chunks) {
                data.set(chunk, at);
                at += chunk.length;
              }
              finish(() => resolve({ status: reply.statusCode ?? 0, headers: lower, body: data }));
            });
          },
        );
      } catch {
        reject(new TransportError("connection", "The request could not be made."));
        return;
      }
      request.on("error", (err: unknown) => {
        // The error's own text is not used: it can carry the host name and address.
        finish(() => reject(describe(err)));
      });
      timer = setTimeout(() => {
        finish(() => reject(new TransportError("timeout", "The request timed out.")));
        request.destroy();
      }, Math.max(1, timeoutMs));
      if (body === null) {
        request.end();
      } else {
        request.end(body);
      }
    });
  }

  close(): void {
    this.httpAgent.destroy();
    this.httpsAgent.destroy();
  }
}
