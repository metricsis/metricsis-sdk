// The client's behaviour against a scripted transport: one scenario per row of the
// contract's status table, plus buffering, ids, clock, hooks and the guarantees
// (track never throws, nothing is lost by a rejection).
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { inspect } from "node:util";
import { Metricsis, MetricsisAuthError, MetricsisPlanLimitError, MetricsisRetryableError } from "../dist/esm/index.js";
import * as contract from "../dist/esm/contract.js";
import { formatTime } from "../dist/esm/event.js";
import { bodyTimeoutMs } from "../dist/esm/transport.js";
import {
  acceptedBatch,
  acceptedSingle,
  CONTRACT,
  KEY,
  makeClient,
  NetworkDown,
  recordingLogger,
  refusal,
  rejection,
  reply,
  ScriptedTransport,
  T0,
  trackN,
  waitFor,
} from "./support.mjs";

const T0_MS = T0 * 1000;
const ACCEPTED_ONE = { data: { accepted: 1, duplicates: 0, rejected: 0, errors: null } };

describe("tracking", () => {
  test("track returns a ULID and buffers", () => {
    const client = makeClient(undefined, { sessionStartEvent: false });
    const id = client.track("page_view", "web-1", { page: "/" });
    assert.match(id, /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
    assert.equal(client.stats().buffered, 1);
  });

  test("the first event is a session start with sequence zero", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport);
    client.track("reading", "dev-1", { v: 1 });
    await client.flush();
    const sent = transport.eventsSent();
    assert.deepEqual(sent.map((e) => e.event_type), ["sdk_session_start", "reading"]);
    assert.deepEqual(sent[0].payload.sdk, { name: "metricsis-node", version: "0.1.0" });
    assert.equal(sent[0].payload.runtime.language, "javascript");
    assert.equal(sent[0].payload._seq, 0);
    assert.equal(sent[1].payload._seq, 1);
    assert.equal(sent[0].payload._boot_id, sent[1].payload._boot_id);
    assert.equal(sent[0].device_id, "metricsis-node");
  });

  test("the session start can be turned off or given a device id", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    client.track("reading", "dev-1");
    await client.flush();
    assert.deepEqual(transport.eventsSent().map((e) => e.event_type), ["reading"]);
    const named = new ScriptedTransport();
    const second = makeClient(named, { deviceId: "line-7" });
    second.track("reading", "dev-1");
    await second.flush();
    assert.equal(named.eventsSent()[0].device_id, "line-7");
  });

  test("the payload is sent nested and the caller's object is untouched", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    const payload = { spindle: { rpm: 1200, load_pct: 40 }, flow_hint: "f1", _seq: 99 };
    client.track("reading", "dev-1", payload);
    await client.flush();
    const sent = transport.eventsSent()[0].payload;
    assert.deepEqual(sent.spindle, { rpm: 1200, load_pct: 40 });
    assert.equal(sent.flow_hint, "f1");
    assert.equal(sent._seq, 0);
    assert.deepEqual(payload, { spindle: { rpm: 1200, load_pct: 40 }, flow_hint: "f1", _seq: 99 });
  });

  test("sequence numbers have no gaps across rejected events", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    client.track("reading", "dev-1");
    assert.equal(client.track("bad type", "dev-1"), null);
    client.track("reading", "dev-1");
    await client.flush();
    assert.deepEqual(transport.eventsSent().map((e) => e.payload._seq), [0, 1]);
  });

  test("an event time is kept: buffered events keep when they happened", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    client.track("reading", "dev-1", {}, { eventTime: new Date(T0_MS - 3_600_000) });
    client.time.wall += 600_000;
    client.track("reading", "dev-1");
    await client.flush();
    const sent = transport.eventsSent();
    assert.equal(sent[0].event_time, formatTime(T0_MS - 3_600_000));
    assert.equal(sent[1].event_time, formatTime(T0_MS + 600_000));
  });

  test("track never throws", () => {
    const hostile = {
      toString() {
        throw new Error("no");
      },
      get [Symbol.toStringTag]() {
        throw new Error("no");
      },
    };
    const seen = [];
    const client = makeClient(undefined, { sessionStartEvent: false, onEventRejected: (e, info) => seen.push([e, info]) });
    const inputs = [
      [undefined, undefined],
      [null, null],
      [5, 5],
      [hostile, hostile],
      ["ok", "dev", [1]],
      ["ok", "dev", { a: {} }, { eventTime: "yesterday" }],
      ["ok", "dev", { a: 1n }],
      ["ok", "dev", { a: Number.NaN }],
      ["", ""],
      ["ok", "d".repeat(300)],
      ["ok", "dev", { get a() { throw new Error("x"); } }],
    ];
    for (const args of inputs) {
      assert.equal(client.track(...args), null);
    }
    assert.equal(client.stats().buffered, 0);
    assert.ok(seen.length >= 9);
    for (const [event, info] of seen) {
      assert.equal(info.code, "SDK_VALIDATION_FAILED");
      assert.equal(event.eventId, null);
      assert.ok(!("payload" in event));
    }
  });

  test("a hook that throws or rejects does not break track", async () => {
    for (const hook of [() => { throw new Error("x"); }, async () => { throw new Error("x"); }]) {
      const client = makeClient(undefined, { onEventRejected: hook });
      assert.equal(client.track("bad type", "dev"), null);
    }
    await new Promise((resolve) => setImmediate(resolve));
  });

  test("overflow drops the oldest and counts", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false, flushSize: 2, maxBufferEvents: 5 });
    const ids = trackN(client, 8);
    assert.equal(client.stats().buffered, 5);
    assert.equal(client.stats().droppedOverflow, 3);
    await client.flush();
    assert.deepEqual(transport.eventsSent().map((e) => e.event_id), ids.slice(3));
  });

  test("the byte cap also drops the oldest", () => {
    const client = makeClient(undefined, { sessionStartEvent: false, maxBufferBytes: 2048 });
    for (let i = 0; i < 30; i++) {
      client.track("reading", "dev-1", { blob: "x".repeat(200) });
    }
    const stats = client.stats();
    assert.ok(stats.bufferedBytes <= 2048);
    assert.ok(stats.droppedOverflow > 0);
  });
});

describe("delivery", () => {
  const URL_BASE = "https://api.example.test";

  test("the first send is single with the client time, then batches", async () => {
    const transport = new ScriptedTransport(acceptedSingle({ offsetMs: 5 }));
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 4);
    const result = await client.flush();
    assert.equal(result.delivered, 4);
    assert.deepEqual(transport.calls.map((c) => c.url), [`${URL_BASE}/v1/events`, `${URL_BASE}/v1/events/batch`]);
    assert.equal(transport.calls[0].headers["X-Client-Time"], formatTime(T0_MS));
    assert.ok(!("X-Client-Time" in transport.calls[1].headers));
    assert.equal(transport.bodies()[1].events.length, 3);
  });

  test("a second flush goes straight to the batch endpoint", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 1);
    await client.flush();
    trackN(client, 3);
    await client.flush();
    assert.deepEqual(transport.calls.map((c) => c.url.split("/v1/")[1]), ["events", "events/batch"]);
  });

  test("the request timeout grows with the body, and a flush deadline still caps it", async () => {
    // A fixed timeout cut a large backlog batch on a slow line every time.
    assert.equal(bodyTimeoutMs(10_000, 0), 10_000);
    assert.equal(bodyTimeoutMs(10_000, 8192), 11_000);
    assert.equal(bodyTimeoutMs(10_000, 4_718_592), 10_000 + 576_000);
    assert.equal(bodyTimeoutMs(10_000, 2 ** 40), 610_000);
    assert.equal(bodyTimeoutMs(10_000, -5), 10_000);
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false, flushSize: 50, requestTimeout: 10_000 });
    trackN(client, 1);
    await client.flush();
    for (let i = 0; i < 20; i++) {
      client.track("reading", "dev-1", { i, blob: "x".repeat(50_000) });
    }
    await client.flush();
    const [small, large] = transport.calls;
    assert.equal(small.timeoutMs, bodyTimeoutMs(10_000, small.body.length));
    assert.ok(small.timeoutMs < 10_500, "a small body adds well under a second");
    assert.ok(large.body.length > 1_000_000);
    assert.equal(large.timeoutMs, bodyTimeoutMs(10_000, large.body.length));
    assert.ok(large.timeoutMs > 120_000, "about 1 MB at 8 KiB/s is about two minutes more");
    for (let i = 0; i < 20; i++) {
      client.track("reading", "dev-1", { i, blob: "x".repeat(50_000) });
    }
    await client.flush(3000);
    assert.ok(transport.calls[2].timeoutMs <= 3000);
  });

  test("the learned offset is applied to batches, including events buffered before it", async () => {
    const transport = new ScriptedTransport(acceptedSingle({ offsetMs: -7_200_123 }));
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 3);
    await client.flush();
    const [probe, batch] = transport.bodies();
    assert.equal(probe.event_time, formatTime(T0_MS), "the probe is sent raw: the server corrects it");
    for (const item of batch.events) {
      assert.equal(item.event_time, formatTime(T0_MS - 7_200_123));
    }
    assert.equal(client.stats().clockSource, "server");
    assert.equal(client.stats().clockOffsetMs, -7_200_123);
    assert.ok(client.logs.some((r) => r.level === "warn" && r.message.includes("device clock")));
  });

  test("a small offset is not applied", async () => {
    const transport = new ScriptedTransport(acceptedSingle({ offsetMs: 4000 }));
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 2);
    await client.flush();
    assert.equal(transport.bodies()[1].events[0].event_time, formatTime(T0_MS));
  });

  test("the clock is measured again after an hour", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 1);
    await client.flush();
    trackN(client, 2);
    await client.flush();
    client.time.mono += 3_601_000;
    trackN(client, 2);
    await client.flush();
    assert.deepEqual(transport.calls.map((c) => c.url.split("/v1/")[1]), ["events", "events/batch", "events", "events/batch"]);
  });

  test("the device clock is the source until measured", () => {
    const client = makeClient();
    assert.equal(client.stats().clockSource, "device");
    assert.equal(client.stats().clockOffsetMs, null);
  });

  test("retries resend the same bytes and ids", async () => {
    const transport = new ScriptedTransport(acceptedSingle(), new NetworkDown(), refusal(503, "QUEUE_FULL"), null);
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 3);
    const result = await client.flush();
    assert.equal(result.delivered, 3);
    const bodies = transport.calls.slice(1).map((c) => c.body.toString("utf8"));
    assert.equal(bodies.length, 3);
    assert.equal(new Set(bodies).size, 1, "a retry must send the identical body");
    assert.deepEqual(client.slept, [1000, 2000]);
    assert.equal(client.stats().retries, 2);
  });

  test("headers carry the key and nothing secret goes elsewhere", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 1);
    await client.flush();
    const call = transport.calls[0];
    assert.equal(call.headers["X-API-Key"], KEY);
    assert.equal(call.headers["Content-Type"], "application/json");
    assert.ok(!call.url.includes(KEY));
    assert.ok(!call.body.includes(KEY));
  });

  test("a partial batch rejects and requeues by index", async () => {
    const errors = [
      { index: 1, code: "VALIDATION_FAILED", message: "bad" },
      { index: 3, code: "QUEUE_FULL", message: "queue unavailable" },
    ];
    const transport = new ScriptedTransport(acceptedSingle(), acceptedBatch(5, { errors }));
    const rejected = [];
    const client = makeClient(transport, { sessionStartEvent: false, flushSize: 50, onEventRejected: (e, i) => rejected.push([e, i]) });
    const ids = trackN(client, 6);
    const err = await rejection(client.flush());
    assert.ok(err instanceof MetricsisRetryableError);
    assert.equal(err.code, "QUEUE_FULL");
    assert.equal(rejected.length, 1);
    assert.equal(rejected[0][0].eventId, ids[2]);
    assert.equal(rejected[0][1].code, "VALIDATION_FAILED");
    assert.equal(rejected[0][1].requestId, "req-1");
    assert.equal(client.stats().buffered, 1);
    const result = await client.flush();
    assert.equal(result.delivered, 1);
    assert.equal(transport.eventsSent().at(-1).event_id, ids[4], "the requeued event keeps its id");
  });

  test("duplicates are counted, not failed", async () => {
    const transport = new ScriptedTransport(acceptedSingle({ duplicate: true }), acceptedBatch(2, { duplicates: 2 }));
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 3);
    const result = await client.flush();
    assert.deepEqual([result.delivered, result.duplicates], [0, 3]);
  });

  test("a 413 batch is split in halves until it fits", async () => {
    const tooLargeAboveTwo = async (_url, _headers, body) => {
      const n = JSON.parse(body.toString("utf8")).events.length;
      return n > 2 ? refusal(413, "PAYLOAD_TOO_LARGE") : acceptedBatch(n);
    };
    const transport = new ScriptedTransport(acceptedSingle(), ...Array(7).fill(tooLargeAboveTwo));
    const client = makeClient(transport, { sessionStartEvent: false, flushSize: 50 });
    const ids = trackN(client, 9);
    const result = await client.flush();
    assert.equal(result.delivered, 9);
    const delivered = transport.bodies().slice(1).filter((b) => b.events.length <= 2).flatMap((b) => b.events.map((e) => e.event_id));
    assert.deepEqual(delivered, ids.slice(1), "every event delivered once, in order");
  });

  test("a single event refused as too large is dropped and reported", async () => {
    const transport = new ScriptedTransport(acceptedSingle(), refusal(413, "PAYLOAD_TOO_LARGE"));
    const rejected = [];
    const client = makeClient(transport, { sessionStartEvent: false, onEventRejected: (_e, i) => rejected.push(i) });
    trackN(client, 2);
    const result = await client.flush();
    assert.equal(result.rejected, 1);
    assert.equal(rejected[0].code, "PAYLOAD_TOO_LARGE");
  });

  test("the usage warning reaches the listener once per hour", async () => {
    const warning = { "x-usage-warning": "80% of the monthly event quota used" };
    const transport = new ScriptedTransport(acceptedSingle(), reply(202, ACCEPTED_ONE, warning), reply(202, ACCEPTED_ONE, warning));
    const seen = [];
    const client = makeClient(transport, { sessionStartEvent: false });
    client.on("usageWarning", (text) => seen.push(text));
    trackN(client, 2);
    await client.flush();
    trackN(client, 1);
    await client.flush();
    assert.deepEqual(seen, ["80% of the monthly event quota used"]);
    client.time.mono += 3_601_000;
    transport.script.push(reply(202, ACCEPTED_ONE, warning));
    trackN(client, 1);
    await client.flush();
    assert.equal(seen.length, 2);
  });

  test("a listener that throws does not stop delivery", async () => {
    const transport = new ScriptedTransport(acceptedSingle(), reply(202, ACCEPTED_ONE, { "x-usage-warning": "w" }));
    const client = makeClient(transport, { sessionStartEvent: false });
    client.on("usageWarning", () => {
      throw new Error("listener");
    });
    trackN(client, 2);
    assert.equal((await client.flush()).delivered, 2);
  });

  test("a transport that throws anything is a retryable failure", async () => {
    const transport = new ScriptedTransport(...Array(4).fill(new Error(`secret detail ${KEY}`)));
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 1);
    const err = await rejection(client.flush());
    assert.ok(err instanceof MetricsisRetryableError);
    assert.ok(!err.message.includes(KEY) && !err.message.includes("secret detail"));
    assert.ok(!JSON.stringify(client.logs).includes("secret detail"));
  });

  test("flush with nothing buffered makes no request", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport);
    const result = await client.flush();
    assert.deepEqual([result.delivered, transport.calls.length], [0, 0]);
  });

  test("two flushes at once are serialized, not interleaved", async () => {
    let inFlight = 0;
    let most = 0;
    const slow = async () => {
      inFlight++;
      most = Math.max(most, inFlight);
      await new Promise((resolve) => setTimeout(resolve, 20));
      inFlight--;
      return acceptedSingle();
    };
    const transport = new ScriptedTransport(slow, slow, slow);
    const client = makeClient(transport, { sessionStartEvent: false, flushSize: 1 });
    client.track("reading", "dev-1");
    const first = client.flush();
    client.track("reading", "dev-1");
    const second = client.flush();
    await Promise.all([first, second]);
    assert.equal(most, 1);
    assert.equal(client.stats().buffered, 0);
  });

  test("an internal fault in a flush puts the events back instead of losing them", async () => {
    const transport = new ScriptedTransport(acceptedSingle(), new NetworkDown());
    const client = makeClient(transport, { sessionStartEvent: false });
    const ids = trackN(client, 4);
    client._env.random = () => {
      throw new Error("a fault with a secret detail");
    };
    const err = await rejection(client.flush());
    assert.ok(err instanceof MetricsisRetryableError);
    assert.equal(err.code, "SDK_INTERNAL");
    assert.ok(!err.message.includes("secret detail"));
    assert.equal(client.stats().buffered, 3, "the three events of the failed batch are back (the probe was delivered)");
    assert.equal(client.stats().internalErrors, 1);
    client._env.random = () => 0.5;
    const result = await client.flush();
    assert.equal(result.delivered, 3);
    assert.deepEqual(transport.eventsSent().slice(-3).map((e) => e.event_id), ids.slice(1));
  });

  test("a flush that waits for a busy flush longer than its deadline says so", async () => {
    const stuck = () => new Promise(() => undefined);
    const client = makeClient(new ScriptedTransport(stuck), { sessionStartEvent: false });
    client.track("reading", "dev-1");
    client._env.mono = () => performance.now();
    const running = client.flush(); // never settles: the transport never answers
    running.catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 10));
    const err = await rejection(client.flush(30));
    assert.equal(err.code, "SDK_FLUSH_BUSY");
  });
});

describe("the contract's status table", () => {
  const rows = CONTRACT.status_table.filter((row) => row.status !== 202);

  function setup(row, options = {}) {
    const answer = () => {
      const code = row.code ?? "X_UNKNOWN";
      const headers = row.status === 429 ? { "retry-after": "9" } : {};
      return refusal(row.status, code, "message from the server", headers, `req-${row.status}`);
    };
    const transport = new ScriptedTransport(...Array(40).fill(answer));
    const client = makeClient(transport, { sessionStartEvent: false, ...options });
    trackN(client, 3);
    return { client, transport };
  }

  for (const row of rows) {
    test(`${row.status} ${row.code ?? "(no code)"} is ${row.action}`, async () => {
      const rejected = [];
      const { client, transport } = setup(row, { onEventRejected: (e, i) => rejected.push([e, i]) });
      switch (row.action) {
        case "halt": {
          const err = await rejection(client.flush());
          assert.ok(err instanceof MetricsisAuthError);
          assert.equal(client.state, "halted");
          assert.equal(err.requestId, `req-${row.status}`);
          assert.equal(err.status, row.status);
          assert.equal(client.stats().buffered, 3, "nothing is lost");
          const calls = transport.calls.length;
          assert.ok((await rejection(client.flush())) instanceof MetricsisAuthError);
          assert.equal(transport.calls.length, calls, "a halted client does not spin");
          assert.equal(client.lastError.code, row.code ?? "X_UNKNOWN");
          break;
        }
        case "pause_plan": {
          assert.ok((await rejection(client.flush())) instanceof MetricsisPlanLimitError);
          assert.equal(client.state, "paused_plan");
          assert.equal(client.stats().buffered, 3);
          const calls = transport.calls.length;
          assert.ok((await rejection(client.flush())) instanceof MetricsisPlanLimitError);
          assert.equal(transport.calls.length, calls, "no hot retry");
          client.time.mono += (contract.PLAN_PROBE_SECONDS + 1) * 1000;
          transport.script = [acceptedSingle(), null];
          assert.equal((await client.flush()).delivered, 3);
          assert.equal(client.state, "running");
          break;
        }
        case "pause_rate": {
          const err = await rejection(client.flush());
          assert.ok(err instanceof MetricsisRetryableError);
          assert.equal(err.retryAfter, 9);
          assert.equal(client.state, "paused_rate");
          const calls = transport.calls.length;
          const again = await rejection(client.flush());
          assert.equal(transport.calls.length, calls);
          assert.ok(Math.abs(again.retryAfter - 9) < 1e-9);
          client.time.mono += 9000;
          transport.script = [acceptedSingle(), null];
          assert.equal((await client.flush()).delivered, 3);
          assert.equal(client.state, "running");
          break;
        }
        case "drop": {
          const result = await client.flush();
          assert.equal(client.state, "running");
          assert.equal(result.rejected, 3, "every event the server refuses for good is reported");
          assert.equal(rejected.length, 3);
          assert.equal(rejected[0][1].requestId, `req-${row.status}`);
          break;
        }
        case "retry": {
          const err = await rejection(client.flush());
          assert.ok(err instanceof MetricsisRetryableError);
          assert.equal(client.state, "running");
          assert.deepEqual(client.slept, [1000, 2000, 4000], "backoff 1s 2s 4s");
          assert.equal(transport.calls.length, 4, "one try and three retries");
          assert.equal(client.stats().buffered, 3, "nothing is lost");
          assert.equal(err.status, row.status);
          break;
        }
        case "split": {
          const result = await client.flush();
          assert.equal(result.rejected, 3, "split down to single events, which are dropped");
          assert.equal(client.state, "running");
          break;
        }
        default:
          assert.fail(`unhandled action ${row.action}`);
      }
    });
  }

  test("a 413 on the probe drops that one event", async () => {
    const transport = new ScriptedTransport(refusal(413, "PAYLOAD_TOO_LARGE"));
    const rejected = [];
    const client = makeClient(transport, { sessionStartEvent: false, onEventRejected: (e) => rejected.push(e) });
    const ids = trackN(client, 3);
    const result = await client.flush();
    assert.equal(result.rejected, 1);
    assert.equal(rejected[0].eventId, ids[0]);
    assert.equal(result.delivered, 2);
  });

  test("a state is surfaced once: one log line and one error event", async () => {
    const transport = new ScriptedTransport(...Array(5).fill(refusal(401, "AUTH_INVALID_API_KEY", "revoked")));
    const client = makeClient(transport, { sessionStartEvent: false });
    const events = [];
    const changes = [];
    client.on("error", (e) => events.push(e));
    client.on("stateChange", (c) => changes.push(c));
    trackN(client, 1);
    for (let i = 0; i < 3; i++) {
      assert.ok((await rejection(client.flush())) instanceof MetricsisAuthError);
    }
    const halted = client.logs.filter((r) => r.level === "error");
    assert.equal(halted.length, 1);
    assert.ok(halted[0].message.includes("revoked"));
    assert.ok(halted[0].message.includes("request_id=req-e"));
    assert.equal(events.length, 1);
    assert.equal(events[0].code, "AUTH_INVALID_API_KEY");
    assert.deepEqual(changes.map((c) => [c.from, c.to]), [["running", "halted"]]);
    assert.equal(changes[0].error.requestId, "req-e");
  });

  test("an error with no listener does not throw", async () => {
    const transport = new ScriptedTransport(refusal(402, "PLAN_LIMIT_REACHED", "monthly limit"));
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 1);
    assert.ok((await rejection(client.flush())) instanceof MetricsisPlanLimitError);
    assert.equal(client.state, "paused_plan");
  });

  test("a halted client keeps buffering up to the cap", async () => {
    const transport = new ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY"));
    const client = makeClient(transport, { sessionStartEvent: false, maxBufferEvents: 10, flushSize: 2 });
    trackN(client, 3);
    assert.ok((await rejection(client.flush())) instanceof MetricsisAuthError);
    trackN(client, 20);
    assert.equal(client.stats().buffered, 10);
    assert.equal(client.state, "halted");
  });
});

describe("the clock", () => {
  test("a client time offset refusal keeps the events and probes later", async () => {
    const refused = refusal(400, "VALIDATION_FAILED", "invalid client time offset");
    const transport = new ScriptedTransport(refused, acceptedSingle({ offsetMs: 0 }), null);
    const client = makeClient(transport, { sessionStartEvent: false });
    const errors = [];
    client.on("error", (e) => errors.push(e));
    trackN(client, 3);
    const err = await rejection(client.flush());
    assert.ok(err instanceof MetricsisRetryableError);
    assert.equal(err.retryAfter, contract.CLOCK_RETRY_SECONDS);
    assert.equal(client.stats().buffered, 3, "no event is lost to a clock fault");
    assert.equal(errors.length, 1);
    const calls = transport.calls.length;
    assert.ok((await rejection(client.flush())) instanceof MetricsisRetryableError);
    assert.equal(transport.calls.length, calls, "one probe a minute, not one per flush");
    client.time.mono += (contract.CLOCK_RETRY_SECONDS + 1) * 1000;
    assert.equal((await client.flush()).delivered, 3);
  });

  test("a clock running far ahead is a clock fault, not a bad event", async () => {
    const tooFar = reply(400, {
      error: {
        code: "VALIDATION_FAILED",
        message: "Validation failed",
        details: [{ field: "event_time", reason: "too_far_future", message: "future" }],
      },
      meta: { request_id: "req-f" },
    });
    const rejected = [];
    const client = makeClient(new ScriptedTransport(tooFar), { sessionStartEvent: false, onEventRejected: (e) => rejected.push(e) });
    trackN(client, 3);
    assert.ok((await rejection(client.flush())) instanceof MetricsisRetryableError);
    assert.deepEqual([client.stats().buffered, rejected], [3, []]);
  });

  test("an event whose own time is bad is dropped, not held", async () => {
    const tooFar = reply(400, {
      error: {
        code: "VALIDATION_FAILED",
        message: "Validation failed",
        details: [{ field: "event_time", reason: "too_far_past", message: "past" }],
      },
      meta: { request_id: "req-f" },
    });
    const rejected = [];
    const client = makeClient(new ScriptedTransport(tooFar), { sessionStartEvent: false, onEventRejected: (e) => rejected.push(e) });
    client.track("reading", "dev-1", {}, { eventTime: new Date(T0_MS - 36 * 3_600_000) });
    client.track("reading", "dev-1");
    const result = await client.flush();
    assert.deepEqual([result.rejected, result.delivered, rejected.length], [1, 1, 1]);
  });
});

describe("shutdown", () => {
  test("shutdown drains and further use is harmless", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport);
    trackN(client, 5);
    await client.shutdown();
    assert.equal(transport.eventsSent().length, 6);
    assert.equal(client.state, "closed");
    assert.equal(client.track("reading", "dev-1"), null);
    assert.equal(client.stats().droppedClosed, 1);
    assert.equal((await client.flush()).delivered, 0);
    await client.shutdown();
  });

  test("two shutdowns at once share one drain", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport);
    trackN(client, 2);
    await Promise.all([client.shutdown(), client.shutdown()]);
    assert.equal(transport.eventsSent().length, 3);
  });

  test("shutdown is bounded when the platform is down", async () => {
    const transport = new ScriptedTransport(...Array(50).fill(new NetworkDown()));
    const client = makeClient(transport, { shutdownTimeout: 5000 });
    trackN(client, 3);
    const started = client.time.mono;
    await client.shutdown();
    assert.ok(client.time.mono - started <= 5000);
    assert.equal(client.stats().droppedOnClose, 4);
    assert.equal(client.state, "closed");
  });

  test("shutdown does not hang on a flush that never answers", async () => {
    const client = makeClient(new ScriptedTransport(() => new Promise(() => undefined)), { sessionStartEvent: false });
    client._env.mono = () => performance.now();
    client.track("reading", "dev-1");
    client.flush().catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 10));
    const started = performance.now();
    await client.shutdown(300);
    assert.ok(performance.now() - started < 2000);
    assert.equal(client.state, "closed");
  });
});

describe("secrets stay out", () => {
  test("the key is in no text the SDK produces", async () => {
    const transport = new ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY", "revoked"), ...Array(8).fill(new NetworkDown()));
    const rejected = [];
    const client = makeClient(transport, { onEventRejected: (e, i) => rejected.push([e, i]) });
    const errors = [];
    client.on("error", (e) => errors.push(e));
    trackN(client, 2);
    client.track("bad type", "dev");
    const err = await rejection(client.flush());
    const texts = [
      err.message,
      String(err),
      inspect(err, { depth: 6 }),
      JSON.stringify(err),
      inspect(client, { depth: 6, showHidden: true }),
      JSON.stringify(client),
      JSON.stringify(client.stats()),
      inspect(client.lastError),
      JSON.stringify(client.logs),
      inspect(errors, { depth: 6 }),
      inspect(rejected, { depth: 6 }),
      JSON.stringify(Object.keys(client)),
    ];
    for (const text of texts) {
      assert.ok(!text.includes(KEY), "the key is in a text");
      assert.ok(!text.includes(KEY.slice(6)), "the key's hex is in a text");
    }
  });

  test("payload bodies are never logged", async () => {
    const transport = new ScriptedTransport(...Array(8).fill(new NetworkDown()));
    const client = makeClient(transport, { sessionStartEvent: false });
    client.track("reading", "dev-1", { customer: "SENSITIVE-VALUE" });
    await rejection(client.flush());
    assert.ok(!JSON.stringify(client.logs).includes("SENSITIVE-VALUE"));
  });

  test("a bulk path logs a summary, not a line per event", async () => {
    const client = makeClient(new ScriptedTransport(), { sessionStartEvent: false, flushSize: 1000, maxBufferEvents: 20_000 });
    trackN(client, 500);
    await client.flush();
    assert.ok(client.logs.length <= 3);
  });

  test("the default logger writes warnings and errors only, a null logger writes nothing", () => {
    const written = [];
    const originalWarn = console.warn;
    console.warn = (message) => written.push(message);
    try {
      new Metricsis({ apiKey: KEY, endpoint: "http://127.0.0.1:1", allowInsecureHttp: true, background: false, persistence: false });
      new Metricsis({ apiKey: KEY, endpoint: "http://127.0.0.1:1", allowInsecureHttp: true, background: false, persistence: false, logger: null });
    } finally {
      console.warn = originalWarn;
    }
    assert.equal(written.length, 1);
    assert.ok(written[0].includes("unencrypted"));
    assert.ok(!written[0].includes(KEY));
  });
});

describe("the background loop", () => {
  function background(transport, options = {}) {
    return new Metricsis({
      apiKey: KEY, endpoint: "https://api.example.test", transport, persistence: false, logger: null,
      flushInterval: 100, ...options,
    });
  }

  test("sixteen producers lose and duplicate nothing", async () => {
    const transport = new ScriptedTransport();
    const client = background(transport, { flushSize: 20, flushInterval: 50, maxBufferEvents: 100_000 });
    const perTask = 400;
    const ids = await Promise.all(
      Array.from({ length: 16 }, async (_unused, slot) => {
        const mine = [];
        for (let i = 0; i < perTask; i++) {
          mine.push(client.track("reading", `dev-${slot}`, { i }));
          if (i % 25 === 0) {
            await new Promise((resolve) => setImmediate(resolve));
          }
        }
        return mine;
      }),
    );
    await client.shutdown(10_000);
    const tracked = new Set(ids.flat());
    assert.equal(tracked.size, 16 * perTask);
    const sent = transport.eventsSent();
    const sentIds = sent.filter((e) => e.event_type === "reading").map((e) => e.event_id);
    assert.deepEqual([...sentIds].sort(), [...tracked].sort(), "every event delivered exactly once");
    const seqs = sent.map((e) => e.payload._seq).sort((a, b) => a - b);
    assert.deepEqual(seqs, seqs.map((_s, i) => i), "the sequence has no gap and no repeat");
    assert.equal(client.stats().buffered, 0);
  });

  test("the interval flushes without the caller", async () => {
    const transport = new ScriptedTransport();
    const client = background(transport, { flushSize: 500, flushInterval: 100 });
    client.track("reading", "dev-1");
    await waitFor(() => transport.eventsSent().length === 2);
    await client.shutdown();
  });

  test("reaching the flush size flushes early", async () => {
    const transport = new ScriptedTransport();
    const client = background(transport, { flushSize: 5, flushInterval: 3_600_000, sessionStartEvent: false });
    trackN(client, 5);
    await waitFor(() => transport.eventsSent().length === 5);
    await client.shutdown();
  });

  test("a paused background loop does not spin", async () => {
    const transport = new ScriptedTransport(refusal(429, "ING_RATE_LIMITED", "slow", { "retry-after": "30" }));
    const client = background(transport, { flushSize: 1, flushInterval: 50, sessionStartEvent: false });
    client.track("reading", "dev-1");
    await waitFor(() => client.state === "paused_rate");
    await new Promise((resolve) => setTimeout(resolve, 300));
    trackN(client, 20);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(transport.calls.length, 1, "no request while Retry-After has not passed");
    assert.equal(client.stats().buffered, 21);
    await client.shutdown(200);
  });

  test("a halted background loop makes no more requests", async () => {
    const transport = new ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY"));
    const client = background(transport, { flushSize: 1, flushInterval: 50, sessionStartEvent: false });
    client.track("reading", "dev-1");
    await waitFor(() => client.state === "halted");
    trackN(client, 10);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(transport.calls.length, 1);
    await client.shutdown(200);
  });

  test("a network failure in the background keeps the events and delivers after the retry", async () => {
    const transport = new ScriptedTransport(new NetworkDown());
    const client = background(transport, { flushSize: 1, flushInterval: 50, sessionStartEvent: false });
    client._env.random = () => 0; // a short backoff
    client.track("reading", "dev-1");
    await waitFor(() => client.stats().delivered === 1, 8000);
    assert.ok(client.stats().retries >= 1);
    await client.shutdown();
  });

  test("shutdown interrupts a backoff and keeps the events", async () => {
    const transport = new ScriptedTransport(...Array(10).fill(new NetworkDown()));
    const client = background(transport, { flushSize: 1, flushInterval: 50, sessionStartEvent: false });
    client.track("reading", "dev-1");
    await waitFor(() => transport.calls.length >= 1);
    const started = Date.now();
    await client.shutdown(500);
    assert.ok(Date.now() - started < 3000, "a backoff of seconds did not hold the shutdown");
    assert.equal(client.state, "closed");
  });
});

describe("configuration", () => {
  const base = { apiKey: KEY, endpoint: "https://api.example.test", background: false, persistence: false, logger: null };

  test("bad settings are refused before any I/O", () => {
    const bad = [
      { flushSize: 0 }, { flushSize: 1001 }, { flushSize: 1.5 }, { flushSize: "20" }, { flushInterval: 0 }, { flushInterval: Number.NaN },
      { maxRetries: -1 }, { requestTimeout: 0 }, { maxBufferEvents: 5, flushSize: 20 }, { deviceId: "" }, { deviceId: "a".repeat(300) },
      { shutdownTimeout: -1 }, { persistence: { path: "" } }, { persistence: { maxBytes: 5 } }, { onEventRejected: "nope" },
      { colour: "red" }, { api_key: KEY },
    ];
    for (const extra of bad) {
      assert.throws(() => new Metricsis({ ...base, ...extra }), (err) => err.code === "SDK_CONFIG_INVALID", JSON.stringify(extra));
    }
    for (const options of [undefined, null, "key", [], 5]) {
      assert.throws(() => new Metricsis(options), (err) => err.code === "SDK_CONFIG_INVALID");
    }
  });

  test("an unknown option is named without echoing a value", () => {
    assert.throws(
      () => new Metricsis({ ...base, [`apiSecret${"x".repeat(100)}`]: KEY }),
      (err) => err.message.includes("unknown option") && !err.message.includes(KEY) && err.message.length < 120,
    );
  });

  test("the constructor does no I/O", () => {
    const transport = new ScriptedTransport();
    new Metricsis({ ...base, transport });
    assert.equal(transport.calls.length, 0);
  });

  test("plain http is refused unless allowed, and loud when allowed", () => {
    assert.throws(() => new Metricsis({ ...base, endpoint: "http://127.0.0.1:1" }), (err) => err.message.includes("unencrypted"));
    const logger = recordingLogger();
    new Metricsis({ ...base, endpoint: "http://127.0.0.1:1", allowInsecureHttp: true, logger });
    assert.ok(logger.records[0].message.includes("unencrypted"));
    assert.ok(!logger.records[0].message.includes(KEY));
  });

  test("the default endpoint is the platform's", () => {
    const client = new Metricsis({ apiKey: KEY, background: false, persistence: false, logger: null });
    assert.ok(inspect(client).includes("https://api.metricsis.com"));
  });

  test("inspect and JSON show no key and no private state", () => {
    const client = new Metricsis(base);
    assert.ok(!inspect(client).includes(KEY));
    assert.ok(!JSON.stringify(client).includes(KEY));
    assert.ok(!Object.getOwnPropertyNames(client).some((name) => /key/i.test(name)));
  });

  test("the error classes are distinguishable and carry code, status and request id", () => {
    const info = { code: "AUTH_INVALID_API_KEY", message: "revoked", status: 401, requestId: "r-1" };
    const error = new MetricsisAuthError(info);
    assert.equal(error.name, "MetricsisAuthError");
    assert.ok(error instanceof Error);
    assert.equal(error.message, "AUTH_INVALID_API_KEY: revoked");
    assert.deepEqual([error.code, error.status, error.requestId], ["AUTH_INVALID_API_KEY", 401, "r-1"]);
  });
});
