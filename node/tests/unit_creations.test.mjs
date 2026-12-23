// The unit creation notice: the pure reading of the shared vectors, then the client
// with a fake clock and fake timers (nothing here waits for real time).
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { Metricsis, MetricsisConfigError } from "../dist/esm/index.js";
import * as contract from "../dist/esm/contract.js";
import { readUnitCreations, unitCreationNotice, unitCreationQuery } from "../dist/esm/unit_creations.js";
import { ClockTransport, KEY, makeClient, NetworkDown, acceptedBatch, reply, ScriptedTransport, trackN, VECTORS } from "./support.mjs";

const SECOND = 1000;
const DELAY = contract.UNIT_CREATION_DELAY_SECONDS * SECOND;
const GAP = contract.UNIT_CREATION_MIN_GAP_SECONDS * SECOND;
const BASE = "https://api.example.test";

/** An answer with one created unit per [eventId, uniqueId, unitId]. */
function created(...rows) {
  return reply(200, {
    data: rows.map(([event_id, unique_id, unit_id]) => ({ event_id, event_type: "barcode_scan", unique_id, unit_id, created_at: "2026-11-18T10:00:00Z" })),
    meta: { request_id: "req-u" },
  });
}

/** A transport that answers the clock check as usual and keeps the unit creation
 * requests apart: `unitCalls`, answered from `unitScript` (empty answer when it runs out). */
class UnitTransport extends ClockTransport {
  constructor(...script) {
    super(() => 1_800_000_000_000, ...script);
    this.unitCalls = [];
    this.unitScript = [];
  }

  async get(url, headers, timeoutMs) {
    if (!url.includes("/unit-creations")) {
      return super.get(url, headers, timeoutMs);
    }
    this.unitCalls.push({ url, headers: { ...headers }, timeoutMs });
    const step = this.unitScript.shift();
    if (step instanceof Error) {
      throw step;
    }
    return step ?? reply(200, { data: [], meta: { request_id: "req-u" } });
  }

  askedIds() {
    return this.unitCalls.map((call) => new URL(call.url).searchParams.getAll("event_id"));
  }
}

/** A client on fake time and fake timers. `advance(ms)` moves the clock and runs the
 * timers that came due, then lets the requests they started finish. */
function harness(options = {}, transport = new UnitTransport()) {
  const client = makeClient(transport, { sessionStartEvent: false, ...options });
  const timers = [];
  client._env.setTimer = (run, ms) => {
    const timer = { run, at: client.time.mono + ms, cancelled: false };
    timers.push(timer);
    return timer;
  };
  client._env.clearTimer = (timer) => {
    timer.cancelled = true;
  };
  async function settle() {
    for (let i = 0; i < 5; i++) {
      await new Promise((resolve) => setImmediate(resolve));
    }
  }
  async function advance(ms) {
    client.time.mono += ms;
    client.time.wall += ms;
    for (;;) {
      const due = timers.filter((t) => !t.cancelled && t.at <= client.time.mono).sort((a, b) => a.at - b.at)[0];
      if (due === undefined) {
        break;
      }
      due.cancelled = true;
      due.run();
      await settle();
    }
    await settle();
  }
  /** Tracks `n` events and delivers them; returns their ids. */
  async function deliver(n) {
    const ids = trackN(client, n);
    await client.flush();
    return ids;
  }
  return { client, transport, timers, advance, deliver, live: () => timers.filter((t) => !t.cancelled) };
}

const infoLines = (client) => client.logs.filter((r) => r.level === "info").map((r) => r.message);

describe("the shared vectors", () => {
  test("the constants are the contract's", () => {
    assert.equal(contract.PATH_UNIT_CREATIONS, "/v1/key/unit-creations");
    assert.equal(contract.UNIT_CREATION_DELAY_SECONDS, 15);
    assert.equal(contract.UNIT_CREATION_MAX_IDS, 100);
  });

  test("query", () => {
    assert.ok(VECTORS.unit_creations.query.length >= 2);
    for (const v of VECTORS.unit_creations.query) {
      assert.equal(unitCreationQuery(v.ids), v.expect, v.name);
    }
  });

  test("only ids shaped like event ids are sent", () => {
    assert.equal(unitCreationQuery(["not an id", "01JD0000000000000000000001", "x&event_id=y"]), "event_id=01JD0000000000000000000001");
    assert.equal(unitCreationQuery([]), "");
  });

  test("answers: rows, answered, stop, notices", () => {
    assert.ok(VECTORS.unit_creations.answers.length >= 20);
    for (const v of VECTORS.unit_creations.answers) {
      const got = readUnitCreations(v.status, v.body, v.asked);
      assert.equal(got.stop, v.expect.stop, `${v.name}: stop`);
      assert.deepEqual(
        got.rows.map((r) => ({ event_id: r.eventId, unique_id: r.uniqueId, unit_id: r.unitId })),
        v.expect.rows,
        `${v.name}: rows`,
      );
      assert.deepEqual(got.answered, v.expect.answered, `${v.name}: answered`);
      assert.deepEqual(got.rows.map(unitCreationNotice), v.expect.notices, `${v.name}: notices`);
    }
  });
});

describe("the client asks and says", () => {
  test("nothing is asked before the delay; then once, with the ids and the key in the header only", async () => {
    const h = harness();
    const ids = await h.deliver(3);
    await h.advance(DELAY - 1);
    assert.equal(h.transport.unitCalls.length, 0);
    await h.advance(1);
    assert.equal(h.transport.unitCalls.length, 1);
    const call = h.transport.unitCalls[0];
    assert.equal(call.url, `${BASE}/v1/key/unit-creations?${ids.map((id) => `event_id=${id}`).join("&")}`);
    assert.equal(call.headers["X-API-Key"], KEY);
    assert.ok(!call.url.includes(KEY));
    assert.equal(call.timeoutMs, contract.REQUEST_TIMEOUT_SECONDS * SECOND);
    await h.advance(3_600_000);
    assert.equal(h.transport.unitCalls.length, 1, "each id is asked once");
    assert.equal(h.client.state, "running");
  });

  test("a created unit is logged as one info line", async () => {
    const h = harness();
    const ids = await h.deliver(2);
    h.transport.unitScript.push(created([ids[1], "LOT-77", "u-1"]));
    await h.advance(DELAY);
    assert.deepEqual(infoLines(h.client), [`metricsis: You sent LOT-77. It did not exist, so it was created (event_id=${ids[1]})`]);
  });

  test("an unreadable unique_id is cleaned in the log line", async () => {
    const h = harness();
    const ids = await h.deliver(1);
    h.transport.unitScript.push(created([ids[0], "A\u001b[31mB\nC", "u-1"]));
    await h.advance(DELAY);
    assert.deepEqual(infoLines(h.client), [`metricsis: You sent A [31mB C. It did not exist, so it was created (event_id=${ids[0]})`]);
  });

  test("requests are at least ten seconds apart", async () => {
    const h = harness();
    await h.deliver(1);
    await h.advance(5 * SECOND);
    await h.deliver(1);
    await h.advance(10 * SECOND);
    assert.equal(h.transport.unitCalls.length, 1, "the first id is asked at 15 s");
    await h.advance(5 * SECOND - 1);
    await h.advance(1);
    assert.equal(h.transport.unitCalls.length, 1, "the second id is due at 20 s but the gap ends at 25 s");
    await h.advance(GAP - 5 * SECOND - 1);
    assert.equal(h.transport.unitCalls.length, 1, "24.999 s");
    await h.advance(1);
    assert.equal(h.transport.unitCalls.length, 2);
  });

  test("at most 100 ids a request, oldest first, the rest wait", async () => {
    const h = harness();
    const ids = await h.deliver(250);
    await h.advance(DELAY);
    assert.deepEqual(h.transport.askedIds(), [ids.slice(0, 100)]);
    await h.advance(GAP - 1);
    assert.equal(h.transport.unitCalls.length, 1);
    await h.advance(1);
    await h.advance(GAP);
    assert.deepEqual(h.transport.askedIds(), [ids.slice(0, 100), ids.slice(100, 200), ids.slice(200)]);
  });

  test("at most 1000 ids are kept: the oldest are forgotten", async () => {
    const h = harness();
    const ids = await h.deliver(1200);
    await h.advance(DELAY);
    for (let i = 0; i < 12; i++) {
      await h.advance(GAP);
    }
    const asked = h.transport.askedIds();
    assert.equal(asked.length, 10);
    assert.deepEqual(asked.flat(), ids.slice(200));
  });

  test("a unit is announced once, however many answers name it", async () => {
    const h = harness();
    const first = await h.deliver(1);
    h.transport.unitScript.push(created([first[0], "LOT-77", "u-1"]));
    await h.advance(DELAY);
    const second = await h.deliver(1);
    h.transport.unitScript.push(created([second[0], "LOT-77", "u-1"]));
    await h.advance(DELAY);
    assert.equal(h.transport.unitCalls.length, 2);
    assert.equal(infoLines(h.client).length, 1);
  });

  test("events the platform did not take are not asked about", async () => {
    const batch = (_url, _headers, body) => {
      const count = JSON.parse(Buffer.from(body).toString("utf8")).events.length;
      return acceptedBatch(count, {
        errors: [
          { index: 0, code: "VALIDATION_FAILED", message: "bad" },
          { index: 1, code: "QUEUE_FULL", message: "full" },
        ],
      });
    };
    const h = harness({ maxRetries: 0 }, new UnitTransport(batch));
    const ids = trackN(h.client, 3);
    await h.client.flush().catch(() => undefined);
    await h.advance(DELAY);
    assert.deepEqual(h.transport.askedIds().flat(), [ids[2]]);
  });

  test("401, 403, 404 and 405 stop the asking for good", async () => {
    for (const status of [401, 403, 404, 405]) {
      const h = harness();
      await h.deliver(1);
      h.transport.unitScript.push(reply(status, { error: { code: "X", message: "m" } }));
      await h.advance(DELAY);
      assert.equal(h.transport.unitCalls.length, 1, String(status));
      await h.deliver(1);
      await h.advance(3_600_000);
      assert.equal(h.transport.unitCalls.length, 1, `${status}: no second request`);
      assert.deepEqual(h.live(), []);
      assert.deepEqual(infoLines(h.client), []);
      assert.equal(h.client.state, "running");
    }
  });

  test("other failures drop that request, say nothing and keep asking", async () => {
    const h = harness();
    const a = await h.deliver(1);
    h.transport.unitScript.push(reply(500, { error: { code: "X", message: "m" } }));
    await h.advance(DELAY);
    const b = await h.deliver(1);
    h.transport.unitScript.push(new NetworkDown());
    await h.advance(DELAY);
    const c = await h.deliver(1);
    h.transport.unitScript.push(reply(200, "not json"));
    await h.advance(DELAY);
    const d = await h.deliver(1);
    h.transport.unitScript.push(created([d[0], "LOT-9", "u-9"]));
    await h.advance(DELAY);
    assert.deepEqual(h.transport.askedIds(), [a, b, c, d]);
    assert.deepEqual(h.client.logs.filter((r) => r.level !== "debug").map((r) => r.level), ["info"], "only the final notice was said");
    assert.equal(h.client.state, "running");
    assert.equal(h.client.stats().buffered, 0);
    assert.equal(h.client.lastError, null);
  });

  test("a throwing logger does not stop the next notice or the client", async () => {
    const lines = [];
    const logger = {
      debug: () => undefined,
      warn: () => undefined,
      error: () => undefined,
      info: (message) => {
        lines.push(message);
        if (lines.length === 1) {
          throw new Error("logger broke");
        }
      },
    };
    const h = harness({ logger });
    const ids = await h.deliver(2);
    h.transport.unitScript.push(created([ids[0], "A", "u-1"], [ids[1], "B", "u-2"]));
    await h.advance(DELAY);
    assert.equal(lines.length, 2);
    assert.equal(h.client.state, "running");
  });

  test("unitCreationNotice: false asks nothing", async () => {
    const h = harness({ unitCreationNotice: false });
    await h.deliver(5);
    await h.advance(3_600_000);
    assert.equal(h.transport.unitCalls.length, 0);
    assert.deepEqual(h.timers, []);
  });

  test("logger: null asks nothing (nobody could read the line)", async () => {
    const h = harness({ logger: null });
    await h.deliver(5);
    await h.advance(3_600_000);
    assert.equal(h.transport.unitCalls.length, 0);
    assert.deepEqual(h.timers, []);
  });

  test("no request after shutdown, and the timer is cancelled", async () => {
    const h = harness();
    await h.deliver(2);
    assert.equal(h.live().length, 1);
    await h.client.shutdown();
    assert.deepEqual(h.live(), []);
    await h.advance(3_600_000);
    assert.equal(h.transport.unitCalls.length, 0);
  });

  test("events delivered by the last flush at shutdown are not asked about", async () => {
    const h = harness();
    trackN(h.client, 2);
    await h.client.shutdown();
    assert.equal(h.client.stats().delivered, 2);
    await h.advance(3_600_000);
    assert.equal(h.transport.unitCalls.length, 0);
    assert.deepEqual(h.timers, []);
  });

  test("the key is in no logged line and no URL", async () => {
    const h = harness();
    const ids = await h.deliver(2);
    h.transport.unitScript.push(created([ids[0], "LOT-1", "u-1"]));
    await h.advance(DELAY);
    h.transport.unitScript.push(new NetworkDown());
    await h.deliver(1);
    await h.advance(DELAY);
    h.transport.unitScript.push(reply(403, { error: { code: "X", message: "m" } }));
    await h.deliver(1);
    await h.advance(DELAY);
    assert.ok(h.client.logs.length > 0);
    for (const record of h.client.logs) {
      assert.ok(!record.message.includes(KEY), record.message);
    }
    for (const call of h.transport.unitCalls) {
      assert.ok(!call.url.includes(KEY));
      assert.ok(!call.url.includes("mts_k_"));
    }
  });

  test("a custom transport without get does nothing", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 2);
    await client.flush();
    client.time.mono += 3_600_000;
    assert.ok(transport.calls.every((call) => !call.url.includes("unit-creations")));
    assert.deepEqual(client.logs.filter((r) => r.level !== "debug"), []);
  });

  test("the option must be a boolean", () => {
    assert.throws(() => makeClient(undefined, { unitCreationNotice: "no" }), MetricsisConfigError);
    assert.throws(() => makeClient(undefined, { unitCreationNotice: 0 }), MetricsisConfigError);
    makeClient(undefined, { unitCreationNotice: true });
  });

  test("the real timers do not keep the process alive", async () => {
    const transport = new UnitTransport();
    const client = new Metricsis({ apiKey: KEY, endpoint: BASE, background: false, persistence: false, logger: null, transport, sessionStartEvent: false });
    trackN(client, 1);
    await client.flush();
    const probe = client._env.setTimer(() => undefined, 60_000);
    assert.equal(probe.hasRef(), false);
    client._env.clearTimer(probe);
    await client.shutdown();
  });
});
