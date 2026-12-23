// The clock check (GET /v1/time): the pure skew function against the shared vectors,
// the schedule in ClockSync, the client's use of it, and FetchTransport's `get`.
// Mirrors node/tests/clock_check.test.mjs. This SDK's flush() takes no time budget,
// so the Node cases that pass one have no twin here; a page that is going away has one.
import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";
import { ClockSync, isTooFar, skewFromTimeAnswer, zoneHint } from "../dist/esm/clock.js";
import * as contract from "../dist/esm/contract.js";
import { formatTime } from "../dist/esm/event.js";
import { Metricsis } from "../dist/esm/index.js";
import { FetchTransport, TransportError } from "../dist/esm/transport.js";
import { Stub } from "./stub.mjs";
import {
  BASE,
  ClockTransport,
  FakePage,
  KEY,
  makeClient,
  NetworkDown,
  pageClient,
  refusal,
  rejection,
  reply,
  ScriptedTransport,
  T0,
  timeAnswer,
  trackN,
  VECTORS,
} from "./support.mjs";

const T0_MS = T0 * 1000;
const HOUR = 3_600_000;
const SIX_HOURS = contract.CLOCK_CHECK_SECONDS * 1000;

/** A client whose platform clock is the device clock plus `skewMs`. */
function skewed(skewMs, options = {}) {
  let client;
  const transport = new ClockTransport(() => client.time.wall + skewMs);
  client = makeClient(transport, { sessionStartEvent: false, ...options });
  return { client, transport };
}

const warnings = (client) => client.logs.filter((r) => r.level === "warn");

describe("skewFromTimeAnswer, isTooFar and zoneHint: the shared vectors", () => {
  test("every vector", () => {
    assert.ok(VECTORS.clock_check.length >= 20);
    for (const v of VECTORS.clock_check) {
      const skew = skewFromTimeAnswer(v.sent_ms, v.received_ms, v.body);
      assert.equal(skew, v.expect.skew_ms, v.name);
      if (v.expect.skew_ms !== null) {
        assert.equal(isTooFar(skew), v.expect.too_far, `${v.name}: too_far`);
        assert.equal(zoneHint(skew), v.expect.zone_hint, `${v.name}: zone_hint`);
      }
    }
  });

  test("garbage in is null, never a throw", () => {
    for (const body of [null, undefined, 7, "x", true, {}, [], { data: null }, { data: "x" }, { data: [] }, { data: { unix_ms: NaN } }, { data: { unix_ms: Infinity } }]) {
      assert.equal(skewFromTimeAnswer(1_792_336_800_000, 1_792_336_800_100, body), null);
    }
    assert.equal(skewFromTimeAnswer(NaN, 1, { data: { unix_ms: 1_792_336_800_000 } }), null);
    assert.equal(skewFromTimeAnswer(1, NaN, { data: { unix_ms: 1_792_336_800_000 } }), null);
    assert.equal(skewFromTimeAnswer(-Infinity, 1, { data: { unix_ms: 1_792_336_800_000 } }), null);
  });

  test("zoneHint at the edges of its hour range", () => {
    // Under an hour, even when it is near one, is a drifting clock; past 26 hours is no zone.
    assert.equal(zoneHint(55 * 60_000), true, "55 minutes is within 5 minutes of one hour");
    assert.equal(zoneHint(54 * 60_000), false);
    assert.equal(zoneHint(-(26 * HOUR + 5 * 60_000)), true);
    assert.equal(zoneHint(26 * HOUR + 5 * 60_000 + 1), false);
    assert.equal(zoneHint(2.5 * HOUR), false);
  });
});

describe("ClockSync: the check's schedule", () => {
  test("due until a check ran, then for six hours not", () => {
    const sync = new ClockSync();
    assert.ok(sync.checkDue(0));
    sync.recordCheck(10_800_000, 1000);
    assert.ok(!sync.checkDue(1000 + SIX_HOURS - 1));
    assert.ok(sync.checkDue(1000 + SIX_HOURS));
  });

  test("a failed check is asked again after five minutes", () => {
    const sync = new ClockSync();
    sync.checkFailed(1000);
    assert.ok(!sync.checkDue(1000 + 299_999));
    assert.ok(sync.checkDue(1000 + contract.CLOCK_CHECK_RETRY_SECONDS * 1000));
  });

  test("a check's measurement replaces the probe for the check's period", () => {
    const sync = new ClockSync();
    assert.ok(sync.needsProbe(0));
    sync.recordCheck(10_800_000, 1000);
    assert.equal(sync.offsetMs, 10_800_000);
    assert.equal(sync.appliedMs(), 10_800_000);
    assert.equal(sync.source, "server");
    assert.ok(!sync.needsProbe(1000 + HOUR + 1), "an hour is past the probe's period but not the check's");
    assert.ok(!sync.needsProbe(1000 + SIX_HOURS - 1));
    assert.ok(sync.needsProbe(1000 + SIX_HOURS));
  });

  test("a probe's measurement keeps the probe's own period and leaves the check's schedule alone", () => {
    const sync = new ClockSync();
    sync.recordCheck(0, 1000);
    sync.record(0, 2000);
    assert.ok(sync.needsProbe(2000 + HOUR));
    assert.ok(!sync.checkDue(2000 + HOUR), "the next check is still six hours after the last one");
  });

  test("a small skew is recorded but not applied", () => {
    const sync = new ClockSync();
    sync.recordCheck(20_000, 0);
    assert.equal(sync.offsetMs, 20_000);
    assert.equal(sync.appliedMs(), 0);
  });
});

describe("the client's clock check", () => {
  test("the first flush asks the platform the time before it sends anything and sends a batch", async () => {
    const { client, transport } = skewed(3 * HOUR);
    trackN(client, 3);
    const result = await client.flush();
    assert.equal(result.delivered, 3);
    assert.deepEqual(transport.order, ["GET", "POST"]);
    assert.equal(transport.getCalls[0].url, `${BASE}/v1/time`);
    assert.deepEqual(transport.getCalls[0].headers, { Accept: "application/json" }, "no key and no other header");
    assert.equal(transport.calls.length, 1);
    assert.equal(transport.calls[0].url, `${BASE}/v1/events/batch`, "no single-event probe");
    assert.ok(!("X-Client-Time" in transport.calls[0].headers));
    for (const item of transport.bodies()[0].events) {
      assert.equal(item.event_time, formatTime(T0_MS + 3 * HOUR), "three hours behind: times are corrected by +3 h");
    }
    assert.equal(client.stats().clockSource, "server");
    assert.equal(client.stats().clockOffsetMs, 3 * HOUR);
  });

  test("a clock that is far behind is warned about once, with direction, amount and zone hint", async () => {
    const { client } = skewed(3 * HOUR);
    trackN(client, 2);
    await client.flush();
    const found = warnings(client);
    assert.equal(found.length, 1);
    assert.match(found[0].message, /^metricsis: /);
    assert.match(found[0].message, /clock \(or its time zone\) is 3 hours behind the platform's/);
    assert.match(found[0].message, /check the device's date, time and time zone/);
    assert.match(found[0].message, /corrected by that amount/);
    assert.ok(!/ [—–] /.test(found[0].message) && !found[0].message.includes("—"), "no dash joins the clauses");
  });

  test("a clock that is ahead says so, and an odd amount carries no zone hint", async () => {
    const { client, transport } = skewed(-(20 * 60_000));
    trackN(client, 2);
    await client.flush();
    const found = warnings(client);
    assert.equal(found.length, 1);
    assert.match(found[0].message, /clock is 20 minutes ahead of the platform's/);
    assert.ok(!/or its time zone/.test(found[0].message));
    assert.equal(transport.bodies()[0].events[0].event_time, formatTime(T0_MS - 20 * 60_000));
  });

  test("an offset of more than a day, which the probe cannot learn, is applied from the check", async () => {
    const { client, transport } = skewed(30 * HOUR);
    trackN(client, 2);
    await client.flush();
    assert.equal(transport.calls[0].url, `${BASE}/v1/events/batch`);
    assert.equal(transport.bodies()[0].events[0].event_time, formatTime(T0_MS + 30 * HOUR));
    assert.match(warnings(client)[0].message, /30 hours behind/);
  });

  test("days are said in days", async () => {
    const { client } = skewed(-3.5 * 24 * HOUR);
    trackN(client, 1);
    await client.flush();
    assert.match(warnings(client)[0].message, /is 3\.5 days ahead of the platform's/);
  });

  test("a clock that is right gets no warning and no correction", async () => {
    const { client, transport } = skewed(0);
    trackN(client, 2);
    await client.flush();
    assert.deepEqual(transport.order, ["GET", "POST"]);
    assert.equal(warnings(client).length, 0);
    assert.equal(transport.bodies()[0].events[0].event_time, formatTime(T0_MS));
    assert.equal(client.stats().clockSource, "server");
  });

  test("a skew of five minutes or less is not warned about", async () => {
    const { client } = skewed(300_000);
    trackN(client, 1);
    await client.flush();
    assert.equal(warnings(client).length, 0);
  });

  test("no second request within six hours, a second one and a second warning after", async () => {
    const { client, transport } = skewed(3 * HOUR);
    trackN(client, 1);
    await client.flush();
    client.time.mono += SIX_HOURS - 1000;
    trackN(client, 1);
    await client.flush();
    assert.equal(transport.getCalls.length, 1);
    assert.equal(warnings(client).length, 1);
    client.time.mono += 2000;
    trackN(client, 1);
    await client.flush();
    assert.equal(transport.getCalls.length, 2);
    assert.equal(warnings(client).length, 2);
    assert.deepEqual(transport.order, ["GET", "POST", "POST", "GET", "POST"]);
    assert.ok(transport.calls.every((c) => c.url.endsWith("/v1/events/batch")), "a good check never needs the probe");
  });

  test("a flush with nothing to send does not make the request", async () => {
    const { client, transport } = skewed(3 * HOUR);
    await client.flush();
    assert.equal(transport.getCalls.length, 0);
  });

  test("the request is bounded by the request timeout", async () => {
    const { client, transport } = skewed(0);
    trackN(client, 1);
    await client.flush();
    assert.equal(transport.getCalls[0].timeoutMs, contract.REQUEST_TIMEOUT_SECONDS * 1000);
  });

  test("closing does not start a check", async () => {
    const { client, transport } = skewed(3 * HOUR);
    trackN(client, 2);
    await client.shutdown();
    assert.equal(transport.getCalls.length, 0);
  });

  test("the key is in neither the request nor the log", async () => {
    const { client, transport } = skewed(3 * HOUR);
    trackN(client, 2);
    await client.flush();
    const seen = JSON.stringify(transport.getCalls);
    assert.ok(!seen.includes(KEY));
    assert.ok(!/x-api-key/i.test(seen));
    const logged = JSON.stringify(client.logs);
    assert.ok(!logged.includes(KEY));
    assert.ok(!logged.includes("api.example.test"));
    assert.ok(!logged.includes("req-t"), "nothing the server said is copied into the log");
  });
});

describe("a page that is going away", () => {
  let page;
  beforeEach(() => {
    page = new FakePage().install();
  });
  afterEach(() => {
    page.uninstall();
  });

  test("does not start a check: the keepalive send goes at once", async () => {
    let client;
    const transport = new ClockTransport(() => client.time.wall + 3 * HOUR);
    client = pageClient(page, transport);
    trackN(client, 2);
    page.hide();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(transport.getCalls.length, 0);
    assert.deepEqual(transport.order, ["POST"]);
    assert.equal(transport.calls[0].keepalive, true);
    await client.shutdown();
  });
});

describe("a check without an answer", () => {
  const failures = {
    "a 404": () => refusal(404, "NOT_FOUND", "no such route"),
    "a 429": () => refusal(429, "AUTH_RATE_LIMITED", "Too many requests.", { "retry-after": "30" }),
    "a 500": () => refusal(500, "INTERNAL_ERROR", "boom"),
    "a redirect": () => reply(302, ""),
    "a network error": () => new NetworkDown(),
    "a body that is not JSON": () => reply(200, "<html>not the api</html>"),
    "a body without unix_ms": () => reply(200, { data: { server_time: "2026-10-18T15:20:00Z" } }),
    "a unix_ms that is a string": () => reply(200, { data: { unix_ms: String(T0_MS) } }),
  };

  for (const [name, make] of Object.entries(failures)) {
    test(`${name}: no warning, the probe runs as before, the next try after five minutes`, async () => {
      const { client, transport } = skewed(3 * HOUR);
      transport.getScript.push(make());
      trackN(client, 3);
      const result = await client.flush();
      assert.equal(result.delivered, 3);
      assert.equal(warnings(client).length, 0);
      assert.equal(client.state, "running");
      assert.deepEqual(transport.calls.map((c) => c.url.split("/v1/")[1]), ["events", "events/batch"]);
      assert.equal(transport.calls[0].headers["X-Client-Time"], formatTime(T0_MS));
      assert.deepEqual(client.slept, [], "nothing is retried inside the flush");
      assert.equal(client.stats().clockSource, "server", "the probe measured it");
      client.time.mono += 299_000;
      trackN(client, 1);
      await client.flush();
      assert.equal(transport.getCalls.length, 1, "not before five minutes");
      client.time.mono += 2000;
      trackN(client, 1);
      await client.flush();
      assert.equal(transport.getCalls.length, 2);
      assert.equal(warnings(client).length, 1, "the second check, which answers, is the first warning");
    });
  }

  test("a round trip over 30 seconds is not used", async () => {
    const { client, transport } = skewed(3 * HOUR);
    transport.getScript.push(() => {
      client.time.wall += 31_000;
      return timeAnswer(client.time.wall);
    });
    trackN(client, 2);
    await client.flush();
    assert.equal(warnings(client).length, 0);
    assert.equal(transport.calls[0].url, `${BASE}/v1/events`);
  });

  test("a transport whose get throws outright does not stop the flush", async () => {
    const { client, transport } = skewed(0);
    transport.getScript.push(() => {
      throw new TypeError("secret detail " + KEY);
    });
    trackN(client, 2);
    const result = await client.flush();
    assert.equal(result.delivered, 2);
    assert.equal(client.state, "running");
    assert.ok(!JSON.stringify(client.logs).includes("secret detail"));
  });

  test("a logger that throws on the warning does not stop the flush", async () => {
    const { client } = skewed(3 * HOUR, {
      logger: {
        warn: () => {
          throw new Error("logger down");
        },
        error: () => undefined,
      },
    });
    trackN(client, 2);
    const result = await client.flush();
    assert.equal(result.delivered, 2);
    assert.equal(client.stats().clockOffsetMs, 3 * HOUR, "the measurement was kept");
  });

  test("a 429 on the check does not pause the client", async () => {
    const { client, transport } = skewed(0);
    transport.getScript.push(refusal(429, "AUTH_RATE_LIMITED", "Too many requests.", { "retry-after": "600" }));
    trackN(client, 2);
    await client.flush();
    assert.equal(client.state, "running");
    trackN(client, 1);
    assert.equal((await client.flush()).delivered, 1);
  });
});

describe("a transport without get", () => {
  test("behaves exactly as before: the first send is the single-event probe", async () => {
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false });
    trackN(client, 3);
    await client.flush();
    assert.deepEqual(transport.calls.map((c) => c.url.split("/v1/")[1]), ["events", "events/batch"]);
    assert.equal(transport.calls[0].headers["X-Client-Time"], formatTime(T0_MS));
    assert.equal(warnings(client).length, 0);
  });
});

describe("FetchTransport.get against a fake fetch", () => {
  let calls;
  let original;
  beforeEach(() => {
    calls = [];
    original = globalThis.fetch;
  });
  afterEach(() => {
    globalThis.fetch = original;
  });

  test("a GET with no body, no cookie, no referrer, no cache, no redirect, not keepalive", async () => {
    globalThis.fetch = async (url, init) => {
      calls.push({ url, init });
      return { status: 200, type: "basic", headers: new Headers(), arrayBuffer: async () => new TextEncoder().encode('{"data":{"unix_ms":1}}').buffer };
    };
    const answer = await new FetchTransport().get(`${BASE}/v1/time`, { Accept: "application/json" }, 1000);
    assert.equal(answer.status, 200);
    const { url, init } = calls[0];
    assert.equal(url, `${BASE}/v1/time`);
    assert.equal(init.method, "GET");
    assert.equal(init.body, undefined);
    assert.equal(init.credentials, "omit");
    assert.equal(init.mode, "cors");
    assert.equal(init.cache, "no-store");
    assert.equal(init.redirect, "manual");
    assert.equal(init.referrerPolicy, "no-referrer");
    assert.equal(init.keepalive, false);
    assert.ok(init.signal instanceof AbortSignal);
    assert.deepEqual(init.headers, { Accept: "application/json" });
  });

  test("a browser's opaque redirect is a redirect status, not an answer", async () => {
    globalThis.fetch = async () => ({ status: 0, type: "opaqueredirect", headers: new Headers(), arrayBuffer: async () => new ArrayBuffer(0) });
    assert.equal((await new FetchTransport().get(`${BASE}/v1/time`, {}, 1000)).status, 302);
  });

  test("the timeout aborts it, and a failure names nothing", async () => {
    globalThis.fetch = (_url, init) => new Promise((_resolve, reject) => init.signal.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))));
    const err = await rejection(new FetchTransport().get(`${BASE}/v1/time`, {}, 50));
    assert.ok(err instanceof TransportError);
    assert.equal(err.kind, "timeout");
    globalThis.fetch = async () => {
      throw new TypeError(`Failed to fetch ${BASE}/v1/time`);
    };
    const failed = await rejection(new FetchTransport().get(`${BASE}/v1/time`, {}, 1000));
    assert.equal(failed.kind, "connection");
    assert.ok(!failed.message.includes("example"));
  });
});

describe("FetchTransport.get and a client over the wire", () => {
  test("get sends a bodyless GET with no key and reads the answer", async () => {
    const stub = await new Stub().listen();
    try {
      stub.timeScript = [{ status: 200, payload: { data: { unix_ms: T0_MS } } }];
      const answer = await new FetchTransport().get(`${stub.url}/v1/time`, { Accept: "application/json" }, 5000);
      assert.equal(answer.status, 200);
      assert.deepEqual(JSON.parse(Buffer.from(answer.body).toString()), { data: { unix_ms: T0_MS } });
      const seen = stub.timeRequests[0];
      assert.equal(seen.method, "GET");
      assert.deepEqual(stub.requests, [], "answered on the clock check track");
      assert.equal(seen.path, "/v1/time");
      assert.ok(!("x-api-key" in seen.headers));
      assert.equal(seen.headers.accept, "application/json");
      assert.equal(seen.headers.cookie, undefined);
      assert.equal(seen.headers.referer, undefined);
      assert.equal(seen.body.length, 0);
    } finally {
      await stub.close();
    }
  });

  test("get does not follow a redirect and refuses an oversize answer", async () => {
    const stub = await new Stub().listen();
    const elsewhere = await new Stub().listen();
    try {
      stub.timeScript = [
        { status: 302, headers: { Location: `${elsewhere.url}/v1/time` }, payload: Buffer.alloc(0) },
        { status: 200, payload: Buffer.alloc(contract.MAX_RESPONSE_BYTES + 10, 0x20) },
      ];
      const redirected = await new FetchTransport().get(`${stub.url}/v1/time`, {}, 5000);
      assert.equal(redirected.status, 302);
      assert.deepEqual(elsewhere.timeRequests, []);
      assert.deepEqual(elsewhere.requests, []);
      const err = await rejection(new FetchTransport().get(`${stub.url}/v1/time`, {}, 5000));
      assert.ok(err instanceof TransportError);
      assert.equal(err.kind, "too_large");
    } finally {
      await stub.close();
      await elsewhere.close();
    }
  });

  test("get times out and its error text carries no address", async () => {
    const stub = await new Stub().listen();
    try {
      stub.timeScript = [() => {}];
      const err = await rejection(new FetchTransport().get(`${stub.url}/v1/time`, {}, 200));
      assert.ok(err instanceof TransportError);
      assert.equal(err.kind, "timeout");
      assert.ok(!err.message.includes("127.0.0.1"));
    } finally {
      await stub.close();
    }
  });

  test("a client asks GET /v1/time without its key, then sends the batch with it", async () => {
    const stub = await new Stub().listen();
    const logs = [];
    const record = (level) => (message) => logs.push({ level, message });
    const client = new Metricsis({
      apiKey: KEY, endpoint: stub.url, allowInsecureHttp: true, background: false, persistence: false,
      sessionStartEvent: false,
      logger: { warn: record("warn"), error: record("error") },
    });
    try {
      stub.timeScript = [{ status: 200, payload: { data: { server_time: "x", unix_ms: Date.now() + 2 * HOUR }, meta: { request_id: "r" } } }];
      client.track("reading", "dev-1");
      const result = await client.flush();
      assert.equal(result.delivered, 1);
      assert.deepEqual(stub.timeRequests.map((r) => `${r.method} ${r.path}`), ["GET /v1/time"]);
      assert.ok(!("x-api-key" in stub.timeRequests[0].headers));
      assert.deepEqual(stub.requests.map((r) => `${r.method} ${r.path}`), ["POST /v1/events/batch"]);
      assert.equal(stub.requests[0].headers["x-api-key"], KEY);
      assert.equal(logs.filter((l) => l.message.includes("device's clock")).length, 1);
      assert.ok(!JSON.stringify(logs).includes(KEY));
    } finally {
      await client.shutdown();
      await stub.close();
    }
  });
});
