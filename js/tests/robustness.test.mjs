// Defects found in a review before the first public release, one test each: events kept
// when shutdown() runs out of time, an opt-out during a retry, a payload's toJSON, a logger that
// throws, the size limit of an answer, and answers the platform did not write.
import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";
import { Metricsis, MetricsisRetryableError } from "../dist/esm/index.js";
import { queueKey } from "../dist/esm/storage.js";
import { FetchTransport } from "../dist/esm/transport.js";
import { Stub } from "./stub.mjs";
import { acceptedBatch, acceptedSingle, BASE, ClockTransport, FakePage, KEY, makeClient, pageClient, recordingLogger, refusal, rejection, reply, ScriptedTransport, trackN, waitFor } from "./support.mjs";

const QUEUE = queueKey(KEY);
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

let page;
beforeEach(() => {
  page = new FakePage().install();
});
afterEach(() => {
  page.uninstall();
});
const storedIds = () => JSON.parse(page.storage.getItem(QUEUE) ?? '{"events":[]}').events.map((e) => e.id);

/** A step that answers only when `release` is called. */
function hanging() {
  const step = () => new Promise((resolve) => { step.release = resolve; });
  return step;
}

/** A client on the real clock: shutdown()'s budget is real time here. */
function liveClient(transport, options = {}) {
  const logger = recordingLogger();
  const client = new Metricsis({ apiKey: KEY, endpoint: BASE, sessionStartEvent: false, background: false, logger, transport, ...options });
  client.logs = logger.records;
  return client;
}

describe("shutdown() out of time", () => {
  test("a background flush held up by the clock check does not delete the saved queue", async () => {
    const check = hanging();
    const transport = new ClockTransport(() => Date.now());
    transport.getScript.push(check);
    const client = liveClient(transport, { background: true, flushInterval: 50 });
    const ids = trackN(client, 3);
    await waitFor(() => transport.getCalls.length === 1);
    await client.shutdown(100);
    assert.deepEqual(storedIds(), ids);
    check.release(reply(404, ""));
    await pause(100);
    assert.deepEqual(storedIds(), ids, "the late flush left the queue alone");
    assert.equal(transport.calls.length, 0, "and sent nothing after the shutdown");
  });

  test("the batch on the wire is saved, and a late answer removes only what it was for", async () => {
    const post = hanging();
    const transport = new ScriptedTransport(post);
    const client = liveClient(transport, { background: true, flushInterval: 50 });
    const ids = trackN(client, 3);
    await waitFor(() => post.release !== undefined);
    await client.shutdown(100);
    assert.deepEqual(storedIds(), ids, "the event being sent and the two behind it");
    post.release(acceptedSingle());
    await pause(100);
    assert.deepEqual(storedIds(), ids.slice(1));
    assert.equal(transport.calls.length, 1);
  });

  test("an event tracked during a flush that outlives the shutdown stays stored", async () => {
    const post = hanging();
    const client = liveClient(new ScriptedTransport(post));
    trackN(client, 1);
    const flushing = client.flush().catch(() => undefined);
    await waitFor(() => post.release !== undefined);
    const late = client.track("reading", "dev-1");
    await client.shutdown(100);
    post.release(acceptedSingle());
    await flushing;
    assert.deepEqual(storedIds(), [late]);
  });

  test("without a queue the batch on the wire is counted and warned about", async () => {
    const post = hanging();
    const client = liveClient(new ScriptedTransport(acceptedSingle(), post), { persistence: false });
    trackN(client, 3);
    client.flush().catch(() => undefined);
    await waitFor(() => post.release !== undefined);
    await client.shutdown(100);
    assert.equal(client.stats().dropped, 2);
    assert.ok(client.logs.some((l) => l.message.includes("2 event(s) still undelivered")));
    post.release(acceptedBatch(2));
  });
});

describe("opting out during a flush", () => {
  test("a batch being retried is not sent again, even after opting back in", async () => {
    for (const back of [false, true]) {
      const transport = new ScriptedTransport(refusal(503, "SERVICE_UNAVAILABLE"));
      const client = pageClient(page, transport);
      trackN(client, 2);
      let wake;
      client._env.sleep = () => new Promise((resolve) => { wake = resolve; });
      const flushing = client.flush();
      await waitFor(() => wake !== undefined);
      client.optOut();
      if (back) {
        client.optIn();
      }
      wake();
      const result = await flushing;
      assert.equal(transport.calls.length, 1, "the retry was not made");
      assert.deepEqual([result.delivered, result.pending], [0, 0]);
      assert.equal(client.stats().buffered, 0);
      assert.deepEqual(storedIds(), []);
      client.optIn();
    }
  });

  test("a request on the wire is aborted", async () => {
    const stub = await new Stub().listen();
    try {
      let closed = false;
      stub.script = [(_req, res) => res.on("close", () => { closed = true; })];
      const client = liveClient(new FetchTransport(), { endpoint: stub.url, allowInsecureHttp: true });
      trackN(client, 1);
      const flushing = client.flush();
      await waitFor(() => stub.requests.length === 1);
      client.optOut();
      await flushing;
      await waitFor(() => closed);
      assert.equal(stub.requests.length, 1);
    } finally {
      await stub.close();
    }
  });
});

describe("what the caller passes in", () => {
  test("a payload whose toJSON does not give an object is refused at track()", async () => {
    const refused = [];
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { sessionStartEvent: false, onEventRejected: (event, error) => refused.push(error.code) });
    for (const value of ["text", 5, null, [1], undefined]) {
      assert.equal(client.track("reading", "dev-1", { a: 1, toJSON: () => value }), null, String(value));
    }
    assert.deepEqual(refused, Array(5).fill("SDK_VALIDATION_FAILED"));
    assert.ok(client.track("reading", "dev-1", { toJSON: () => ({ b: 2 }) }));
    assert.equal((await client.flush()).delivered, 1);
    assert.equal(transport.eventsSent()[0].payload.b, 2);
  });

  test("a logger that throws or rejects never reaches the caller", async () => {
    const boom = () => { throw new Error("logger"); };
    const reject = async () => { throw new Error("logger"); };
    for (const fn of [boom, reject]) {
      const logger = { debug: fn, info: fn, warn: fn, error: fn };
      const client = makeClient(new ScriptedTransport(), { logger, endpoint: "http://api.example.test", allowInsecureHttp: true, sessionStartEvent: false });
      assert.equal(client.track("not valid!", "dev-1"), null);
      assert.ok(client.track("reading", "dev-1"));
      assert.equal((await client.flush()).delivered, 1);
      await client.shutdown();
    }
    await pause(10); // an unhandled rejection would fail the test run here
  });
});

describe("answers the platform did not write", () => {
  test("a 400 without a code on the first send is tried again, not read as the clock's fault", async () => {
    const page = reply(400, { error: { message: "invalid client time offset" } });
    const client = makeClient(new ScriptedTransport(...Array(4).fill(page)), { sessionStartEvent: false });
    trackN(client, 1);
    const err = await rejection(client.flush());
    assert.ok(err instanceof MetricsisRetryableError);
    assert.equal(err.code, "HTTP_400");
    assert.equal(client.slept.length, 3);
    assert.equal(client.stats().buffered, 1);
    assert.equal(client.stats().rejected, 0);
    assert.equal((await client.flush()).delivered, 1, "nothing holds the next flush back");
  });

  test("an answer over the limit is refused before its body is read", async () => {
    const stub = await new Stub().listen();
    const transport = new FetchTransport();
    try {
      let left = 0;
      // Announces 5 MB and sends a little: waiting for the body would time out.
      stub.script = [(_req, res) => {
        res.writeHead(202, { "Content-Length": String(5 * 1024 * 1024) });
        res.write("x");
      }, (_req, res) => {
        // No length and no end: only a reader that stops at the limit comes back.
        res.writeHead(202);
        res.on("close", () => left++);
        res.write(Buffer.alloc(1024 * 1024 + 10, 120));
      }];
      for (let i = 0; i < 2; i++) {
        const err = await rejection(transport.post(`${stub.url}/v1/events`, {}, "{}", 2000, false));
        assert.equal(err.kind, "too_large");
      }
      await waitFor(() => left === 1);
    } finally {
      await stub.close();
    }
  });
});
