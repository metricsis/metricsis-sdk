// Defects found in a review before the first public release, one test each: events kept
// when shutdown() runs out of time, the certificate check, a payload's toJSON, a logger that
// throws, the size limit of an answer, and answers the platform did not write.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, describe, test } from "node:test";
import { Metricsis, MetricsisRetryableError } from "../dist/esm/index.js";
import { HttpTransport } from "../dist/esm/transport.js";
import { Stub } from "./stub.mjs";
import { acceptedBatch, acceptedSingle, ClockTransport, KEY, makeClient, recordingLogger, rejection, reply, ScriptedTransport, trackN, waitFor } from "./support.mjs";

const roots = [];
function scratch() {
  const dir = mkdtempSync(join(tmpdir(), "metricsis-robust-"));
  roots.push(dir);
  return dir;
}
after(() => {
  for (const dir of roots) {
    rmSync(dir, { recursive: true, force: true });
  }
});

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const idsIn = (file) => readFileSync(file, "utf8").split("\n").filter((l) => l !== "").map((l) => JSON.parse(l).id).filter((id) => id !== undefined);

/** A step that answers only when `release` is called. */
function hanging() {
  const step = () => new Promise((resolve) => { step.release = resolve; });
  return step;
}

/** A client on the real clock: shutdown()'s budget is real time here. */
function liveClient(transport, options = {}) {
  const logger = recordingLogger();
  const client = new Metricsis({
    apiKey: KEY, endpoint: "https://api.example.test", sessionStartEvent: false, unitCreationNotice: false,
    background: false, persistence: false, logger, transport, ...options,
  });
  client.logs = logger.records;
  return client;
}

describe("shutdown() out of time", () => {
  test("a background flush held up by the clock check does not delete the saved file", async () => {
    const file = join(scratch(), "queue.ndjson");
    const check = hanging();
    const transport = new ClockTransport(() => Date.now());
    transport.getScript.push(check);
    const client = liveClient(transport, { persistence: { path: file }, background: true, flushInterval: 50 });
    const ids = trackN(client, 3);
    await waitFor(() => transport.getCalls.length === 1);
    await client.shutdown(100);
    assert.deepEqual(idsIn(file), ids);
    check.release(reply(404, ""));
    await pause(100);
    assert.deepEqual(idsIn(file), ids, "the late flush left the file alone");
    assert.equal(transport.calls.length, 0, "and sent nothing after the shutdown");
  });

  test("an explicit flush that outlives the shutdown sends nothing and keeps the file", async () => {
    const file = join(scratch(), "queue.ndjson");
    const check = hanging();
    const transport = new ClockTransport(() => Date.now());
    transport.getScript.push(check);
    const client = liveClient(transport, { persistence: { path: file } });
    const ids = trackN(client, 3);
    const flushing = rejection(client.flush());
    await waitFor(() => transport.getCalls.length === 1);
    await client.shutdown(100);
    check.release(reply(404, ""));
    assert.equal((await flushing).code, "SDK_CLOSED");
    assert.equal(transport.calls.length, 0);
    assert.deepEqual(idsIn(file), ids);
  });

  test("the batch on the wire is saved, and a late answer does not touch the file", async () => {
    const file = join(scratch(), "queue.ndjson");
    const post = hanging();
    const client = liveClient(new ScriptedTransport(post), { persistence: { path: file }, background: true, flushInterval: 50 });
    const ids = trackN(client, 3);
    await waitFor(() => post.release !== undefined);
    await client.shutdown(100);
    assert.deepEqual(idsIn(file), ids, "the event being sent and the two behind it");
    assert.equal(client.stats().droppedOnClose, 0);
    post.release(acceptedSingle());
    await pause(100);
    assert.deepEqual(idsIn(file), ids);
  });

  test("without a file the batch on the wire is counted and warned about", async () => {
    const post = hanging();
    const client = liveClient(new ScriptedTransport(acceptedSingle(), post));
    trackN(client, 3);
    client.flush().catch(() => undefined);
    await waitFor(() => post.release !== undefined);
    await client.shutdown(100);
    assert.equal(client.stats().droppedOnClose, 2);
    assert.ok(client.logs.some((l) => l.level === "warn" && l.message.includes("2 event(s) still undelivered")));
    post.release(acceptedBatch(2));
  });

  test("a file that could not be written is not reported as saved", async () => {
    const blocker = join(scratch(), "blocker");
    writeFileSync(blocker, "x");
    const post = hanging();
    const client = liveClient(new ScriptedTransport(post), { persistence: { path: join(blocker, "queue.ndjson") } });
    trackN(client, 2);
    client.flush().catch(() => undefined);
    await waitFor(() => post.release !== undefined);
    await client.shutdown(100);
    assert.equal(client.stats().droppedOnClose, 2);
    assert.ok(!client.logs.some((l) => l.message.includes("kept in the spill file")));
    post.release(acceptedSingle());
  });

  test("a shutdown in time still delivers everything and leaves no file", async () => {
    const file = join(scratch(), "queue.ndjson");
    const post = hanging();
    const transport = new ScriptedTransport(post);
    const client = liveClient(transport, { persistence: { path: file }, background: true, flushInterval: 50 });
    trackN(client, 3);
    await waitFor(() => post.release !== undefined);
    const closing = client.shutdown(3000);
    post.release(acceptedSingle());
    await closing;
    assert.equal(client.stats().delivered, 3);
    assert.equal(existsSync(file), false);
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
    const transport = new HttpTransport("metricsis-node/test");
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
        const err = await rejection(transport.post(`${stub.url}/v1/events`, {}, Buffer.from("{}"), 2000, false));
        assert.equal(err.kind, "too_large");
      }
      await waitFor(() => left === 1);
    } finally {
      transport.close();
      await stub.close();
    }
  });
});

describe("TLS", () => {
  test("NODE_TLS_REJECT_UNAUTHORIZED=0 does not turn the certificate check off", async (t) => {
    const folder = scratch();
    const [cert, key] = [join(folder, "c.pem"), join(folder, "k.pem")];
    try {
      execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], { stdio: "ignore" });
    } catch {
      t.skip("openssl is not installed");
      return;
    }
    const secure = await new Stub({ tls: { cert: readFileSync(cert), key: readFileSync(key) } }).listen();
    const transport = new HttpTransport("metricsis-node/test");
    const before = process.env.NODE_TLS_REJECT_UNAUTHORIZED;
    process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";
    try {
      const err = await rejection(transport.post(`${secure.url}/v1/events`, { "X-API-Key": KEY }, Buffer.from("{}"), 2000));
      assert.equal(err.kind, "tls");
      assert.deepEqual(secure.requests, []);
    } finally {
      if (before === undefined) {
        delete process.env.NODE_TLS_REJECT_UNAUTHORIZED;
      } else {
        process.env.NODE_TLS_REJECT_UNAUTHORIZED = before;
      }
      transport.close();
      await secure.close();
    }
  });
});
