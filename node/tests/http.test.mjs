// The HTTP transport against a real local server, and a client through the wire.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, afterEach, beforeEach, describe, test } from "node:test";
import { Metricsis, MetricsisRetryableError } from "../dist/esm/index.js";
import { HttpTransport, TransportError } from "../dist/esm/transport.js";
import { deadPort, silentServer, Stub } from "./stub.mjs";
import { KEY, rejection } from "./support.mjs";

function client(url, options = {}) {
  return new Metricsis({
    apiKey: KEY, endpoint: url, allowInsecureHttp: true, background: false, persistence: false, logger: null,
    sessionStartEvent: false, ...options,
  });
}

describe("the transport", () => {
  let stub;
  let transport;
  beforeEach(async () => {
    stub = await new Stub().listen();
    transport = new HttpTransport("metricsis-node/test");
  });
  afterEach(async () => {
    transport.close();
    await stub.close();
  });

  test("post sends the headers and parses the answer", async () => {
    const reply = await transport.post(`${stub.url}/v1/events/batch`, { "X-API-Key": KEY, "Content-Type": "application/json" }, Buffer.from('{"events":[]}'), 5000);
    assert.equal(reply.status, 202);
    assert.equal(reply.headers["content-type"], "application/json");
    const sent = stub.requests[0];
    assert.equal(sent.method, "POST");
    assert.equal(sent.path, "/v1/events/batch");
    assert.equal(sent.headers["x-api-key"], KEY);
    assert.equal(sent.headers["content-length"], "13");
    assert.ok(sent.headers["user-agent"].startsWith("metricsis-node/"));
  });

  test("error statuses are answers, not exceptions", async () => {
    stub.script = [
      { status: 429, headers: { "Retry-After": "7" }, payload: { error: { code: "ING_RATE_LIMITED", message: "x" } } },
      { status: 503, payload: Buffer.from("<html>") },
    ];
    const first = await transport.post(`${stub.url}/v1/events`, {}, Buffer.from("{}"), 5000);
    const second = await transport.post(`${stub.url}/v1/events`, {}, Buffer.from("{}"), 5000);
    assert.deepEqual([first.status, first.headers["retry-after"], second.status, Buffer.from(second.body).toString()], [429, "7", 503, "<html>"]);
  });

  test("a redirect is not followed and the key goes nowhere else", async () => {
    const elsewhere = await new Stub().listen();
    try {
      stub.script = [{ status: 302, headers: { Location: `${elsewhere.url}/steal` }, payload: Buffer.alloc(0) }];
      const reply = await transport.post(`${stub.url}/v1/events`, { "X-API-Key": KEY }, Buffer.from("{}"), 5000);
      assert.equal(reply.status, 302);
      assert.deepEqual(elsewhere.requests, []);
    } finally {
      await elsewhere.close();
    }
  });

  test("a client that meets a redirect keeps the events, tries again and never follows it", async () => {
    const elsewhere = await new Stub().listen();
    try {
      stub.script = Array(5).fill({ status: 307, headers: { Location: `${elsewhere.url}/v1/events` }, payload: Buffer.alloc(0) });
      const c = client(stub.url);
      c._env.sleep = async () => undefined;
      c.track("reading", "dev-1");
      const err = await rejection(c.flush());
      assert.ok(err instanceof MetricsisRetryableError);
      assert.equal(err.code, "HTTP_307");
      assert.equal(c.state, "running");
      assert.equal(c.stats().buffered, 1);
      assert.equal(stub.requests.length, 4);
      assert.deepEqual(elsewhere.requests, []);
    } finally {
      await elsewhere.close();
    }
  });

  test("an oversized answer is refused", async () => {
    stub.script = [{ status: 200, payload: Buffer.alloc(1024 * 1024 + 10, 120) }];
    const err = await rejection(transport.post(`${stub.url}/v1/events`, {}, Buffer.from("{}"), 5000));
    assert.ok(err instanceof TransportError);
    assert.equal(err.kind, "too_large");
  });

  test("a silent server times out", async () => {
    const silent = await silentServer();
    try {
      const started = Date.now();
      const err = await rejection(transport.post(`http://127.0.0.1:${silent.port}/v1/events`, { "X-API-Key": KEY }, Buffer.from("{}"), 500));
      assert.equal(err.kind, "timeout");
      assert.ok(Date.now() - started < 3000);
      assert.ok(!err.message.includes(KEY));
    } finally {
      await silent.close();
    }
  });

  test("a refused connection is a transport error without secrets", async () => {
    const port = await deadPort();
    const err = await rejection(transport.post(`http://127.0.0.1:${port}/v1/events`, { "X-API-Key": KEY }, Buffer.from("{}"), 2000));
    assert.equal(err.kind, "connection");
    assert.ok(!err.message.includes(KEY));
    assert.ok(!err.message.includes("127.0.0.1"));
  });

  test("a host name that does not resolve is an error that does not name the host", async () => {
    const err = await rejection(transport.post("http://metricsis-no-such-host.invalid/v1/events", { "X-API-Key": KEY }, Buffer.from("{}"), 1500));
    assert.ok(err instanceof TransportError);
    assert.ok(["dns", "connection", "timeout"].includes(err.kind), err.kind);
    assert.ok(!err.message.includes("metricsis-no-such-host"));
  });

  test("garbage instead of HTTP is a transport error", async () => {
    stub.script = [(req) => {
      req.socket.end("this is not http\r\n\r\n");
    }];
    await assert.rejects(transport.post(`${stub.url}/v1/events`, {}, Buffer.from("{}"), 2000), TransportError);
  });

  test("a connection dropped mid answer is a transport error", async () => {
    stub.script = [(req) => {
      req.socket.write("HTTP/1.1 202 Accepted\r\nContent-Length: 500\r\n\r\npartial");
      req.socket.end();
    }];
    await assert.rejects(transport.post(`${stub.url}/v1/events`, {}, Buffer.from("{}"), 2000), (err) => err instanceof TransportError && err.kind === "connection");
  });

  test("an answer cut short without a content length is not read as a decision", async () => {
    stub.script = [(req) => {
      req.socket.write("HTTP/1.1 202 Accepted\r\nTransfer-Encoding: chunked\r\n\r\n5\r\npart");
      req.socket.end();
    }];
    await assert.rejects(transport.post(`${stub.url}/v1/events`, {}, Buffer.from("{}"), 2000), TransportError);
  });

  test("connections are reused (keep-alive)", async () => {
    for (let i = 0; i < 3; i++) {
      await transport.post(`${stub.url}/v1/events`, {}, Buffer.from('{"event_id":"X"}'), 5000);
    }
    assert.equal(stub.requests.length, 3);
    assert.equal(stub.connections, 1);
  });

  test("an invalid URL is a transport error, not an exception", async () => {
    await assert.rejects(transport.post("not a url", {}, Buffer.from("{}"), 1000), TransportError);
  });
});

describe("a client through the wire", () => {
  let stub;
  beforeEach(async () => {
    stub = await new Stub().listen();
  });
  afterEach(async () => {
    await stub.close();
  });

  test("a full client", async () => {
    const c = client(stub.url, { sessionStartEvent: true });
    for (let i = 0; i < 3; i++) {
      c.track("reading", "dev-1", { i });
    }
    const result = await c.flush();
    assert.equal(result.delivered, 4);
    assert.deepEqual(stub.requests.map((r) => r.path), ["/v1/events", "/v1/events/batch"]);
    assert.equal(stub.requests[0].headers["content-type"], "application/json");
    assert.ok(stub.requests[0].headers["x-client-time"]);
    await c.shutdown();
  });

  test("a 429 pauses with the server's Retry-After", async () => {
    stub.script = [{ status: 429, headers: { "Retry-After": "12" }, payload: { error: { code: "ING_RATE_LIMITED", message: "slow" }, meta: { request_id: "r-429" } } }];
    const c = client(stub.url);
    c.track("reading", "dev-1");
    const err = await rejection(c.flush());
    assert.ok(err instanceof MetricsisRetryableError);
    assert.equal(err.retryAfter, 12);
    assert.equal(err.requestId, "r-429");
    assert.equal(c.stats().buffered, 1);
    await c.shutdown();
  });

  test("events with non-ASCII text arrive intact", async () => {
    const c = client(stub.url);
    c.track("reading", "çay-ocağı-\u{1f600}", { note: "şğüöçı   \"quoted\" \\ back" });
    await c.flush();
    const body = JSON.parse(stub.requests[0].body.toString("utf8"));
    assert.equal(body.device_id, "çay-ocağı-\u{1f600}");
    assert.equal(body.payload.note, "şğüöçı   \"quoted\" \\ back");
    await c.shutdown();
  });
});

describe("TLS", () => {
  let folder;
  after(() => {
    if (folder) {
      rmSync(folder, { recursive: true, force: true });
    }
  });

  test("a certificate the system does not trust is refused before the key is sent", async (t) => {
    folder = mkdtempSync(join(tmpdir(), "metricsis-tls-"));
    const cert = join(folder, "c.pem");
    const key = join(folder, "k.pem");
    try {
      execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], { stdio: "ignore" });
    } catch {
      t.skip("openssl is not installed");
      return;
    }
    const secure = await new Stub({ tls: { cert: readFileSync(cert), key: readFileSync(key) } }).listen();
    try {
      const c = new Metricsis({ apiKey: KEY, endpoint: secure.url, background: false, persistence: false, logger: null, sessionStartEvent: false, maxRetries: 0 });
      c.track("reading", "dev-1");
      const err = await rejection(c.flush());
      assert.ok(err instanceof MetricsisRetryableError);
      assert.equal(err.code, "SDK_NETWORK_ERROR");
      assert.ok(err.message.includes("TLS"), err.message);
      assert.deepEqual(secure.requests, [], "no request, so no key, reached a server with an untrusted certificate");
      assert.equal(c.stats().buffered, 1);
      await c.shutdown(100);
    } finally {
      await secure.close();
    }
  });

  test("TLS 1.2 is the floor and certificates are always verified", () => {
    const transport = new HttpTransport("metricsis-node/test");
    try {
      assert.equal(transport.httpsAgent.options.minVersion, "TLSv1.2");
      assert.equal(transport.httpsAgent.options.rejectUnauthorized, true);
    } finally {
      transport.close();
    }
  });
});
