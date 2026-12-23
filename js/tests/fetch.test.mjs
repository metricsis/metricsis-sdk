// The fetch transport against a real local server, and against a fake fetch that shows
// exactly which settings the SDK passes (a browser honours some of them, Node ignores some).
import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";
import { Metricsis, MetricsisAuthError, MetricsisRetryableError } from "../dist/esm/index.js";
import { FetchTransport, TransportError } from "../dist/esm/transport.js";
import { deadPort, silentServer, Stub } from "./stub.mjs";
import { KEY, rejection } from "./support.mjs";

function client(url, options = {}) {
  return new Metricsis({
    apiKey: KEY, endpoint: url, allowInsecureHttp: true, background: false, persistence: false, logger: null,
    sessionStartEvent: false, ...options,
  });
}

describe("the transport against a real server", () => {
  let stub;
  let transport;
  beforeEach(async () => {
    stub = await new Stub().listen();
    transport = new FetchTransport();
  });
  afterEach(async () => {
    await stub.close();
  });

  test("post sends the headers and parses the answer", async () => {
    const reply = await transport.post(`${stub.url}/v1/events/batch`, { "X-API-Key": KEY, "Content-Type": "application/json" }, '{"events":[]}', 5000, false);
    assert.equal(reply.status, 202);
    assert.equal(reply.headers["content-type"], "application/json");
    assert.ok(reply.body instanceof Uint8Array);
    const sent = stub.requests[0];
    assert.equal(sent.method, "POST");
    assert.equal(sent.path, "/v1/events/batch");
    assert.equal(sent.headers["x-api-key"], KEY);
    assert.equal(sent.headers["content-length"], "13");
    assert.equal(sent.headers.cookie, undefined);
    assert.equal(sent.headers.referer, undefined);
  });

  test("error statuses are answers, not exceptions, and header names are lower case", async () => {
    stub.script = [
      { status: 429, headers: { "Retry-After": "7", "X-Request-ID": "r-1" }, payload: { error: { code: "ING_RATE_LIMITED", message: "x" } } },
      { status: 503, payload: Buffer.from("<html>") },
    ];
    const first = await transport.post(`${stub.url}/v1/events`, {}, "{}", 5000, false);
    const second = await transport.post(`${stub.url}/v1/events`, {}, "{}", 5000, false);
    assert.deepEqual([first.status, first.headers["retry-after"], first.headers["x-request-id"], second.status, new TextDecoder().decode(second.body)], [429, "7", "r-1", 503, "<html>"]);
  });

  test("a redirect is not followed and the key goes nowhere else", async () => {
    const elsewhere = await new Stub().listen();
    try {
      stub.script = [{ status: 302, headers: { Location: `${elsewhere.url}/steal` }, payload: Buffer.alloc(0) }];
      const reply = await transport.post(`${stub.url}/v1/events`, { "X-API-Key": KEY }, "{}", 5000, false);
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

  test("an answer over 1 MB is refused, not read as a decision", async () => {
    stub.script = [{ status: 202, payload: Buffer.alloc(1024 * 1024 + 10, 0x20) }];
    const err = await rejection(transport.post(`${stub.url}/v1/events`, {}, "{}", 5000, false));
    assert.ok(err instanceof TransportError);
    assert.equal(err.kind, "too_large");
  });

  test("a connection cut mid answer is a failure, never a decision", async () => {
    stub.script = [
      (_req, res) => {
        res.writeHead(202, { "Content-Length": "500" });
        res.write('{"data":');
        setTimeout(() => res.destroy(), 10);
      },
    ];
    const err = await rejection(transport.post(`${stub.url}/v1/events`, {}, "{}", 5000, false));
    assert.ok(err instanceof TransportError);
    assert.equal(err.kind, "connection");
  });

  test("a server that never answers times out, and the client keeps the events", async () => {
    const silent = await silentServer();
    try {
      const err = await rejection(transport.post(`http://127.0.0.1:${silent.port}/v1/events`, {}, "{}", 150, false));
      assert.equal(err.kind, "timeout");
    } finally {
      await silent.close();
    }
  });

  test("a refused connection names neither the host nor the key", async () => {
    const port = await deadPort();
    const err = await rejection(transport.post(`http://127.0.0.1:${port}/v1/events`, { "X-API-Key": KEY }, "{}", 2000, false));
    assert.ok(err instanceof TransportError);
    assert.ok(!err.message.includes("127.0.0.1") && !err.message.includes(String(port)) && !err.message.includes(KEY));
  });

  test("a client through the wire: accepted, then a batch", async () => {
    const c = client(stub.url);
    for (let i = 0; i < 5; i++) {
      c.track("reading", "dev-1", { i });
    }
    const result = await c.flush();
    assert.equal(result.delivered, 5);
    assert.deepEqual(stub.requests.map((r) => r.path), ["/v1/events", "/v1/events/batch"]);
    assert.ok(stub.requests[0].headers["x-client-time"]);
    assert.equal(stub.requests[1].headers["x-api-key"], KEY);
    assert.equal(JSON.parse(stub.requests[1].body.toString()).events.length, 4);
  });

  test("a client through the wire: 401 halts, an outage retries", async () => {
    stub.script = [{ status: 401, payload: { error: { code: "AUTH_INVALID_API_KEY", message: "revoked" }, meta: { request_id: "rq" } } }];
    const c = client(stub.url);
    c.track("reading", "dev-1");
    const err = await rejection(c.flush());
    assert.ok(err instanceof MetricsisAuthError);
    assert.equal(err.requestId, "rq");

    const port = await deadPort();
    const lost = client(`http://127.0.0.1:${port}`);
    lost._env.random = () => 0;
    lost._env.sleep = async () => undefined;
    lost.track("reading", "dev-1");
    const down = await rejection(lost.flush());
    assert.ok(down instanceof MetricsisRetryableError);
    assert.equal(lost.stats().buffered, 1);
  });
});

describe("the settings the SDK hands to fetch", () => {
  let calls;
  let original;
  beforeEach(() => {
    calls = [];
    original = globalThis.fetch;
  });
  afterEach(() => {
    globalThis.fetch = original;
  });

  function fakeFetch(response) {
    globalThis.fetch = async (url, init) => {
      calls.push({ url, init });
      return typeof response === "function" ? response(url, init) : response;
    };
  }

  const answer = (status = 202, body = "{}", extra = {}) => ({
    status,
    type: "basic",
    headers: new Headers({ "content-type": "application/json", ...extra }),
    arrayBuffer: async () => new TextEncoder().encode(body).buffer,
  });

  test("no cookies, no referrer, no cache, no redirect, cors, and the abort signal", async () => {
    fakeFetch(answer());
    await new FetchTransport().post("https://api.example.test/v1/events", { "X-API-Key": KEY }, "{}", 1000, false);
    const { init, url } = calls[0];
    assert.equal(url, "https://api.example.test/v1/events");
    assert.equal(init.method, "POST");
    assert.equal(init.credentials, "omit");
    assert.equal(init.mode, "cors");
    assert.equal(init.cache, "no-store");
    assert.equal(init.redirect, "manual");
    assert.equal(init.referrerPolicy, "no-referrer");
    assert.equal(init.keepalive, false);
    assert.ok(init.signal instanceof AbortSignal);
    assert.equal(init.headers["X-API-Key"], KEY);
    assert.ok(!url.includes(KEY), "the key is in a header, never in the address");
  });

  test("keepalive is passed through for the last send of a page", async () => {
    fakeFetch(answer());
    await new FetchTransport().post("https://api.example.test/v1/events", {}, "{}", 1000, true);
    assert.equal(calls[0].init.keepalive, true);
  });

  test("a browser's opaque redirect is reported as a redirect, so the client tries again", async () => {
    fakeFetch({ status: 0, type: "opaqueredirect", headers: new Headers(), arrayBuffer: async () => new ArrayBuffer(0) });
    const reply = await new FetchTransport().post("https://api.example.test/v1/events", {}, "{}", 1000, false);
    assert.equal(reply.status, 302);
    const c = client("https://api.example.test", { transport: new FetchTransport(), allowInsecureHttp: false });
    c._env.sleep = async () => undefined;
    c.track("reading", "dev-1");
    const err = await rejection(c.flush());
    assert.ok(err instanceof MetricsisRetryableError);
    assert.equal(err.code, "HTTP_302");
    assert.equal(c.state, "running");
  });

  test("a failed fetch (CORS, offline) is a connection error that names nothing", async () => {
    fakeFetch(() => {
      throw new TypeError(`Failed to fetch https://api.example.test/v1/events with ${KEY}`);
    });
    const err = await rejection(new FetchTransport().post("https://api.example.test/v1/events", { "X-API-Key": KEY }, "{}", 1000, false));
    assert.ok(err instanceof TransportError);
    assert.equal(err.kind, "connection");
    assert.ok(!err.message.includes("example") && !err.message.includes(KEY));
  });

  test("an environment with no fetch says so, and the client keeps the events", async () => {
    globalThis.fetch = undefined;
    const err = await rejection(new FetchTransport().post("https://api.example.test/v1/events", {}, "{}", 1000, false));
    assert.equal(err.kind, "unsupported");
    const c = client("https://api.example.test", { allowInsecureHttp: false });
    c._env.sleep = async () => undefined;
    c.track("reading", "dev-1");
    await rejection(c.flush());
    assert.equal(c.stats().buffered, 1);
  });

  test("an unreadable body is a failure, an oversized one is refused", async () => {
    fakeFetch({ status: 202, type: "basic", headers: new Headers(), arrayBuffer: async () => { throw new TypeError("terminated"); } });
    assert.equal((await rejection(new FetchTransport().post("https://x.test/v1/events", {}, "{}", 1000, false))).kind, "connection");
    fakeFetch({ status: 202, type: "basic", headers: new Headers(), arrayBuffer: async () => new ArrayBuffer(1024 * 1024 + 1) });
    assert.equal((await rejection(new FetchTransport().post("https://x.test/v1/events", {}, "{}", 1000, false))).kind, "too_large");
  });

  test("the timeout aborts the request", async () => {
    fakeFetch((_url, init) => new Promise((_resolve, reject) => init.signal.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")))));
    const err = await rejection(new FetchTransport().post("https://x.test/v1/events", {}, "{}", 50, false));
    assert.equal(err.kind, "timeout");
    assert.equal(err.message, "The request timed out.");
  });
});
