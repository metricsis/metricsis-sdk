// A small HTTP(S) server for the transport and process tests: records requests and
// answers from a script, in the test process or in a child (see process.test.mjs).
import http from "node:http";
import https from "node:https";
import net from "node:net";

export class Stub {
  constructor({ tls } = {}) {
    this.requests = [];
    this.script = [];
    this.connections = 0;
    // The clock check (GET /v1/time) is answered on its own track so it does not
    // use up a step of `script`, which the older tests count in POSTs. A test of
    // the check itself fills `timeScript` and reads `timeRequests`.
    this.timeRequests = [];
    this.timeScript = [];
    const handler = (req, res) => {
      const chunks = [];
      req.on("data", (chunk) => chunks.push(chunk));
      req.on("end", () => {
        const body = Buffer.concat(chunks);
        if (req.method === "GET" && req.url === "/v1/time") {
          this.timeRequests.push({ method: req.method, path: req.url, headers: req.headers, body });
          const timed = this.timeScript.shift();
          if (typeof timed === "function") {
            timed(req, res, body);
            return;
          }
          // By default the route is absent (404), like a platform that predates it, so
          // the tests written for the single-event probe still see the probe.
          const { status = 404, headers = {}, payload = { error: { code: "NOT_FOUND", message: "Not found." }, meta: { request_id: "stub" } } } = timed ?? {};
          const out = Buffer.isBuffer(payload) ? payload : Buffer.from(JSON.stringify(payload));
          res.writeHead(status, { "Content-Type": "application/json", "Content-Length": out.length, ...headers });
          res.end(out);
          return;
        }
        this.requests.push({ method: req.method, path: req.url, headers: req.headers, body });
        const step = this.script.shift();
        if (typeof step === "function") {
          step(req, res, body);
          return;
        }
        const { status = 202, headers = {}, payload } = step ?? {};
        let out = payload;
        if (out === undefined) {
          const parsed = JSON.parse(body.toString("utf8"));
          out = parsed.events
            ? { data: { accepted: parsed.events.length, duplicates: 0, rejected: 0, errors: null }, meta: { request_id: "stub" } }
            : { data: { event_id: parsed.event_id ?? "", accepted: true, duplicate: false, time_offset_ms: 0 }, meta: { request_id: "stub" } };
        }
        const raw = Buffer.isBuffer(out) ? out : Buffer.from(JSON.stringify(out));
        res.writeHead(status, { "Content-Type": "application/json", "Content-Length": raw.length, ...headers });
        res.end(raw);
      });
    };
    this.server = tls ? https.createServer(tls, handler) : http.createServer(handler);
    this.server.on("connection", () => {
      this.connections++;
    });
  }

  listen() {
    return new Promise((resolve) => {
      this.server.listen(0, "127.0.0.1", () => resolve(this));
    });
  }

  get port() {
    return this.server.address().port;
  }

  get url() {
    return `${this.server instanceof https.Server ? "https" : "http"}://127.0.0.1:${this.port}`;
  }

  close() {
    this.server.closeAllConnections();
    return new Promise((resolve) => this.server.close(resolve));
  }
}

/** Accepts connections and never answers. */
export async function silentServer() {
  const held = [];
  const server = net.createServer((socket) => {
    held.push(socket);
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    port: server.address().port,
    close: () => {
      for (const socket of held) {
        socket.destroy();
      }
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

/** A port nothing listens on. */
export async function deadPort() {
  const server = net.createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

/** A TCP forwarder that starts later than the client's first attempt. */
export function proxy(port, targetPort) {
  const sockets = new Set();
  const server = net.createServer((client) => {
    const upstream = net.connect(targetPort, "127.0.0.1");
    sockets.add(client).add(upstream);
    client.pipe(upstream);
    upstream.pipe(client);
    const end = () => {
      client.destroy();
      upstream.destroy();
    };
    client.on("error", end);
    upstream.on("error", end);
    client.on("close", end);
    upstream.on("close", end);
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () =>
      resolve({
        close: () => {
          for (const socket of sockets) {
            socket.destroy();
          }
          return new Promise((done) => server.close(done));
        },
      }),
    );
  });
}
