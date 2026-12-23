// What ships: the size of the bundle a page loads, that it has no dependency and works
// as built (names mangled, nothing imported), and the packed package installed the way a
// user installs it, for ES module and CommonJS consumers, with types.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { after, describe, test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { gzipSync } from "node:zlib";
import { acceptedBatch, acceptedSingle, FakePage, KEY, refusal, reply } from "./support.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const packageRoot = join(here, "..");
const BUNDLE = join(packageRoot, "dist", "metricsis.min.mjs");
const roots = [];
after(() => {
  for (const dir of roots) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("the bundle", () => {
  // The ceiling was 10 KB, which the bundle had reached (9,991 bytes) without the clock
  // check (GET /v1/time). The new one is from 2026-11-19: the build with the check measured 10,579 bytes, and 12 KB is that plus about 16%
  // headroom, rounded to a clean number. Raise it again only as a decision of its own.
  const LIMIT = 12 * 1024;
  test("is under 12 KB gzip", (t) => {
    const raw = readFileSync(BUNDLE);
    const gz = gzipSync(raw, { level: 9 }).length;
    t.diagnostic(`${raw.length} bytes minified, ${gz} bytes gzip, limit ${LIMIT}`);
    assert.ok(gz < LIMIT, `${gz} bytes gzip is not under 12 KB`);
  });

  test("imports nothing and has no dependency", () => {
    const text = readFileSync(BUNDLE, "utf8");
    assert.ok(!/\bimport\s*[({"']/.test(text) && !/\brequire\s*\(/.test(text), "the bundle imports something");
    assert.ok(!/\beval\s*\(|new Function\s*\(/.test(text), "dynamic code");
    const pkg = JSON.parse(readFileSync(join(packageRoot, "package.json"), "utf8"));
    assert.equal(pkg.dependencies, undefined);
    assert.equal(pkg.peerDependencies, undefined);
    assert.equal(pkg.license, "MIT");
  });

  test("works as built: the mangled names still talk to fetch, storage and the page", async () => {
    const page = new FakePage().install();
    const saved = globalThis.fetch;
    const calls = [];
    const HOURS_3 = 3 * 3_600_000;
    try {
      globalThis.fetch = async (url, init) => {
        calls.push({ url, init });
        const batch = url.endsWith("/batch");
        // The platform's clock is three hours ahead of this one: the device is behind.
        const answer = url.endsWith("/v1/time")
          ? reply(200, { data: { unix_ms: Date.now() + HOURS_3 }, meta: { request_id: "req-t" } })
          : batch ? acceptedBatch(JSON.parse(init.body).events.length) : acceptedSingle();
        return {
          status: answer.status,
          type: "basic",
          headers: new Headers({ "content-type": "application/json" }),
          arrayBuffer: async () => answer.body.buffer.slice(answer.body.byteOffset, answer.body.byteOffset + answer.body.byteLength),
        };
      };
      const { Metricsis, MetricsisAuthError, VERSION } = await import(pathToFileURL(BUNDLE).href + `?v=${Date.now()}`);
      assert.equal(VERSION, "0.1.0");
      const seen = [];
      const client = new Metricsis({ apiKey: KEY, endpoint: "https://api.example.test", background: false, logger: null, onUsageWarning: (t) => seen.push(t) });
      for (let i = 0; i < 5; i++) {
        assert.match(client.track("page_view", "web-1", { page: "/p", n: { i } }), /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
      }
      const before = Date.now();
      const result = await client.flush();
      assert.equal(result.delivered, 6);
      // The clock check comes first, then one batch: a good check needs no single-event probe.
      assert.deepEqual(calls.map((c) => c.url.split("/v1/")[1]), ["time", "events/batch"]);
      const [check, sent] = calls;
      assert.equal(check.init.method, "GET");
      assert.equal(check.init.credentials, "omit");
      assert.equal(check.init.redirect, "manual");
      assert.equal(check.init.body, undefined);
      assert.equal(check.init.keepalive, false);
      assert.deepEqual(check.init.headers, { Accept: "application/json" }, "no key and nothing that needs a CORS preflight");
      assert.equal(sent.init.credentials, "omit");
      assert.equal(sent.init.keepalive, true, "a send that fits is keepalive, so one in flight outlives the page");
      assert.equal(sent.init.headers["X-API-Key"], KEY);
      assert.ok(!("X-Client-Time" in sent.init.headers));
      for (const item of JSON.parse(sent.init.body).events) {
        const shift = Date.parse(item.event_time) - before;
        assert.ok(shift > HOURS_3 - 60_000 && shift < HOURS_3 + 60_000, `event time corrected by three hours (${shift} ms)`);
      }

      // the page hide path, in the bundle
      client.track("late", "web-1");
      page.hide();
      assert.ok(page.storage.keys().some((k) => k.startsWith("metricsis:queue:")), "stored synchronously");
      await new Promise((resolve) => setTimeout(resolve, 20));
      assert.equal(calls.at(-1).init.keepalive, true);
      assert.ok(!page.storage.keys().some((k) => k.startsWith("metricsis:queue:")), "cleaned after the answer");

      client.optOut();
      assert.equal(client.track("x", "y"), null);
      assert.equal(page.storage.getItem("metricsis:opt-out"), "1");
      client.optIn();

      // a refusal, in the bundle
      globalThis.fetch = async () => {
        const answer = refusal(401, "AUTH_INVALID_API_KEY", "revoked");
        return { status: 401, type: "basic", headers: new Headers(), arrayBuffer: async () => answer.body.buffer.slice(answer.body.byteOffset, answer.body.byteOffset + answer.body.byteLength) };
      };
      client.track("x", "y");
      const err = await client.flush().catch((e) => e);
      assert.ok(err instanceof MetricsisAuthError);
      assert.equal(client.state, "halted");
      await client.shutdown();
      assert.deepEqual(seen, []);
    } finally {
      globalThis.fetch = saved;
      page.uninstall();
    }
  });
});

describe("the packed package", () => {
  test("installs from its tarball and works for ES module and CommonJS consumers, with types", (t) => {
    const out = mkdtempSync(join(tmpdir(), "metricsis-js-pack-"));
    roots.push(out);
    const packed = JSON.parse(execFileSync("npm", ["pack", "--json", "--pack-destination", out, "--ignore-scripts"], { cwd: packageRoot, encoding: "utf8" }));
    const tarball = join(out, packed[0].filename);
    const files = packed[0].files.map((f) => f.path);
    for (const wanted of ["package.json", "README.md", "dist/esm/index.js", "dist/cjs/index.js", "dist/metricsis.min.mjs"]) {
      assert.ok(files.includes(wanted), `${wanted} is in the tarball`);
    }
    assert.ok(files.every((f) => !f.startsWith("tests/") && !f.startsWith("src/") && !f.startsWith("node_modules/")), `only the build: ${files.join(", ")}`);

    const consumer = join(out, "consumer");
    mkdirSync(consumer);
    writeFileSync(join(consumer, "package.json"), JSON.stringify({ name: "consumer", private: true }));
    execFileSync("npm", ["install", "--no-audit", "--no-fund", "--ignore-scripts", tarball], { cwd: consumer, stdio: "ignore" });

    const program = `
      const { Metricsis, MetricsisError, VERSION } = KIND;
      const sent = [];
      const transport = { post: async (url, headers, body) => { sent.push(JSON.parse(body)); return { status: 202, headers: {}, body: new TextEncoder().encode(JSON.stringify({ data: { event_id: "x", accepted: true, duplicate: false, time_offset_ms: 0 }, meta: { request_id: "r" } })) }; } };
      const client = new Metricsis({ apiKey: "${KEY}", endpoint: "https://api.example.test", persistence: false, logger: null, background: false, sessionStartEvent: false, transport });
      client.track("hello", "consumer", { from: "KINDNAME" });
      client.flush().then((r) => { console.log(JSON.stringify({ delivered: r.delivered, version: VERSION, isError: new MetricsisError({ code: "X", message: "y" }) instanceof Error, from: sent[0].payload && sent[0].payload.from })); });
    `;
    writeFileSync(join(consumer, "cjs.cjs"), program.replace("KIND", 'require("@metricsis/sdk")').replace("KINDNAME", "cjs"));
    writeFileSync(join(consumer, "esm.mjs"), program.replace("KIND", 'await import("@metricsis/sdk")').replace("KINDNAME", "esm"));
    for (const file of ["cjs.cjs", "esm.mjs"]) {
      const printed = JSON.parse(execFileSync(process.execPath, [join(consumer, file)], { encoding: "utf8" }).trim());
      assert.equal(printed.delivered, 1, file);
      assert.equal(printed.version, "0.1.0");
      assert.equal(printed.isError, true);
    }

    const tsc = join(packageRoot, "node_modules", "typescript", "bin", "tsc");
    const sample = `
      import { Metricsis, MetricsisAuthError, type FlushResult, type MetricsisOptions } from "@metricsis/sdk";
      const options: MetricsisOptions = { apiKey: "mts_k_" + "0".repeat(32), flushSize: 10, flushInterval: 5000, persistence: { maxEvents: 100 }, onEventRejected: (event, error) => { console.log(event.eventId, error.code); }, onError: (error: MetricsisAuthError | Error) => { console.log(error.message); }, onUsageWarning: (text: string) => { console.log(text); } };
      const client = new Metricsis(options);
      const id: string | null = client.track("a", "b", { n: 1 }, { eventTime: new Date() });
      const result: Promise<FlushResult> = client.flush();
      const done: Promise<void> = client.shutdown();
      client.optOut();
      client.optIn();
      const out: boolean = client.optedOut;
      void result; void done; void out; void id;
    `;
    const wrong = `
      import { Metricsis } from "@metricsis/sdk";
      // @ts-expect-error: flushSize is a number
      new Metricsis({ apiKey: "k", flushSize: "20" });
      // @ts-expect-error: there is no project argument anywhere
      new Metricsis({ apiKey: "k", projectId: "p" });
      const client = new Metricsis({ apiKey: "k" });
      // @ts-expect-error: the payload is an object
      client.track("a", "b", 5);
      // @ts-expect-error: no such method
      client.on("error", () => undefined);
    `;
    for (const [flavour, extension] of [["esm", "mts"], ["cjs", "cts"]]) {
      writeFileSync(join(consumer, `types-${flavour}.${extension}`), sample);
      writeFileSync(join(consumer, `wrong-${flavour}.${extension}`), wrong);
      for (const name of [`types-${flavour}.${extension}`, `wrong-${flavour}.${extension}`]) {
        try {
          execFileSync(process.execPath, [tsc, "--noEmit", "--strict", "--skipLibCheck", "--target", "ES2022", "--lib", "ES2022,DOM", "--module", "NodeNext", "--moduleResolution", "NodeNext", name], { cwd: consumer, encoding: "utf8", stdio: "pipe" });
        } catch (error) {
          assert.fail(`${name} does not compile: ${error.stdout}`);
        }
      }
    }
    t.diagnostic("typed samples compiled for ES module and CommonJS consumers");
  });
});
