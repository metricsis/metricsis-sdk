// Whole processes: the exit drain, a cron job's spill file across two runs, and the
// packed package installed the way a user installs it (CommonJS and ESM consumers).
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { after, describe, test } from "node:test";
import { fileURLToPath } from "node:url";
import { deadPort, Stub } from "./stub.mjs";
import { KEY } from "./support.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const packageRoot = join(here, "..");
const roots = [];
const scratch = (prefix) => {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  roots.push(dir);
  return dir;
};
after(() => {
  for (const dir of roots) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function run(script, env, { timeoutMs = 30_000 } = {}) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const child = spawn(process.execPath, [script], {
      cwd: dirname(script),
      env: { PATH: process.env.PATH, METRICSIS_TEST_KEY: KEY, ...env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let out = "";
    let err = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (err += d));
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`the process did not end within ${timeoutMs} ms`));
    }, timeoutMs);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, out, err, ms: Date.now() - started });
    });
  });
}

describe("the exit drain", () => {
  for (const [name, script] of [["ESM", "exit-drain.mjs"], ["CommonJS", "exit-drain.cjs"]]) {
    test(`${name}: a program that just ends still delivers what it tracked`, async () => {
      const stub = await new Stub().listen();
      try {
        const result = await run(join(here, "fixtures", script), { METRICSIS_TEST_URL: stub.url });
        assert.equal(result.code, 0, result.err);
        assert.equal(result.err, "");
        const sent = stub.requests.flatMap((r) => {
          const body = JSON.parse(r.body.toString("utf8"));
          return body.events ?? [body];
        });
        assert.deepEqual(sent.map((e) => e.payload.i).sort(), [0, 1, 2]);
        assert.ok(result.ms < 8000, `ended in ${result.ms} ms: the flush timer must not hold the process`);
        for (const request of stub.requests) {
          assert.equal(request.headers["x-api-key"], KEY);
          assert.ok(!request.path.includes(KEY));
        }
      } finally {
        await stub.close();
      }
    });
  }

  test("an unreachable API does not hold the process past the shutdown timeout", async () => {
    const port = await deadPort();
    const result = await run(join(here, "fixtures", "exit-drain.mjs"), {
      METRICSIS_TEST_URL: `http://127.0.0.1:${port}`,
      METRICSIS_TEST_SHUTDOWN: "1500",
      METRICSIS_TEST_RETRIES: "5",
    });
    assert.equal(result.code, 0);
    assert.ok(result.ms < 6000, `ended in ${result.ms} ms`);
  });
});

describe("a cron job across two runs", () => {
  test("run one cannot reach the API and leaves a file; run two delivers it and removes the file", async () => {
    const dir = scratch("metricsis-cron-");
    const spill = join(dir, ".metricsis", "queue.ndjson");
    const port = await deadPort();
    const first = await run(join(here, "fixtures", "exit-drain.mjs"), {
      METRICSIS_TEST_URL: `http://127.0.0.1:${port}`,
      METRICSIS_TEST_SPILL: spill,
      METRICSIS_TEST_SHUTDOWN: "1500",
      METRICSIS_TEST_RETRIES: "0",
    });
    assert.equal(first.code, 0, first.err);
    assert.ok(existsSync(spill), "the undelivered events are on disk");
    // The first line is the key's mark, the rest are the events.
    const written = readFileSync(spill, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l)).filter((l) => l.spill_key === undefined);
    assert.deepEqual(written.map((l) => l.payload.i), [0, 1, 2]);
    assert.ok(!readFileSync(spill, "utf8").includes(KEY.slice(6)));

    const stub = await new Stub().listen();
    try {
      const second = await run(join(here, "fixtures", "explicit.mjs"), { METRICSIS_TEST_URL: stub.url, METRICSIS_TEST_SPILL: spill });
      assert.equal(second.code, 0, second.err);
      const sent = stub.requests.flatMap((r) => {
        const body = JSON.parse(r.body.toString("utf8"));
        return body.events ?? [body];
      });
      const delivered = sent.filter((e) => e.event_type === "cron_run").map((e) => e.event_id);
      assert.deepEqual(delivered, written.map((l) => l.id), "the ids of run one");
      assert.equal(sent.filter((e) => e.event_type === "cron_run").length, 3, "run one's events were delivered by run two");
      assert.equal(existsSync(spill), false, "delivered, so the file is removed");
      const stats = JSON.parse(second.out.trim().split("\n").at(-1));
      assert.equal(stats.replayedEvents, 3);
      assert.equal(stats.delivered, 4);
    } finally {
      await stub.close();
    }
  });
});

describe("the packed package", () => {
  test("installs from its tarball and works for CommonJS and ESM consumers, with types", async (t) => {
    const out = scratch("metricsis-pack-");
    const packed = JSON.parse(execFileSync("npm", ["pack", "--json", "--pack-destination", out, "--ignore-scripts"], { cwd: packageRoot, encoding: "utf8" }));
    const tarball = join(out, packed[0].filename);
    const files = packed[0].files.map((f) => f.path);
    assert.ok(files.includes("package.json") && files.includes("README.md") && files.includes("dist/esm/index.js") && files.includes("dist/cjs/index.js"));
    assert.ok(files.every((f) => !f.startsWith("tests/") && !f.startsWith("src/") && !f.includes(".metricsis")), `the tarball holds only the build: ${files.join(", ")}`);

    const consumer = join(out, "consumer");
    mkdirSync(consumer);
    writeFileSync(join(consumer, "package.json"), JSON.stringify({ name: "consumer", private: true }));
    execFileSync("npm", ["install", "--no-audit", "--no-fund", "--ignore-scripts", tarball], { cwd: consumer, stdio: "ignore" });
    assert.deepEqual(JSON.parse(readFileSync(join(consumer, "node_modules/@metricsis/node/package.json"), "utf8")).dependencies ?? {}, {});
    assert.deepEqual(readdirSync(join(consumer, "node_modules")).filter((n) => n !== ".package-lock.json").sort(), ["@metricsis"], "no dependency came with it");

    const stub = await new Stub().listen();
    try {
      const program = `
        const events = [];
        const { Metricsis, MetricsisError, VERSION } = KIND;
        const client = new Metricsis({ apiKey: process.env.METRICSIS_TEST_KEY, endpoint: process.env.METRICSIS_TEST_URL, allowInsecureHttp: true, persistence: false, logger: null, background: false });
        client.track("hello", "consumer", { from: "KINDNAME" });
        client.flush().then((r) => { console.log(JSON.stringify({ delivered: r.delivered, version: VERSION, isError: new MetricsisError({ code: "X", message: "y" }) instanceof Error })); return client.shutdown(); });
      `;
      writeFileSync(join(consumer, "cjs.cjs"), program.replace("KIND", 'require("@metricsis/node")').replace("KINDNAME", "cjs"));
      writeFileSync(join(consumer, "esm.mjs"), program.replace("KIND", 'await import("@metricsis/node")').replace("KINDNAME", "esm"));
      for (const file of ["cjs.cjs", "esm.mjs"]) {
        const result = await run(join(consumer, file), { METRICSIS_TEST_URL: stub.url });
        assert.equal(result.code, 0, result.err);
        const printed = JSON.parse(result.out.trim());
        assert.equal(printed.delivered, 2, file);
        assert.equal(printed.version, "0.1.0");
        assert.equal(printed.isError, true);
      }
      const froms = stub.requests.flatMap((r) => {
        const body = JSON.parse(r.body.toString("utf8"));
        return body.events ?? [body];
      }).map((e) => e.payload.from).filter(Boolean).sort();
      assert.deepEqual(froms, ["cjs", "esm"]);
    } finally {
      await stub.close();
    }

    // The types compile under `strict` for both kinds of consumer, and a wrong call does not.
    const tsc = join(packageRoot, "node_modules", "typescript", "bin", "tsc");
    const sample = `
      import { Metricsis, MetricsisAuthError, type FlushResult, type MetricsisOptions } from "@metricsis/node";
      const options: MetricsisOptions = { apiKey: "mts_k_" + "0".repeat(32), flushSize: 10, persistence: { path: ".q.ndjson", maxBytes: 1024 }, onEventRejected: (event, error) => { console.log(event.eventId, error.code); } };
      const client = new Metricsis(options);
      const id: string | null = client.track("a", "b", { n: 1 }, { eventTime: new Date() });
      client.on("error", (error) => { const e: MetricsisAuthError | Error = error; console.log(e.message, id); });
      client.on("stateChange", (change) => { console.log(change.from, change.to); });
      const result: Promise<FlushResult> = client.flush();
      void result;
    `;
    const wrong = `
      import { Metricsis } from "@metricsis/node";
      // @ts-expect-error: flushSize is a number
      new Metricsis({ apiKey: "k", flushSize: "20" });
      // @ts-expect-error: there is no project argument anywhere
      new Metricsis({ apiKey: "k", projectId: "p" });
      const client = new Metricsis({ apiKey: "k" });
      // @ts-expect-error: the payload is an object
      client.track("a", "b", 5);
      // @ts-expect-error: unknown event name
      client.on("nope", () => undefined);
    `;
    for (const [flavour, module, resolution, extension] of [["esm", "NodeNext", "NodeNext", "mts"], ["cjs", "NodeNext", "NodeNext", "cts"]]) {
      writeFileSync(join(consumer, `types-${flavour}.${extension}`), sample);
      writeFileSync(join(consumer, `wrong-${flavour}.${extension}`), wrong);
      for (const name of [`types-${flavour}.${extension}`, `wrong-${flavour}.${extension}`]) {
        try {
          execFileSync(process.execPath, [tsc, "--noEmit", "--strict", "--skipLibCheck", "--target", "ES2022", "--module", module, "--moduleResolution", resolution, "--types", "node", "--typeRoots", join(packageRoot, "node_modules", "@types"), name], { cwd: consumer, encoding: "utf8", stdio: "pipe" });
        } catch (error) {
          assert.fail(`${name} does not compile: ${error.stdout}`);
        }
      }
    }
    t.diagnostic("typed samples compiled for ESM and CommonJS consumers");
  });
});
