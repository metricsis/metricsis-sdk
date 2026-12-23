// The spill file: written only when a flush could not deliver, replayed by the next
// client, capped with drop-oldest, and never trusted blindly.
import assert from "node:assert/strict";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, beforeEach, describe, test } from "node:test";
import { MetricsisAuthError, MetricsisRetryableError } from "../dist/esm/index.js";
import { BufferedEvent } from "../dist/esm/event.js";
import { keyMark, SpillFile } from "../dist/esm/persistence.js";
import { encodeUlid } from "../dist/esm/ulid.js";
import { acceptedBatch, acceptedSingle, KEY, makeClient, NetworkDown, refusal, rejection, ScriptedTransport, T0, trackN } from "./support.mjs";

const roots = [];
function scratch() {
  const dir = mkdtempSync(join(tmpdir(), "metricsis-spill-"));
  roots.push(dir);
  return dir;
}
after(() => {
  for (const dir of roots) {
    rmSync(dir, { recursive: true, force: true });
  }
});

// The events of a file: its first line is the key's mark, not an event.
const lines = (file) => readFileSync(file, "utf8").split("\n").filter((l) => l !== "").map((l) => JSON.parse(l)).filter((l) => l.spill_key === undefined);
const MARK = keyMark(KEY);
const MARK_LINE = `{"v":1,"spill_key":"${MARK}"}\n`;
const down = () => Array(60).fill(new NetworkDown());

describe("when the file is written", () => {
  let dir;
  let file;
  beforeEach(() => {
    dir = scratch();
    file = join(dir, ".metricsis", "queue.ndjson");
  });

  test("never on a flush that delivers", async () => {
    const client = makeClient(new ScriptedTransport(), { persistence: { path: file } });
    trackN(client, 5);
    await client.flush();
    await client.shutdown();
    assert.equal(existsSync(join(dir, ".metricsis")), false, "not even the directory is made");
  });

  test("on a flush that fails: every buffered event, in order, with its id", async () => {
    const client = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false });
    const ids = trackN(client, 4);
    assert.ok((await rejection(client.flush())) instanceof MetricsisRetryableError);
    const written = lines(file);
    assert.deepEqual(written.map((l) => l.id), ids);
    assert.deepEqual(written.map((l) => l.payload.i), [0, 1, 2, 3]);
    assert.equal(written[0].v, 1);
    assert.equal(written[0].ts, T0 * 1000);
    assert.equal(client.stats().spilledEvents, 4);
  });

  test("with owner-only permissions, and never the key", async () => {
    const client = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false });
    trackN(client, 2);
    await rejection(client.flush());
    assert.equal(statSync(file).mode & 0o777, 0o600);
    assert.equal(statSync(join(dir, ".metricsis")).mode & 0o777, 0o700);
    assert.ok(!readFileSync(file, "utf8").includes(KEY.slice(6)));
    assert.deepEqual(readdirSync(join(dir, ".metricsis")), ["queue.ndjson"], "no temporary file is left behind");
  });

  test("a later flush that delivers removes it", async () => {
    const client = makeClient(new ScriptedTransport(...Array(4).fill(new NetworkDown())), { persistence: { path: file }, sessionStartEvent: false });
    trackN(client, 3);
    await rejection(client.flush());
    assert.ok(existsSync(file));
    assert.equal((await client.flush()).delivered, 3);
    assert.equal(existsSync(file), false);
    assert.equal(client.stats().spilledEvents, 0);
  });

  test("a flush that fails again rewrites it with what is still buffered", async () => {
    const client = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false });
    trackN(client, 2);
    await rejection(client.flush());
    trackN(client, 2);
    await rejection(client.flush());
    assert.equal(lines(file).length, 4);
  });

  test("a flush the plan refuses leaves the events in the file for the next run", async () => {
    const client = makeClient(new ScriptedTransport(refusal(402, "PLAN_LIMIT_REACHED", "limit")), { persistence: { path: file }, sessionStartEvent: false });
    trackN(client, 3);
    await rejection(client.flush());
    assert.equal(lines(file).length, 3);
  });

  test("events the platform could not queue stay in the file too", async () => {
    const errors = [{ index: 0, code: "QUEUE_FULL", message: "queue unavailable" }];
    const client = makeClient(new ScriptedTransport(acceptedSingle(), acceptedBatch(1, { errors })), { persistence: { path: file }, sessionStartEvent: false });
    const ids = trackN(client, 2);
    await rejection(client.flush());
    assert.deepEqual(lines(file).map((l) => l.id), [ids[1]]);
  });

  test("shutdown writes what it could not send", async () => {
    const client = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, shutdownTimeout: 3000 });
    trackN(client, 3);
    await client.shutdown();
    assert.equal(lines(file).length, 4, "the session event and three readings");
    assert.equal(client.stats().droppedOnClose, 0);
  });

  test("shutdown of a halted client writes what is buffered after the halt", async () => {
    const client = makeClient(new ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY", "revoked")), { persistence: { path: file }, sessionStartEvent: false });
    trackN(client, 2);
    assert.ok((await rejection(client.flush())) instanceof MetricsisAuthError);
    trackN(client, 3);
    await client.shutdown();
    assert.equal(lines(file).length, 5);
  });

  test("without a file, what could not be sent is counted as dropped on shutdown", async () => {
    const client = makeClient(new ScriptedTransport(...down()), { persistence: false, shutdownTimeout: 3000, sessionStartEvent: false });
    trackN(client, 3);
    await client.shutdown();
    assert.equal(client.stats().droppedOnClose, 3);
  });

  test("a file that cannot be written does not stop ingestion", async () => {
    const blocker = join(dir, "blocker");
    writeFileSync(blocker, "x");
    const client = makeClient(new ScriptedTransport(...down()), { persistence: { path: join(blocker, "inside", "queue.ndjson") }, sessionStartEvent: false });
    trackN(client, 2);
    const err = await rejection(client.flush());
    assert.ok(err instanceof MetricsisRetryableError, "the flush still reports the network failure");
    assert.equal(client.stats().spillErrors, 1);
    assert.equal(client.stats().buffered, 2, "the events are still in memory");
    assert.ok(client.logs.some((r) => r.level === "warn" && r.message.includes("spill file")));
    assert.ok(!JSON.stringify(client.logs).includes(blocker), "the log names no path");
  });
});

describe("replay", () => {
  let dir;
  let file;
  beforeEach(() => {
    dir = scratch();
    file = join(dir, "queue.ndjson");
  });

  test("a cron job that ran while the API was down still delivers: the next run sends the same events", async () => {
    const first = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, shutdownTimeout: 3000 });
    const ids = trackN(first, 3);
    await first.shutdown();
    assert.ok(existsSync(file));
    const transport = new ScriptedTransport();
    const second = makeClient(transport, { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(second.stats().replayedEvents, 4);
    assert.equal(second.stats().buffered, 4);
    const result = await second.flush();
    assert.equal(result.delivered, 4);
    const sent = transport.eventsSent();
    assert.deepEqual(sent.filter((e) => e.event_type === "reading").map((e) => e.event_id), ids, "the original ids");
    assert.equal(sent[0].event_type, "sdk_session_start");
    assert.equal(sent[1].event_time, new Date(T0 * 1000).toISOString(), "the original time, not the time of the replay");
    assert.equal(existsSync(file), false, "delivered, so the file is gone");
  });

  test("replayed events keep their original sequence and boot id; the new run has its own", async () => {
    const first = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 3000 });
    trackN(first, 2);
    await first.shutdown();
    const transport = new ScriptedTransport();
    const second = makeClient(transport, { persistence: { path: file }, sessionStartEvent: false });
    second.track("reading", "dev-1", { i: 9 });
    await second.flush();
    const sent = transport.eventsSent();
    assert.deepEqual(sent.map((e) => e.payload._seq), [0, 1, 0]);
    assert.equal(sent[0].payload._boot_id, sent[1].payload._boot_id);
    assert.notEqual(sent[0].payload._boot_id, sent[2].payload._boot_id);
  });

  test("the replay is safe to repeat: the file stays until delivery", async () => {
    const first = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 3000 });
    trackN(first, 2);
    await first.shutdown();
    const before = readFileSync(file, "utf8");
    const second = makeClient(new ScriptedTransport(), { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(second.stats().buffered, 2);
    assert.equal(readFileSync(file, "utf8"), before, "loading does not change or remove the file");
    const third = makeClient(new ScriptedTransport(), { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(third.stats().buffered, 2);
  });

  test("a missing file is nothing to replay", () => {
    const client = makeClient(undefined, { persistence: { path: join(dir, "none", "queue.ndjson") } });
    assert.equal(client.stats().replayedEvents, 0);
    assert.equal(client.stats().spillErrors, 0);
  });

  test("a torn last line and corrupt lines are skipped, the good ones replayed", async () => {
    const good = new BufferedEvent("01ARYZ6S41TSV4RRFFQ69G5FAV", "reading", "dev-1", T0 * 1000, '{"i":1,"_seq":0,"_boot_id":"aa"}');
    const also = new BufferedEvent("01ARYZ6S41TSV4RRFFQ69G5FAW", "reading", "dev-1", T0 * 1000, '{"i":2,"_seq":1,"_boot_id":"aa"}');
    const line = (e) => `{"v":1,"id":"${e.eventId}","type":"${e.eventType}","device":${e.deviceJson},"ts":${e.timeMs},"payload":${e.payloadJson}}`;
    writeFileSync(file, MARK_LINE + [line(good), "not json at all", '{"v":1,"id":"short"', line(also), '{"v":1,"id":"01ARYZ6S41TSV4RRFFQ69G5FAX","type":"rea'].join("\n"), { mode: 0o600 });
    const transport = new ScriptedTransport();
    const client = makeClient(transport, { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(client.stats().replayedEvents, 2);
    assert.equal(client.stats().replaySkipped, 3);
    assert.ok(client.logs.some((r) => r.message.includes("3 line(s)")));
    await client.flush();
    assert.deepEqual(transport.eventsSent().map((e) => e.event_id), [good.eventId, also.eventId]);
  });

  test("lines with a bad field are skipped, never sent", () => {
    const base = { v: 1, id: "01ARYZ6S41TSV4RRFFQ69G5FAV", type: "reading", device: "dev-1", ts: T0 * 1000, payload: { a: 1 } };
    const bad = [
      { ...base, v: 2 }, { ...base, id: "01ARYZ6S41TSV4RRFFQ69G5FAI" }, { ...base, type: "bad type" }, { ...base, type: "" },
      { ...base, device: "" }, { ...base, device: "a\u0000b" }, { ...base, device: 5 }, { ...base, ts: -1 }, { ...base, ts: 1.5 },
      { ...base, ts: "1800000000000" }, { ...base, payload: [1] }, { ...base, payload: null }, { ...base, payload: "x" },
      { ...base, payload: { a: "x".repeat(1_048_576) } }, [1, 2], "text", null,
    ];
    writeFileSync(file, MARK_LINE + bad.map((l) => JSON.stringify(l)).join("\n") + "\n", { mode: 0o600 });
    const client = makeClient(undefined, { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(client.stats().replayedEvents, 0);
    assert.equal(client.stats().replaySkipped, bad.length);
    assert.equal(client.stats().buffered, 0);
  });

  test("a file others can write is not replayed", () => {
    writeFileSync(file, '{"v":1,"id":"01ARYZ6S41TSV4RRFFQ69G5FAV","type":"reading","device":"d","ts":1800000000000,"payload":{}}\n', { mode: 0o600 });
    chmodSync(file, 0o666);
    const client = makeClient(undefined, { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(client.stats().buffered, 0);
    assert.equal(client.stats().spillErrors, 1);
    assert.ok(client.logs.some((r) => r.level === "warn" && r.message.includes("not read")));
    assert.ok(existsSync(file), "an untrusted file is left alone, not deleted");
  });

  test("a symbolic link is not followed", () => {
    const real = join(dir, "real.ndjson");
    writeFileSync(real, '{"v":1,"id":"01ARYZ6S41TSV4RRFFQ69G5FAV","type":"reading","device":"d","ts":1800000000000,"payload":{}}\n', { mode: 0o600 });
    symlinkSync(real, file);
    const client = makeClient(undefined, { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(client.stats().buffered, 0);
    assert.equal(client.stats().spillErrors, 1);
  });

  test("a directory where the file should be is not replayed", () => {
    mkdirSync(file);
    const client = makeClient(undefined, { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(client.stats().buffered, 0);
  });

  test("a file larger than the cap is read from its end, and the cut line is not used", () => {
    const events = Array.from({ length: 50 }, (_unused, i) => new BufferedEvent(encodeUlid(BigInt(i), 0n), "reading", "dev-1", T0 * 1000, `{"i":${i}}`));
    writeFileSync(file, MARK_LINE + events.map((e) => `{"v":1,"id":"${e.eventId}","type":"reading","device":"dev-1","ts":${e.timeMs},"payload":${e.payloadJson}}\n`).join(""), { mode: 0o600 });
    const loaded = new SpillFile(file, Math.floor(statSync(file).size / 2), MARK).load();
    assert.ok(loaded.events.length > 0 && loaded.events.length < 50);
    assert.equal(loaded.skipped, 1, "the cut line");
    assert.equal(JSON.parse(loaded.events.at(-1).payloadJson).i, 49, "the newest events are the ones kept");
  });

  test("replayed events beyond the buffer's cap push the oldest out and count it", () => {
    const first = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 100 });
    trackN(first, 10);
    return first.flush().catch(() => undefined).then(() => {
      const second = makeClient(undefined, { persistence: { path: file }, sessionStartEvent: false, maxBufferEvents: 4, flushSize: 2 });
      assert.equal(second.stats().buffered, 4);
      assert.equal(second.stats().droppedOverflow, 6);
    });
  });
});

describe("the cap", () => {
  test("drop-oldest: the newest events are the ones that fit", async () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const client = makeClient(new ScriptedTransport(...down()), { persistence: { path: file, maxBytes: 4096 }, sessionStartEvent: false });
    const ids = [];
    for (let i = 0; i < 30; i++) {
      ids.push(client.track("reading", "dev-1", { i, blob: "x".repeat(300) }));
    }
    await rejection(client.flush());
    assert.ok(statSync(file).size <= 4096);
    const kept = lines(file).map((l) => l.id);
    assert.ok(kept.length > 0 && kept.length < 30);
    assert.deepEqual(kept, ids.slice(30 - kept.length), "a tail of the buffer, in order");
    assert.equal(client.stats().droppedSpillCap, 30 - kept.length);
    assert.equal(client.stats().buffered, 30, "the memory buffer is not cut by the file's cap");
  });

  test("the default cap is 10 MB", async () => {
    const dir = scratch();
    const spill = new SpillFile(join(dir, "q.ndjson"), 10 * 1024 * 1024, MARK);
    const events = Array.from({ length: 12 }, (_unused, i) => new BufferedEvent("01ARYZ6S41TSV4RRFFQ69G5FAV", "reading", "dev-1", T0 * 1000, JSON.stringify({ i, blob: "y".repeat(1_000_000) })));
    const { written, dropped } = await spill.save(events);
    assert.equal(written + dropped, 12);
    assert.ok(dropped >= 2);
    assert.ok(statSync(join(dir, "q.ndjson")).size <= 10 * 1024 * 1024);
  });
});

// The file belongs to the key that wrote it. A client started with another
// key, in the same folder or on the same explicit path, must never send those events
// into its own project.
describe("the file belongs to one key", () => {
  const OTHER = "mts_k_" + "fedcba9876543210".repeat(2);

  test("another key on the same path does not replay the file, and does not overwrite it", async () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const first = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 100 });
    trackN(first, 3);
    await first.shutdown();
    const before = readFileSync(file, "utf8");
    const transport = new ScriptedTransport(...down());
    const second = makeClient(transport, { apiKey: OTHER, persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 100 });
    assert.equal(second.stats().replayedEvents, 0, "not one event of the first key");
    assert.equal(second.stats().buffered, 0);
    assert.equal(second.stats().spillErrors, 1);
    assert.ok(second.logs.some((r) => r.level === "warn" && r.message.includes("another API key")));
    second.track("reading", "dev-9", { i: 9 });
    await second.shutdown();
    assert.equal(readFileSync(file, "utf8"), before, "the first key's events are kept for the first key");
    const third = makeClient(new ScriptedTransport(), { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(third.stats().replayedEvents, 3, "the first key gets its events back");
  });

  test("a file another key wrote after this client started is not overwritten either", async () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const early = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 100 });
    assert.equal(existsSync(file), false, "nothing there when it starts");
    const other = makeClient(new ScriptedTransport(...down()), { apiKey: OTHER, persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 100 });
    trackN(other, 2);
    await other.shutdown();
    const theirs = readFileSync(file, "utf8");
    trackN(early, 3);
    await rejection(early.flush());
    assert.equal(readFileSync(file, "utf8"), theirs, "the other key's events are kept");
    assert.ok(early.logs.some((r) => r.level === "warn" && r.message.includes("now belongs to another API key")));
    await early.shutdown();
    assert.equal(readFileSync(file, "utf8"), theirs);
    assert.equal(early.stats().droppedOnClose, 3, "this client's events were in memory only, and are counted");
  });

  test("a delivering client never removes another key's file", async () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const early = makeClient(new ScriptedTransport(...Array(4).fill(new NetworkDown())), { persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 100 });
    trackN(early, 1);
    await rejection(early.flush());
    assert.ok(existsSync(file));
    // The other key replaces the file (a clean start with the file already its own).
    const otherMark = keyMark(OTHER);
    writeFileSync(file, `{"v":1,"spill_key":"${otherMark}"}\n`, { mode: 0o600 });
    const theirs = readFileSync(file, "utf8");
    assert.equal((await early.flush()).delivered, 1);
    assert.equal(readFileSync(file, "utf8"), theirs);
  });

  test("the default path is one file per key", async () => {
    const dir = scratch();
    const cwd = process.cwd();
    process.chdir(dir);
    try {
      const first = makeClient(new ScriptedTransport(...down()), { persistence: {}, sessionStartEvent: false, shutdownTimeout: 100 });
      trackN(first, 2);
      await first.shutdown();
      const second = makeClient(new ScriptedTransport(...down()), { apiKey: OTHER, persistence: {}, sessionStartEvent: false, shutdownTimeout: 100 });
      assert.equal(second.stats().replayedEvents, 0);
      assert.equal(second.stats().spillErrors, 0, "its own file is simply not there yet");
      second.track("reading", "dev-9", { i: 9 });
      await second.shutdown();
      const files = readdirSync(join(dir, ".metricsis")).sort();
      assert.equal(files.length, 2, files.join(","));
      for (const name of files) {
        assert.match(name, /^queue-[0-9a-f]{16}\.ndjson$/);
      }
      const again = makeClient(new ScriptedTransport(), { persistence: {}, sessionStartEvent: false });
      assert.equal(again.stats().replayedEvents, 2);
    } finally {
      process.chdir(cwd);
    }
  });

  test("a file with no key mark (an older SDK's) is not replayed and is left alone", () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const legacy = '{"v":1,"id":"01ARYZ6S41TSV4RRFFQ69G5FAV","type":"reading","device":"d","ts":1800000000000,"payload":{}}\n';
    writeFileSync(file, legacy, { mode: 0o600 });
    const client = makeClient(undefined, { persistence: { path: file }, sessionStartEvent: false });
    assert.equal(client.stats().buffered, 0);
    assert.equal(client.stats().spillErrors, 1);
    assert.equal(readFileSync(file, "utf8"), legacy);
  });

  test("an older SDK's default file is named in a warning, never read or removed", () => {
    const dir = scratch();
    const cwd = process.cwd();
    process.chdir(dir);
    try {
      mkdirSync(".metricsis", { mode: 0o700 });
      const legacy = '{"v":1,"id":"01ARYZ6S41TSV4RRFFQ69G5FAV","type":"reading","device":"d","ts":1800000000000,"payload":{}}\n';
      writeFileSync(join(".metricsis", "queue.ndjson"), legacy, { mode: 0o600 });
      const client = makeClient(undefined, { persistence: {}, sessionStartEvent: false });
      assert.equal(client.stats().buffered, 0);
      assert.ok(client.logs.some((r) => r.level === "warn" && r.message.includes("older SDK version")));
      assert.equal(readFileSync(join(".metricsis", "queue.ndjson"), "utf8"), legacy);
    } finally {
      process.chdir(cwd);
    }
  });

  test("the mark is a hash, never the key", async () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const client = makeClient(new ScriptedTransport(...down()), { persistence: { path: file }, sessionStartEvent: false, shutdownTimeout: 100 });
    trackN(client, 1);
    await client.shutdown();
    const head = JSON.parse(readFileSync(file, "utf8").split("\n")[0]);
    assert.match(head.spill_key, /^[0-9a-f]{32}$/);
    assert.ok(!readFileSync(file, "utf8").includes(KEY.slice(6)));
  });

  test("a file cut to the cap keeps its mark: the head is read apart from the tail", () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const mark = keyMark(KEY);
    const events = Array.from({ length: 50 }, (_unused, i) => `{"v":1,"id":"${encodeUlid(BigInt(i), 0n)}","type":"reading","device":"dev-1","ts":${T0 * 1000},"payload":{"i":${i}}}\n`);
    writeFileSync(file, `{"v":1,"spill_key":"${mark}"}\n` + events.join(""), { mode: 0o600 });
    const loaded = new SpillFile(file, Math.floor(statSync(file).size / 2), mark).load();
    assert.equal(loaded.foreign, false);
    assert.ok(loaded.events.length > 0 && loaded.events.length < 50);
    assert.equal(JSON.parse(loaded.events.at(-1).payloadJson).i, 49);
  });
});

describe("an event larger than the cap", () => {
  // Drop-oldest dropped from the front until the rest fit. An event that alone is
  // over the cap never fits, so when it was the newest every event before it went
  // too and the file was removed: one oversized reading emptied the queue.
  test("is left out alone, and the events that fit are kept", async () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const spill = new SpillFile(file, 2048, MARK);
    const small = (i) => new BufferedEvent(encodeUlid(BigInt(i), 0n), "reading", "dev-1", T0 * 1000, `{"i":${i}}`);
    const huge = new BufferedEvent(encodeUlid(99n, 0n), "reading", "dev-1", T0 * 1000, `{"blob":"${"x".repeat(4096)}"}`);
    for (const order of [[small(0), small(1), huge], [small(0), huge, small(1)], [huge, small(0), small(1)]]) {
      const result = await spill.save(order);
      assert.deepEqual(result, { written: 2, dropped: 1 }, "only the oversized event is left out");
      assert.deepEqual(lines(file).map((l) => l.payload.i), [0, 1], "the others, in order");
      assert.ok(statSync(file).size <= 2048);
    }
  });

  test("alone, leaves no file", async () => {
    const dir = scratch();
    const file = join(dir, "queue.ndjson");
    const spill = new SpillFile(file, 2048, MARK);
    const huge = new BufferedEvent(encodeUlid(99n, 0n), "reading", "dev-1", T0 * 1000, `{"blob":"${"x".repeat(4096)}"}`);
    assert.deepEqual(await spill.save([huge]), { written: 0, dropped: 1 });
    assert.equal(existsSync(file), false);
  });
});
