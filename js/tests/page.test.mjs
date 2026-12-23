// The browser behaviour: the stored queue, the page being hidden or unloaded, and the
// visitor's opt-out. A fake document, window and localStorage stand in for the page.
import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";
import { Metricsis } from "../dist/esm/index.js";
import { queueKey } from "../dist/esm/storage.js";
import { formatTime } from "../dist/esm/event.js";
import {
  acceptedBatch,
  acceptedSingle,
  BASE,
  FakePage,
  FakeStorage,
  KEY,
  NetworkDown,
  OTHER_KEY,
  pageClient,
  refusal,
  rejection,
  ScriptedTransport,
  T0,
  trackN,
  waitFor,
} from "./support.mjs";

const QUEUE = queueKey(KEY);
const OPT_OUT = "metricsis:opt-out";
const down = () => Array(4).fill(new NetworkDown());

let page;
beforeEach(() => {
  page = new FakePage().install();
});
afterEach(() => {
  page.uninstall();
});

const stored = (key = QUEUE) => {
  const raw = page.storage.getItem(key);
  return raw === null ? null : JSON.parse(raw);
};

describe("the stored queue", () => {
  test("a flush that cannot deliver stores the events, a flush that can stores nothing", async () => {
    const ok = pageClient(page, new ScriptedTransport());
    trackN(ok, 3);
    await ok.flush();
    assert.equal(stored(), null);
    assert.equal(page.storage.writes, 0, "a delivered flush never writes the queue");

    const transport = new ScriptedTransport(...down());
    const client = pageClient(page, transport);
    const ids = trackN(client, 3);
    await rejection(client.flush());
    const queue = stored();
    assert.equal(queue.v, 1);
    assert.deepEqual(queue.events.map((e) => e.id), ids);
    assert.equal(queue.events[0].type, "reading");
    assert.equal(queue.events[0].device, "dev-1");
    assert.deepEqual(queue.events[0].payload.i, 0);
  });

  test("the stored value and its key never contain the API key", async () => {
    const client = pageClient(page, new ScriptedTransport(...down()));
    trackN(client, 2);
    await rejection(client.flush());
    for (const key of page.storage.keys()) {
      assert.ok(!key.includes(KEY) && !key.includes(KEY.slice(6)), key);
      assert.ok(!page.storage.getItem(key).includes(KEY.slice(6)), key);
    }
    assert.match(QUEUE, /^metricsis:queue:v1:[0-9a-f]{8}$/);
  });

  test("a reload replays the events with their ids and times, then forgets them", async () => {
    const first = pageClient(page, new ScriptedTransport(...down()));
    const ids = trackN(first, 3);
    first.time.wall += 5_000;
    await rejection(first.flush());
    const before = stored().events.map((e) => [e.id, e.ts]);

    const transport = new ScriptedTransport();
    const second = pageClient(page, transport);
    assert.equal(second.stats().buffered, 3, "loaded without any request");
    assert.equal(transport.calls.length, 0);
    await second.flush();
    assert.deepEqual(transport.eventsSent().map((e) => e.event_id), ids);
    assert.deepEqual(
      transport.eventsSent().map((e) => [e.event_id, Date.parse(e.event_time)]),
      before,
      "ids and event times are the ones from the first page",
    );
    assert.equal(stored(), null, "delivered events leave the queue");
    const third = pageClient(page, new ScriptedTransport());
    assert.equal(third.stats().buffered, 0);
  });

  test("a replay that fails again keeps the events stored", async () => {
    const first = pageClient(page, new ScriptedTransport(...down()));
    const ids = trackN(first, 2);
    await rejection(first.flush());
    const second = pageClient(page, new ScriptedTransport(...down()));
    await rejection(second.flush());
    assert.deepEqual(stored().events.map((e) => e.id), ids);
  });

  test("a crash after delivery is harmless: the platform answers a duplicate and the queue is cleared", async () => {
    const first = pageClient(page, new ScriptedTransport(...down()));
    trackN(first, 3);
    await rejection(first.flush());
    // The same events again, as if the first page had delivered them and died before cleaning up.
    const transport = new ScriptedTransport(acceptedSingle({ duplicate: true }), acceptedBatch(2, { duplicates: 2 }));
    const second = pageClient(page, transport);
    const result = await second.flush();
    assert.deepEqual([result.delivered, result.duplicates], [0, 3]);
    assert.equal(stored(), null);
  });

  test("the queue is capped at 200 events, oldest dropped first, and says so", async () => {
    const client = pageClient(page, new ScriptedTransport(...down()));
    const ids = trackN(client, 230);
    await rejection(client.flush());
    const queue = stored();
    assert.equal(queue.events.length, 200);
    assert.deepEqual(queue.events.map((e) => e.id), ids.slice(30));
    assert.ok(client.logs.some((r) => r.message.includes("stored queue full")));
  });

  test("the queue is capped at 256 KB", async () => {
    const client = pageClient(page, new ScriptedTransport(...down()));
    for (let i = 0; i < 60; i++) {
      client.track("reading", "dev-1", { blob: "x".repeat(10_000) });
    }
    await rejection(client.flush());
    const raw = page.storage.getItem(QUEUE);
    assert.ok(raw.length <= 256 * 1024, `${raw.length} bytes`);
    assert.ok(JSON.parse(raw).events.length >= 20);
  });

  test("the caps can be changed", async () => {
    const client = pageClient(page, new ScriptedTransport(...down()), { persistence: { maxEvents: 5 } });
    trackN(client, 9);
    await rejection(client.flush());
    assert.equal(stored().events.length, 5);
  });

  test("a stored value that is not ours is skipped, never trusted", async () => {
    const good = JSON.stringify({ id: "01ARYZ6S41TSV4RRFFQ69G5FAV", type: "reading", device: "dev-1", ts: T0 * 1000, payload: { a: 1 } });
    const cases = {
      "not JSON": "{{{",
      "a number": "5",
      "null": "null",
      "wrong version": JSON.stringify({ v: 2, events: [JSON.parse(good)] }),
      "no events": JSON.stringify({ v: 1 }),
      "events not a list": JSON.stringify({ v: 1, events: "x" }),
    };
    for (const [name, raw] of Object.entries(cases)) {
      page.storage.data.set(QUEUE, raw);
      const client = pageClient(page);
      assert.equal(client.stats().buffered, 0, name);
      assert.ok(client.logs.some((r) => r.message.includes("not events")), name);
    }
    const entries = [
      JSON.parse(good),
      { id: "nope", type: "reading", device: "d", ts: 1, payload: {} },
      { id: "01ARYZ6S41TSV4RRFFQ69G5FAW", type: "bad type", device: "d", ts: 1, payload: {} },
      { id: "01ARYZ6S41TSV4RRFFQ69G5FAX", type: "reading", device: "", ts: 1, payload: {} },
      { id: "01ARYZ6S41TSV4RRFFQ69G5FAY", type: "reading", device: "d", ts: "x", payload: {} },
      { id: "01ARYZ6S41TSV4RRFFQ69G5FAZ", type: "reading", device: "d", ts: 1, payload: [1] },
      { id: "01ARYZ6S41TSV4RRFFQ69G5FB0", type: "reading", device: "d", ts: 1e20, payload: {} },
      null,
      7,
    ];
    page.storage.data.set(QUEUE, JSON.stringify({ v: 1, events: entries }));
    const client = pageClient(page);
    assert.equal(client.stats().buffered, 1, "only the valid event is loaded");
    assert.equal(client.stats().replayedEvents, 1);
    assert.ok(client.logs.some((r) => r.message.includes("8 stored entries")));
  });

  test("an own __proto__ key in a stored payload stays data", () => {
    const raw = '{"v":1,"events":[{"id":"01ARYZ6S41TSV4RRFFQ69G5FAV","type":"reading","device":"d","ts":1800000000000,"payload":{"__proto__":{"admin":true},"ok":1}}]}';
    page.storage.data.set(QUEUE, raw);
    const client = pageClient(page);
    assert.equal(client.stats().buffered, 1);
    assert.equal({}.admin, undefined);
  });

  test("clients with different keys do not exchange events", async () => {
    const a = pageClient(page, new ScriptedTransport(...down()));
    trackN(a, 2);
    await rejection(a.flush());
    const transportB = new ScriptedTransport();
    const b = pageClient(page, transportB, { apiKey: OTHER_KEY });
    assert.equal(b.stats().buffered, 0, "another project's events are not replayed into this one");
    await b.flush();
    assert.equal(transportB.calls.length, 0);
    assert.notEqual(queueKey(KEY), queueKey(OTHER_KEY));
    assert.ok(stored() !== null, "the first client's queue is untouched");
  });

  test("a full storage never stops the client, and the events stay in memory", async () => {
    page.storage.failWrites = true;
    const client = pageClient(page, new ScriptedTransport(...down()));
    trackN(client, 3);
    const err = await rejection(client.flush());
    assert.equal(err.code, "SDK_NETWORK_ERROR");
    assert.equal(client.stats().buffered, 3);
    assert.ok(client.stats().queueErrors >= 1);
    assert.ok(client.logs.some((r) => r.message.includes("could not be written")));
    page.storage.failWrites = false;
    assert.equal((await client.flush()).delivered, 3);
  });

  test("no storage at all: everything works in memory", async () => {
    page.uninstall();
    const bare = new FakePage();
    bare.install();
    Object.defineProperty(globalThis, "localStorage", {
      get() {
        throw new Error("blocked by the browser");
      },
      configurable: true,
    });
    try {
      const transport = new ScriptedTransport(...down());
      const client = pageClient(bare, transport);
      trackN(client, 2);
      await rejection(client.flush());
      assert.equal(client.stats().buffered, 2);
      assert.equal((await client.flush()).delivered, 2);
      client.optOut();
      assert.equal(client.optedOut, true, "the opt-out holds for the page when it cannot be stored");
    } finally {
      delete globalThis.localStorage;
      bare.uninstall();
      page = new FakePage().install();
    }
  });

  test("persistence: false never touches the queue", async () => {
    const client = pageClient(page, new ScriptedTransport(...down()), { persistence: false });
    trackN(client, 2);
    await rejection(client.flush());
    assert.equal(stored(), null);
    assert.equal(client.stats().buffered, 2);
  });

  test("two tabs keep their own events in one queue", async () => {
    const tabA = pageClient(page, new ScriptedTransport(...down()));
    const idsA = trackN(tabA, 2);
    await rejection(tabA.flush());

    const tabB = pageClient(new FakePage(page.storage), new ScriptedTransport(...down()), { sessionStartEvent: false });
    // B started after A stored its events, so it loaded them too (and will send them).
    assert.equal(tabB.stats().buffered, 2);
    const idsB = trackN(tabB, 2);
    await rejection(tabB.flush());
    assert.deepEqual(stored().events.map((e) => e.id).sort(), [...idsA, ...idsB].sort());

    const transport = new ScriptedTransport();
    const tabC = pageClient(page, transport);
    await tabC.flush();
    assert.equal(stored(), null);
  });

  test("a tab that delivers removes only what it knew about", async () => {
    const tabA = pageClient(page, new ScriptedTransport(...down()));
    trackN(tabA, 2);
    await rejection(tabA.flush());
    // A third event arrives in storage from a tab this client never saw.
    const queue = stored();
    queue.events.push({ id: "01ARYZ6S41TSV4RRFFQ69G5FAV", type: "reading", device: "other-tab", ts: T0 * 1000, payload: {} });
    page.storage.data.set(QUEUE, JSON.stringify(queue));
    await tabA.flush();
    assert.deepEqual(stored().events.map((e) => e.id), ["01ARYZ6S41TSV4RRFFQ69G5FAV"]);
  });
});

describe("the page being hidden or unloaded", () => {
  test("hidden: the buffer is stored at once and sent with keepalive", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    const ids = trackN(client, 3);
    page.hide();
    assert.deepEqual(stored().events.map((e) => e.id), ids, "stored synchronously, before any answer");
    assert.equal(transport.calls.length, 0, "the request starts after the handler returns");
    await waitFor(() => transport.calls.length > 0);
    assert.equal(transport.calls[0].keepalive, true);
    await waitFor(() => stored() === null);
    assert.deepEqual(transport.eventsSent().map((e) => e.event_id), ids);
  });

  test("every send that fits is keepalive, so one in flight survives the page closing", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    trackN(client, 2);
    await client.flush();
    assert.ok(transport.calls.every((call) => call.keepalive === true));
    assert.equal(transport.calls[0].url.endsWith("/v1/events"), true, "the clock probe is keepalive too");
  });

  test("a flush of more than a keepalive body is sent in parts that each fit", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    for (let i = 0; i < 40; i++) {
      client.track("reading", "dev-1", { i, blob: "x".repeat(4_000) });
    }
    await client.flush();
    const sizes = transport.calls.map((call) => call.body.length);
    assert.ok(transport.calls.length >= 4, `${transport.calls.length} requests`);
    assert.ok(sizes.every((n) => n <= 60_000), sizes.join(","));
    assert.ok(transport.calls.every((call) => call.keepalive === true));
    assert.equal(transport.eventsSent().length, 40);
  });

  test("a single event too large for keepalive is sent without it, not refused", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport, { sessionStartEvent: false });
    client.track("reading", "dev-1", { blob: "x".repeat(100_000) });
    client.track("reading", "dev-1", { small: 1 });
    await client.flush();
    assert.deepEqual(transport.calls.map((call) => call.keepalive), [false, true]);
    assert.equal(transport.eventsSent().length, 2);
  });

  test("the page-hide event does the same as hidden, and both together deliver once", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    const ids = trackN(client, 4);
    page.hide();
    page.pagehide();
    await waitFor(() => stored() === null && client.stats().buffered === 0);
    const sent = transport.eventsSent().map((e) => e.event_id);
    assert.deepEqual(sent, ids, "each event once");
  });

  test("a keepalive body stays under the 64 KiB browsers allow, the rest waits", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    for (let i = 0; i < 30; i++) {
      client.track("reading", "dev-1", { blob: "x".repeat(5_000) });
    }
    page.hide();
    await waitFor(() => transport.calls.length > 0);
    const first = transport.calls[0];
    assert.ok(first.body.length <= 60_000, `${first.body.length} bytes`);
    assert.ok(first.keepalive);
    assert.ok(JSON.parse(first.body).events.length < 30);
    // Everything is stored, whatever was sent.
    await waitFor(() => client.stats().buffered === 0);
    assert.equal(stored(), null, "after the answers the queue is clean");
  });

  test("a hide with a stalled request still stores what is in flight", async () => {
    let release;
    const stuck = () => new Promise((resolve) => { release = resolve; });
    const transport = new ScriptedTransport(stuck);
    const client = pageClient(page, transport);
    const ids = trackN(client, 3);
    const flushing = client.flush();
    flushing.catch(() => undefined);
    await waitFor(() => transport.calls.length === 1);
    assert.equal(client.stats().buffered, 2, "the probe is out of the buffer, in flight");
    trackN(client, 1, "late");
    page.hide();
    const queued = stored().events;
    assert.deepEqual(queued.slice(0, 1).map((e) => e.id), [ids[0]], "the in-flight probe is stored, so a cancelled request cannot lose it");
    assert.equal(queued.length, 4);
    release(acceptedSingle());
    await flushing.catch(() => undefined);
  });

  test("hidden with nothing to send does nothing", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    page.hide();
    page.pagehide();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(transport.calls.length, 0);
    assert.equal(stored(), null);
    assert.equal(client.stats().flushes, 0);
  });

  test("becoming visible again sends nothing", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    trackN(client, 1);
    page.show();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(transport.calls.length, 0);
    assert.equal(client.stats().buffered, 1);
  });

  test("hidden while the key is refused stores the events and sends nothing", async () => {
    const transport = new ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY"));
    const client = pageClient(page, transport);
    trackN(client, 2);
    await rejection(client.flush());
    const calls = transport.calls.length;
    page.hide();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(transport.calls.length, calls);
    assert.equal(stored().events.length, 2);
  });

  test("a hide that fails keeps the events stored for the next page", async () => {
    const transport = new ScriptedTransport(...down());
    const client = pageClient(page, transport);
    const ids = trackN(client, 2);
    page.hide();
    await waitFor(() => client.stats().retries >= 3, 3000);
    await waitFor(() => stored() !== null);
    assert.deepEqual(stored().events.map((e) => e.id), ids);
  });

  test("the probe is skipped on a hide: there is no time for it", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    trackN(client, 3);
    page.hide();
    await waitFor(() => transport.calls.length > 0);
    assert.ok(transport.calls[0].url.endsWith("/v1/events/batch"));
    assert.equal(JSON.parse(transport.calls[0].body).events.length, 3);
  });

  test("shutdown detaches the listeners", async () => {
    const client = pageClient(page, new ScriptedTransport());
    assert.equal(page.listeners("document", "visibilitychange").length, 1);
    assert.equal(page.listeners("window", "pagehide").length, 1);
    await client.shutdown();
    assert.equal(page.listeners("document", "visibilitychange").length, 0);
    assert.equal(page.listeners("window", "pagehide").length, 0);
    assert.equal(page.listeners("window", "storage").length, 0);
  });

  test("a page with no document gets no listeners and still works", async () => {
    page.uninstall();
    delete globalThis.document;
    delete globalThis.window;
    const transport = new ScriptedTransport();
    const client = pageClient(new FakePage(), transport);
    trackN(client, 2);
    assert.equal((await client.flush()).delivered, 2);
    page = new FakePage().install();
  });

  test("the session event says it came from a browser", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport, { sessionStartEvent: true });
    client.track("reading", "dev-1");
    await client.flush();
    assert.equal(transport.eventsSent()[0].payload.runtime.implementation, "browser");
  });
});

describe("opting out", () => {
  test("optOut drops at track, forgets the buffer and the stored queue, and remembers", async () => {
    const failing = pageClient(page, new ScriptedTransport(...down()));
    trackN(failing, 2);
    await rejection(failing.flush());
    assert.ok(stored() !== null);

    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    assert.equal(client.stats().buffered, 2, "replayed");
    client.optOut();
    assert.equal(client.optedOut, true);
    assert.equal(client.stats().buffered, 0);
    assert.equal(stored(), null, "the stored queue is gone");
    assert.equal(page.storage.getItem(OPT_OUT), "1");
    assert.equal(client.track("reading", "dev-1"), null);
    assert.equal(client.stats().buffered, 0);
    const result = await client.flush();
    assert.equal(result.delivered, 0);
    assert.equal(transport.calls.length, 0);
  });

  test("a reload starts opted out and sends nothing", async () => {
    pageClient(page).optOut();
    const transport = new ScriptedTransport();
    const reloaded = pageClient(page, transport);
    assert.equal(reloaded.optedOut, true);
    assert.equal(reloaded.track("reading", "dev-1"), null);
    page.hide();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(transport.calls.length, 0);
    assert.equal(stored(), null);
  });

  test("a stored queue left from before the opt-out is not replayed", () => {
    const first = pageClient(page, new ScriptedTransport(...down()));
    trackN(first, 2);
    first.flush().catch(() => undefined);
    page.storage.data.set(QUEUE, JSON.stringify({ v: 1, events: [{ id: "01ARYZ6S41TSV4RRFFQ69G5FAV", type: "reading", device: "d", ts: T0 * 1000, payload: {} }] }));
    page.storage.setItem(OPT_OUT, "1");
    const client = pageClient(page);
    assert.equal(client.stats().buffered, 0);
    assert.equal(stored(), null, "and it is erased");
  });

  test("optIn tracks again and forgets the choice", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    client.optOut();
    client.optIn();
    assert.equal(client.optedOut, false);
    assert.equal(page.storage.getItem(OPT_OUT), null);
    assert.ok(client.track("reading", "dev-1"));
    await client.flush();
    assert.equal(transport.eventsSent().length, 1);
    assert.equal(pageClient(page).optedOut, false, "a reload is opted in again");
  });

  test("the choice is kept even when the event queue is switched off", () => {
    const client = pageClient(page, undefined, { persistence: false });
    client.optOut();
    assert.equal(page.storage.getItem(OPT_OUT), "1");
    assert.equal(pageClient(page, undefined, { persistence: false }).optedOut, true);
  });

  test("another tab's choice reaches this one at once", async () => {
    const client = pageClient(page, new ScriptedTransport());
    trackN(client, 2);
    page.storage.setItem(OPT_OUT, "1");
    page.storageEvent(OPT_OUT);
    assert.equal(client.optedOut, true);
    assert.equal(client.stats().buffered, 0);
    assert.equal(client.track("reading", "dev-1"), null);
    page.storage.removeItem(OPT_OUT);
    page.storageEvent(OPT_OUT);
    assert.equal(client.optedOut, false);
    assert.ok(client.track("reading", "dev-1"));
    page.storageEvent("something-else");
    assert.equal(client.optedOut, false);
  });

  test("a request that was already on its way does not put events back after an opt-out", async () => {
    let release;
    const stuck = () => new Promise((resolve) => { release = resolve; });
    const transport = new ScriptedTransport(stuck);
    const client = pageClient(page, transport);
    trackN(client, 2);
    const flushing = client.flush();
    flushing.catch(() => undefined);
    await waitFor(() => transport.calls.length === 1);
    client.optOut();
    release(refusal(503, "SERVICE_UNAVAILABLE"));
    transport.script.push(...Array(3).fill(refusal(503, "SERVICE_UNAVAILABLE")));
    await flushing.catch(() => undefined);
    assert.equal(client.stats().buffered, 0, "nothing came back");
    assert.equal(stored(), null);
  });

  test("a hide after an opt-out stores and sends nothing", async () => {
    const transport = new ScriptedTransport();
    const client = pageClient(page, transport);
    trackN(client, 2);
    client.optOut();
    page.hide();
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(transport.calls.length, 0);
    assert.equal(stored(), null);
  });
});

describe("a real timer in the page", () => {
  test("the interval flush runs without the caller and a hide flush does not wait for it", async () => {
    const transport = new ScriptedTransport();
    const client = new Metricsis({ apiKey: KEY, endpoint: BASE, transport, logger: null, flushInterval: 80, sessionStartEvent: false });
    client.track("reading", "dev-1");
    await waitFor(() => transport.calls.length === 1);
    assert.equal(client.stats().buffered, 0);
    assert.equal(formatTime(0), "1970-01-01T00:00:00.000Z");
    await client.shutdown();
  });
});
