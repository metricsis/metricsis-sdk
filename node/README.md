# Metricsis for Node.js

Send events from a service, a script or a cron job to [Metricsis](https://metricsis.com). Node.js
20 or later, no dependencies, ES modules and CommonJS, with TypeScript types.

```
npm install @metricsis/node
```

Create an API key in the [console](https://app.metricsis.com) under **Settings > API Keys**. The
[free plan](https://metricsis.com/pricing/) is enough to start.

```js
import { Metricsis } from "@metricsis/node"; // or: const { Metricsis } = require("@metricsis/node")

const metricsis = new Metricsis({ apiKey: process.env.METRICSIS_API_KEY });

metricsis.track("order_placed", "web-shop", { order_id: "ORD-123", total: 59.7 });

await metricsis.shutdown(); // when the program ends: sends what is still waiting
```

Open the **Events** page in the console: the event is there within seconds.

[Guide](https://metricsis.com/docs/sdk-node/) ·
[Source](https://github.com/metricsis/metricsis-sdk/tree/main/node)

## Examples

```js
// A service: one client for the whole process, closed when it stops
process.on("SIGTERM", async () => {
  await metricsis.shutdown();
  process.exit(0);
});

// Something that happened earlier
metricsis.track("invoice_paid", "billing", { invoice: "INV-9" }, { eventTime: new Date(paidAt) });

// A batch job that must know whether the events arrived
try {
  await metricsis.flush();
} catch (error) {
  console.error("not delivered:", error.message);
}
```

## Set it up with an AI assistant

Open your project in your coding assistant, copy this prompt and paste it:

```text
Add Metricsis event tracking to this Node.js project with the npm package @metricsis/node.
Read the guide first: https://metricsis.com/docs/sdk-node/

1. Install the package with the package manager this project already uses. It needs Node.js 20.
2. Create one client in one module and import it where it is needed:
   new Metricsis({ apiKey: process.env.METRICSIS_API_KEY }),
   then metricsis.track(eventType, deviceId, payload).
3. Call await metricsis.shutdown() where the process stops (SIGTERM, the end of a script).
4. Suggest 3 to 5 events that matter in this project. Wait for my answer, then add them.
5. Send one test event and tell me how to find it on the Events page of the console.

Rules:
- Never write the API key into code, a commit, a log or a URL. Read it from the
  METRICSIS_API_KEY environment variable and tell me where to set it.
- Event types use only A-Z a-z 0-9 _ . - (for example order_placed), at most 100 characters.
- The payload is one JSON object. Do not use the keys _seq and _boot_id, and do not put
  passwords or card data in it.
- track() does not wait for the network and does not throw. Do not add your own retry or queue.
- Use only the functions in the guide. If something is missing there, ask me, do not guess.
```

## What it does

- `track(eventType, deviceId, payload?, { eventTime? })` puts the event in a buffer and
  returns at once. It never throws and never waits for the network. It returns the event's
  id, or `null` when the event was not accepted (malformed, or the client is shut down).
- A timer sends the buffer as a batch when it holds 20 events or 10 seconds have passed
  (`flushSize`, `flushInterval`). The timer does not keep your process alive.
- `await flush()` sends everything now and waits. It rejects with `MetricsisAuthError`,
  `MetricsisPlanLimitError` or `MetricsisRetryableError` when it cannot deliver, after
  putting the events back in the buffer, so a batch job can fail loudly while a service
  logs and carries on.
- `await shutdown()` stops the timer and makes one last bounded attempt (5 seconds by
  default). Events that have no answer by then, the batch being sent included, go to the
  spill file; without one they are counted in `stats().droppedOnClose` and a warning is
  logged. A batch the platform did receive is answered as a duplicate when it is sent again.
  The same drain runs when the event loop empties (`beforeExit`), so a script
  that simply ends still delivers. `process.exit()` skips `beforeExit`: call
  `await shutdown()` first.
- The API key identifies the project. There is no project option anywhere.

## The API key

Use one key per system and keep it out of source control (read it from the environment or
a secrets store). The SDK keeps it in a private field, so it does not show in
`console.log(client)`, `JSON.stringify(client)`, a stack trace or an error tracker's
variable dump. It sends the key only in the `X-API-Key` header, never in a URL, a log line
or an error text, and never follows a redirect with it.

The key must look like `mts_k_` followed by 32 lowercase hex characters, and the endpoint
must be `https://`. Plain `http://` is refused unless you pass `allowInsecureHttp: true`,
which logs a warning every time a client is built. Certificates are always verified, even
with `NODE_TLS_REJECT_UNAUTHORIZED=0`, and TLS 1.2 is the lowest version used. For a private
certificate authority, set `NODE_EXTRA_CA_CERTS`. Unknown options are refused, so a misspelled setting
cannot be ignored silently.

## Options

| Option | Default | Meaning |
|---|---|---|
| `apiKey` | required | The project's ingest key |
| `endpoint` | `https://api.metricsis.com` | Base URL, no query or credentials |
| `deviceId` | `metricsis-node` | Device id of the one `sdk_session_start` event |
| `flushSize` | 20 | Events that trigger a flush (1 to 1000) |
| `flushInterval` | 10000 | Milliseconds between flushes |
| `maxRetries` | 3 | Retries of a failed request (backoff 1, 2, 4 s, with jitter) |
| `requestTimeout` | 10000 | Milliseconds for one request, plus the body's size at 8 KiB/s (at most 10 minutes more) |
| `shutdownTimeout` | 5000 | Milliseconds `shutdown()` and the exit drain may take |
| `maxBufferEvents` | 10000 | Events held in memory; the oldest are dropped past it |
| `maxBufferBytes` | 33554432 | The same, in bytes |
| `sessionStartEvent` | `true` | Send one `sdk_session_start` event per client (it counts toward the monthly events) |
| `background` | `true` | Flush from a timer; `false` means only `flush()` sends |
| `persistence` | on | The spill file (below); `false` keeps events in memory only |
| `onEventRejected` | none | `(event, error) => void`, for an event dropped for good |
| `logger` | `console` | `{ debug, info, warn, error }`; `null` is silent |
| `allowInsecureHttp` | `false` | Allow `http://` (the key then travels unencrypted) |
| `unitCreationNotice` | `true` | Log a line when an event of yours created a unit (below); `false` turns it off |

## Delivery

Every event gets an id (a ULID) when you call `track()`, and the same id is sent on every
retry. The platform remembers ids for 24 hours, so a retry after a lost answer is stored
once. An event replayed after more than 24 hours, for example from a spill file that sat
for a day, can be stored a second time. Treat delivery as at-least-once outside that
window.

Retries happen only for network failures, 408, 5xx, 429 (which waits for `Retry-After`
instead) and answers that did not come from the platform (below). A 202 can still carry rejected events: the SDK reads the per-event result, drops
the ones the platform refused for good and puts back only the ones it said to retry.

| Answer | What the SDK does | `state` |
|---|---|---|
| 202 | Delivered, except the indices the body lists | `running` |
| 400 | Drops the events, calls `onEventRejected` with the field names | `running` |
| 401, 403 (key or scope) | Stops flushing, keeps buffering, reports once | `halted` |
| 402, or a suspended account | Stops flushing, reports once, probes again after an hour | `paused_plan` |
| 413 | Splits the batch; a single event that is too large is dropped | `running` |
| 429 | Waits `Retry-After`, drops nothing | `paused_rate` |
| 5xx, network down | Keeps the events, retries with backoff and jitter | `running` |
| 3xx or 4xx without an error code | Keeps the events, retries; a redirect is never followed | `running` |

Every refusal from the platform carries an `error.code`. A redirect or a 4xx without one was
written by something in between (a proxy, a firewall, a Wi-Fi login page), so it decides
nothing about your events or your key, and the events are sent again later. The exceptions are
402, 408, 413 and 429, which mean the same without a code. If `lastError.code` stays at a value
such as `HTTP_404` or `HTTP_301`, check `endpoint` and what sits between you and the platform.

`client.state` and `client.lastError` (`code`, `message`, `status`, `requestId`) expose the
same to your code, and `client.stats()` returns counters (tracked, delivered, duplicates,
rejected, dropped on overflow, retries, buffered, spill file) and the clock source.

## Diagnostics

The client is an `EventEmitter`:

```js
metricsis.on("error", (error) => console.error(error.code, error.requestId)); // needs a person
metricsis.on("usageWarning", (text) => console.warn(text)); // from 80 percent of the quota
metricsis.on("stateChange", ({ from, to, error }) => {});
```

`error` is emitted once per state and code when the key is refused, the plan or the
account paused ingestion, or the device clock was refused. An `error` event with no
listener never throws (Node's usual rule would crash the process); the SDK logs it
instead. A listener, hook or logger that throws is ignored.

## Offline: the spill file

When a flush cannot deliver (the network is down, the plan paused ingestion, the key was
refused), the events still in the buffer are written to `.metricsis/queue-<16 hex>.ndjson`
under the working directory, one JSON line per event. A client that starts later replays the file
first, with the original ids and times, so a cron job that ran while the API was
unreachable still delivers on its next run. The file is removed once its events are
delivered. It is never written by a flush that delivers.

- Settings: `persistence: { path, maxBytes }` (10 MB by default; an event larger than
  the cap on its own is left out, then the oldest events, and `stats().droppedSpillCap`
  counts them). `persistence: false`
  turns the file off.
- The file belongs to the API key that wrote it. Its first line is a mark (a hash of the
  key, not the key), and the default name differs per key, so two keys in one folder keep
  two files. A client whose key does not match the mark on its path, or that finds a file
  with no mark (one written by an earlier build of this SDK), does not replay it
  and does not write over it: it warns once, counts it in `stats().spillErrors`, and keeps
  its own undelivered events in memory only. The same holds when another key writes the
  path while this client runs: it is checked before every write and removal. Give each
  key its own `persistence.path`; an unmarked file on an explicit path keeps the file off
  for every client on that path until it is removed.
  An old `.metricsis/queue.ndjson` is named in a warning and never read, because which
  key wrote it cannot be proved.
- It holds event data, never the API key. It is created with owner-only permissions, and a
  file that is not yours, that others can write or that is a symbolic link is not read.
  Lines that are not valid events (a torn last line after a power cut, a corrupt line) are
  skipped and counted in `stats().replaySkipped`.
- Use one file per process. Two processes sharing a path would overwrite each other's
  snapshots.
- A hard crash loses what was only in memory. The file is written when a flush fails and
  at `shutdown()`, not on every `track()`.

## Free plan

Sending over HTTP works on the free plan: 60 requests a minute and 1,000 events a month.
Batching is how a free tenant sends more than one event a second, since a batch counts as
one request. When the monthly quota is used up the platform answers 402; the client
pauses, `usageWarning` has already been emitted from 80 percent, and the message names the
limit. MQTT is a separate transport (not in this SDK) and is not part of the free plan.

## Structure is kept

Payloads are sent exactly as given (nested objects stay nested). A payload must be a plain
object (and still be one after its own `toJSON`, if it has one); NaN, Infinity, Map, Set and BigInt values are refused rather than turned into
something else, and the keys `_seq` and `_boot_id` belong to the SDK. The SDK adds `_seq`
(a per-client counter) and `_boot_id` (random per client) to each payload, and one
`sdk_session_start` event per client carrying the SDK name and version and the Node.js
version. It is an event like any other: it counts toward the plan's monthly events (one per
client, so a process restarted or a client built every few minutes spends a share of a free
plan's 1,000). Pass `sessionStartEvent: false` to turn that event off. `eventTime` (a `Date`) is
stamped when you call `track()` and keeps its value through retries and the spill file.

## Clock

Event times are stamped from the device clock, and the SDK corrects them by the device's
skew from the platform's. It learns the skew in two ways.

The clock check is one `GET /v1/time` (public: it carries no API key), made inside the first
flush that has events to send, before anything is sent, and again every six hours. The skew
is the platform's `unix_ms` minus the middle of the device's own send and receive times, so
it works however far off the clock is. The answer is used only when it is well formed and the
round trip took at most 30 seconds. When the skew is more than 5 minutes the SDK writes one
warning to its log per check: how far the device is behind or ahead of the platform's clock,
and, when the amount is a whole number of hours, that the time zone may be wrong. The warning
says that event times are corrected by that amount. If the skew is under 30 seconds nothing is
changed. The warning carries no URL, key or text from the server.

The fallback is the first single-event send. The platform corrects a single event's time
when the request carries `X-Client-Time`, but not a batch's, so when the check got no answer
(an old platform without the endpoint, a 404 or 429, a network error, an unreadable answer)
the SDK sends its first event on its own, learns the offset from the answer and applies it to
every later event time (re-measured at most once an hour). An offset of more than 24 hours is
not taken from that answer, which is why the check comes first. After a good check no
single-event probe is sent. After a failed check the next one is tried five minutes later.

Nothing is blocked: the check is made once, never retried inside a flush, never pauses or
halts the client and never holds events back. A custom `transport` without a `get` method
skips the check silently, and the fallback applies as before. Until a measurement succeeds
the device clock is the only reference; `stats().clockSource` is `device` before a
measurement and `server` after one.

## Unit creation notice

When an event you send names a unit that does not exist yet (its identifier is new), the
platform creates the unit a moment later, after it has already answered `202`. The `202`
cannot tell you, so a mistyped identifier would pass unnoticed. The SDK asks the platform
about it and writes one line at info level for each unit that was created:

```
metricsis: You sent LOT-77. It did not exist, so it was created (event_id=01JD0000000000000000000001)
```

This costs one extra `GET /v1/key/unit-creations` per flush window at most: each event is
asked about once, about 15 seconds after it was accepted, with at least 10 seconds between
requests and at most 100 events in one request. The API key travels in the `X-API-Key`
header only. A unit is announced once. If a request fails nothing is logged and nothing is
retried, and sending is never affected. If the platform answers 401, 403, 404 or 405 the SDK
stops asking for the rest of the process. Nothing is asked after `shutdown()`, and a custom
`transport` without a `get` method skips the notice.

The default logger prints only warnings and errors, so pass a `logger` with an `info`
method to see the line. To turn the notice off completely, pass `unitCreationNotice: false`:
no such request is made. `logger: null` also asks nothing, because nobody could read the line.

## Help

Open an [issue](https://github.com/metricsis/metricsis-sdk/issues) or write to
hello@metricsis.com. Never put an API key in an issue.
