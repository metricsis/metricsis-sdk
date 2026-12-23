# Metricsis JavaScript SDK (browser)

Send events to a Metricsis project from a web page. Under 12 KB gzip, no dependencies, ES
modules and CommonJS, with types. It needs `fetch`, so it also runs in Node 18 and later, but
a server should use `@metricsis/node` (it has a spill file and drains when the process
ends).

```js
import { Metricsis } from "@metricsis/sdk";

const metricsis = new Metricsis({ apiKey: "mts_k_..." }); // a project's ingest key
metricsis.track("page_view", "web-app", { page: location.pathname });
```

```
npm install @metricsis/sdk
```

Without a bundler, serve the package's `dist/metricsis.min.mjs` from your own site and load it
with `<script type="module">`. The guide is at https://metricsis.com/docs/sdk-js/.

## The API key in a browser is public

Anything shipped to a browser is public information, and this key is no exception. What
makes that acceptable is what the key can do: it can write events into one project and
nothing else. It cannot read an event, list anything or reach another project. Its abuse is
bounded by your plan's own rate limit and monthly quota, shows in the usage bar, and ends
when you revoke the key in the console (the next flush is refused with 401 and the SDK
stops).

- Use **one key per surface**. Never put into a page a key that a server also uses, because a
  key you rotate for one must not take down the other.
- Rotate the key if you see abuse.
- Nobody should be able to read the key out of your build and use it for something else
  than writing events; that is the only thing it permits.

The SDK keeps the key in a private field, so it is not in `console.log(client)`,
`JSON.stringify(client)`, an error, a log line, the stored queue or a URL. It sends it only in
the `X-API-Key` header, sends no cookies and no referrer with it, and follows no redirect with
it.

### Allowed origins (CORS)

A browser only lets a page read the platform's answer when the platform allows the page's
origin. The platform's allowed origins are a deployment setting (`cors.allowed_origins`,
`MTS_CORS_ALLOWED_ORIGINS`). A page on an origin that is not in that list can not read any
answer: every send fails as "The request failed (network, CORS or certificate)" and the SDK
keeps the events. Since 2026-11-20 each API key has its own list of allowed origins (the
console's API keys screen, or `PUT /v1/tenants/me/apikeys/{id}/allowed_origins`): put your
site's origin on the key it uses, for example `https://shop.example.com`. A page on an
origin the key does not list is refused with 403 `AUTH_ORIGIN_NOT_ALLOWED`, which the SDK
reports as a refused send. A key with no list works only from the platform's own setting.

## What it does

- `track(eventType, deviceId, payload?, { eventTime? })` puts the event in a buffer and
  returns its id at once. It never throws and never waits for the network. It returns `null`
  when the event was not accepted (malformed, the visitor opted out, or the client is shut
  down).
- A timer sends the buffer as a batch when it holds 20 events or 10 seconds have passed
  (`flushSize`, `flushInterval`).
- `await flush()` sends everything now and waits. It rejects with `MetricsisAuthError`,
  `MetricsisPlanLimitError` or `MetricsisRetryableError` when it cannot, after putting the
  events back in the buffer. If you do not await it, add `.catch(() => {})`.
- `await shutdown()` stops the timer and makes a last, bounded attempt (5 seconds). It never
  rejects. Events that have no answer by then, the batch being sent included, go to the stored
  queue; without one they are counted in `stats().dropped` and a warning is logged.
- The API key identifies the project. There is no project option anywhere.

## When the page is hidden or closed

When the tab is hidden (`visibilitychange`) or the page is unloading (`pagehide`) the SDK does
two things at once:

1. it writes the events that have no answer yet to `localStorage`, synchronously, because
   that is the one write a closing page is sure to finish;
2. it sends the buffer with `fetch(..., { keepalive: true })`, which the browser completes
   after the page is gone. `sendBeacon` is not used: it cannot set the `X-API-Key` header.

If the page lives on (a tab switch), the answer arrives and the stored copy is removed. If it
does not, the next page load finds the stored copy and sends it again; the platform answers a
repeat as a duplicate, because the ids are the same. Browsers allow 64 KiB of keepalive
bodies at a time, so the last send is at most 60,000 bytes and the rest travels from the
stored copy on the next page.

## Offline: the stored queue

When a flush cannot deliver (offline, the plan paused ingestion, the key was refused), the
events still in the buffer are kept in `localStorage` under one key per API key
(`metricsis:queue:v1:<8 hex>`, derived from the key by a hash, never the key). The next page
of the same origin loads them first, with their original ids and times.

- At most 200 events and 256 KB by default (`persistence: { maxEvents, maxBytes }`); the
  oldest are left out first and the SDK says so. `persistence: false` turns the queue off.
- It holds event data and never the API key. Storage that is missing, blocked or full never
  stops the page: the events stay in memory and the SDK logs a warning.
- Several tabs share the queue. A tab removes only the events it stored or loaded itself, so
  one tab does not wipe another's. Two tabs that load the same events both send them, and the
  platform answers the second as a duplicate. Reads and writes are not locked across tabs, so
  two tabs failing at the very same moment can overwrite each other's share.
- Anything on your origin that can write to `localStorage` can put events into the queue. The
  SDK reads the value as untrusted: every entry is checked like a `track()` call, and anything
  else is skipped.

## Opting out (GDPR)

```js
metricsis.optOut(); // stops tracking for this visitor, forgets what was waiting
metricsis.optIn(); // starts again
metricsis.optedOut; // true or false
```

`optOut()` makes `track()` return `null`, empties the buffer, removes the stored queue and
writes the choice to `localStorage` (`metricsis:opt-out`), so it survives a reload and reaches
the other open tabs of your site at once. Nothing is sent after it: a batch waiting for a retry
is dropped and a request on its way is aborted, though the platform may already have received
it. If storage is unavailable the choice lasts until the page is
closed, and the SDK logs that.

## Options

| Option | Default | Meaning |
|---|---|---|
| `apiKey` | required | The project's ingest key |
| `endpoint` | `https://api.metricsis.com` | Base URL, no query or credentials |
| `flushSize` | 20 | Events that trigger a flush (1 to 1000) |
| `flushInterval` | 10000 | Milliseconds between flushes |
| `sessionStartEvent` | `true` | Send one `sdk_session_start` event per client (it counts toward the monthly events) |
| `background` | `true` | Flush from a timer; `false` means only `flush()` sends |
| `persistence` | on | The stored queue (above); `false` keeps events in memory only |
| `onEventRejected` | none | `(event, error) => void`, for an event dropped for good |
| `onError` | none | `(error) => void`, once per state that needs a person |
| `onUsageWarning` | none | `(text) => void`, from 80 percent of the monthly quota |
| `logger` | `console` | `{ warn, error }`; `null` is silent |
| `allowInsecureHttp` | `false` | Allow `http://` (local development; the key then travels unencrypted) |

The endpoint must be `https://`. Unknown options are refused, so a misspelled setting cannot
be ignored silently. A callback or logger that throws is ignored.

## Delivery

Every event gets an id (a ULID) when you call `track()`, and the same id is sent on every
retry. The platform remembers ids for 24 hours, so a retry after a lost answer is stored once.
An event replayed after more than 24 hours, for example from a queue that sat in
`localStorage` for a day, can be stored a second time. Treat delivery as at-least-once outside
that window.

Retries (1, 2 and 4 seconds, each with jitter) happen only for network failures, 408, 5xx,
429 (which waits for `Retry-After` instead) and answers that did not come from the platform
(below). A 202 can still carry rejected events: the SDK
reads the per-event result, drops the ones the platform refused for good and puts back only the
ones it said to retry.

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
written by something in between (a proxy, a firewall, a Wi-Fi login page), so it decides nothing
about your events or your key, and the events are sent again later. The exceptions are 402, 408,
413 and 429, which mean the same without a code. If `lastError.code` stays at a value such as
`HTTP_404` or `HTTP_302`, check `endpoint` and what sits between the page and the platform.

`client.state` and `client.lastError` (`code`, `message`, `status`, `requestId`) expose the same
to your code. `client.stats()` returns counters and the clock source.

## Free plan

Sending over HTTP works on the free plan: 60 requests a minute and 1,000 events a month.
Batching is how a free tenant sends more than one event a second, since a batch counts as one
request. When the monthly quota is used up the platform answers 402; the client pauses,
`onUsageWarning` has already been called from 80 percent, and the message names the limit.
MQTT is a separate transport (not in this SDK) and is not part of the free plan.

## Structure is kept

Payloads are sent exactly as given (nested objects stay nested). A payload must be a plain
object (and still be one after its own `toJSON`, if it has one); NaN, Infinity, Map, Set and BigInt values are refused rather than turned into something
else, and the keys `_seq` and `_boot_id` belong to the SDK. The SDK adds `_seq` (a per-client
counter) and `_boot_id` (random per page load) to each payload, and one `sdk_session_start`
event per client carrying the SDK name and version. It carries no user agent, address or URL:
what you put in a payload is what the platform gets. It is an event like any other: it counts
toward the plan's monthly events, once per client, which on a website means once per page load
(a free plan's 1,000 a month go quickly on a site with traffic). Pass `sessionStartEvent: false`
to turn that event off. `eventTime` (a `Date`) is stamped when you
call `track()` and keeps its value through retries and the stored queue.

## Clock

Event times are stamped from the device clock, and browsers with a wrong clock exist. The SDK
corrects them by the device's skew from the platform's, which it learns in two ways, as the Node
and Python SDKs do.

The clock check is one `GET /v1/time` (public: it carries no API key and no cookie, and only an
`Accept` header, so a browser sends it without a CORS preflight), made inside the first flush
that has events to send, before anything is sent, and again every six hours. The skew is the
platform's `unix_ms` minus the middle of the device's own send and receive times, so it works
however far off the clock is. The answer is used only when it is well formed and the round trip
took at most 30 seconds. When the skew is more than 5 minutes the SDK writes one warning to its
logger per check: how far the device is behind or ahead of the platform's clock, and, when the
amount is a whole number of hours, that the time zone may be wrong. The warning says that event
times are corrected by that amount. If the skew is under 30 seconds nothing is changed. The
warning carries no URL, key or text from the server. A page that is being hidden or closed does
not start a check: its last events go at once.

The fallback is the first single-event send. The platform corrects a single event's time when the
request carries `X-Client-Time`, but not a batch's, so when the check got no answer (an old
platform without the endpoint, a 404 or 429, a network or CORS error, an unreadable answer) the
SDK sends its first event on its own (unless the page is already closing), learns the offset from
the answer and applies it to every later event time (re-measured at most once an hour). An
offset of more than 24 hours is not taken from that answer, which is why the check comes first.
After a good check no single-event probe is sent. After a failed check the next one is tried five
minutes later.

Nothing is blocked: the check is made once, never retried inside a flush, never pauses or halts
the client and never holds events back. A custom `transport` without a `get` method skips the
check silently, and the fallback applies as before. Until a measurement succeeds the device clock
is the only reference; `stats().clockSource` is `device` before a measurement and `server` after
one. A page on an origin the platform does not list in its CORS settings gets no answer from the
check either, as from any other request.

## Tests

```
cd js
npm install
npm test
```

The files in `contract/` are the behaviour shared by every Metricsis SDK; the tests read them,
so a change there breaks this SDK's build.
