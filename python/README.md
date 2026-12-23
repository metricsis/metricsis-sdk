# Metricsis for Python

Send events from a script, a service or an ERP integration to [Metricsis](https://metricsis.com).
Python 3.9 or later, no dependencies.

```
pip install metricsis
```

Create an API key in the [console](https://app.metricsis.com) under **Settings > API Keys**. The
[free plan](https://metricsis.com/pricing/) is enough to start.

```python
import os
from metricsis import MetricsisClient

client = MetricsisClient(api_key=os.environ["METRICSIS_API_KEY"])
client.track("order_placed", device_id="erp-system", payload={"order_id": "ORD-123"})
client.close()  # when the program ends: sends what is still waiting
```

Open the **Events** page in the console: the event is there within seconds.

[Guide](https://metricsis.com/docs/sdk-python/) ·
[Source](https://github.com/metricsis/metricsis-sdk/tree/main/python)

## Examples

```python
# Closes by itself at the end of the block
with MetricsisClient(api_key=KEY) as client:
    for order in new_orders:
        client.track("order_placed", device_id="erp-system", payload={"order_id": order.id})

# Something that happened earlier
client.track("invoice_paid", device_id="billing", payload={"invoice": "INV-9"}, event_time=paid_at)

# A batch job that must know whether the events arrived
from metricsis import MetricsisRetryableError

try:
    client.flush()
except MetricsisRetryableError as error:
    print("not delivered:", error)
```

## Set it up with an AI assistant

Open your project in your coding assistant, copy this prompt and paste it:

```text
Add Metricsis event tracking to this Python project with the PyPI package metricsis.
Read the guide first: https://metricsis.com/docs/sdk-python/

1. Install the package the way this project manages its dependencies. It needs Python 3.9.
2. Create one client for the whole application:
   MetricsisClient(api_key=os.environ["METRICSIS_API_KEY"]),
   then client.track(event_type, device_id=..., payload={...}).
3. Call client.close() where the application stops, or use the client in a with block.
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

- `track()` puts the event in a buffer and returns at once. It never raises and never
  waits for the network. It returns the event's id, or `None` when the event was not
  accepted (malformed, or the client is closed).
- A background thread sends the buffer as a batch when it holds 20 events or 10 seconds
  have passed. Both are settings (`flush_size`, `flush_interval`).
- `flush()` sends everything now and waits. It raises `MetricsisAuthError`,
  `MetricsisPlanLimitError` or `MetricsisRetryableError` when it cannot deliver, after
  putting the events back in the buffer, so a batch job can fail loudly while a daemon
  logs and carries on.
- `close()` stops the thread and makes one last bounded attempt (5 seconds by default).
  The same drain runs at interpreter exit. `with MetricsisClient(...) as client:` closes
  for you.
- The API key identifies the project. There is no project argument anywhere.

## The API key

Use one key per system and keep it out of source control (read it from the environment or
a secrets store). The SDK holds it in a wrapper that prints as `***`, sends it only in the
`X-API-Key` header, never in a URL, a log line or an error text, and never follows a
redirect with it.

The key must look like `mts_k_` followed by 32 lowercase hex characters, and the endpoint
must be `https://`. Plain `http://` is refused unless you pass `allow_insecure_http=True`,
which logs a warning every time a client is built. Certificates are always verified.

## TLS

Certificates are checked against the system's trust store by default. A server whose
certificate comes from a private certificate authority (an on-premises install, a test
server) needs that authority's certificate in a PEM file:

```python
client = MetricsisClient(api_key="mts_k_...", endpoint="https://metricsis.plant.local",
                         ca_bundle="/etc/metricsis/plant-ca.pem")
```

`ca_bundle` replaces the system store for this client; it does not turn any check off.
It is refused with an `http://` endpoint or a custom `transport` (it could not apply).
A file that cannot be read or holds no certificate raises `MetricsisConfigError` when the
client is built.

When the handshake fails, `client.last_error.message` (and the warning in the log) says
which check refused it: the certificate (with OpenSSL's reason, for example "certificate
has expired" or "unable to get local issuer certificate"), a certificate that does not
name the endpoint's host, or the protocol (for example an endpoint port that does not
speak TLS). The text never holds the key, the host name or the server's data.

## Delivery

Every event gets an id (a ULID) when you call `track()`, and the same id is sent on every
retry. The platform remembers ids for 24 hours, so a retry after a lost answer is stored
once. An event replayed after more than 24 hours, for example by a process that was
offline for a day, can be stored a second time. Treat delivery as at-least-once outside
that window.

Retries (3 attempts, 1, 2 and 4 seconds, each drawn uniformly between half and one and a
half times that) happen only for network failures, 408, 5xx, 429 (which waits for
`Retry-After` instead) and answers that did not come from the platform (below). A 202 can still carry rejected events: the SDK reads the
per-event result, drops the ones the platform refused for good and puts back only the ones
it said to retry.

| Answer | What the SDK does | `state` |
|---|---|---|
| 202 | Delivered, except the indices the body lists | `running` |
| 400 | Drops the events, calls `on_rejected` with the field names | `running` |
| 401, 403 (key or scope) | Stops flushing, keeps buffering, reports once | `halted` |
| 402, or a suspended account | Stops flushing, reports once, probes again after an hour | `paused_plan` |
| 413 | Splits the batch; a single event that is too large is dropped | `running` |
| 429 | Waits `Retry-After`, drops nothing | `paused_rate` |
| 5xx, network down | Keeps the events, retries with backoff and jitter | `running` |
| 3xx or 4xx without an error code | Keeps the events, retries; a redirect is never followed | `running` |

Every refusal from the platform carries an `error.code`. A redirect or a 4xx without one was
written by something in between (a proxy, a firewall, a Wi-Fi login page), so it decides
nothing about your events or your key, and the events are sent again later. The exceptions are
402, 408, 413 and 429, which mean the same without a code. If `client.last_error.code` stays
at a value such as `HTTP_404` or `HTTP_302`, check `endpoint` and what sits between this
machine and the platform.

A request waits `request_timeout` (10 seconds by default) plus the time its body takes at
8 KiB/s, at most 10 minutes more. A small batch adds well under a second; a backlog batch of
several MB on a slow line gets the time to arrive, so the platform answers it instead of the
SDK cutting it and sending it again from the start. The time covers the whole request
(connecting, sending and reading the answer), so a server that answers a byte at a time cannot
hold it open. `flush(timeout=)` and `close()` still bound the whole call. Only the host name
lookup is outside these limits: the operating system has its own for that.

`client.state` and `client.last_error` (code, message, status and `request_id`) expose the
same information to your code. `client.stats()` returns counters (tracked, delivered,
duplicates, rejected, dropped on overflow, retries, buffered) and the clock source.

## Processes that fork

A client can be used on both sides of `os.fork()` (a pre-forking web server, for example). The
child starts clean: an empty buffer, its own event ids, its own `_boot_id` and its own
background thread. Events tracked before the fork stay with the parent, which sends them.

If the system refuses to start the background thread (a limit on threads), `track()` still
buffers the event and returns its id, the SDK logs an error, and the next `track()` tries again.
`flush()` and `close()` work without the thread.

## Free plan

Sending over HTTP works on the free plan: 60 requests a minute and 1,000 events a month.
Batching is how a free tenant sends more than one event a second, since a batch counts as
one request. When the monthly quota is used up the platform answers 402; the client
pauses, `on_usage_warning` has already been called from 80 percent, and the message names
the limit. MQTT is a separate transport (not in this SDK) and is not part of the free plan.

## Hooks and logging

```python
def on_rejected(event, info):
    print("dropped", event.event_type, info.code, info.request_id)

client = MetricsisClient(
    api_key=KEY,
    on_rejected=on_rejected,
    on_usage_warning=lambda text: print(text),
)
```

Logging goes to the standard `logging` logger named `metricsis` (a `NullHandler` until you
configure it). There is one line per flush at DEBUG and one per state change at WARNING or
ERROR. There are no per-event lines, and payloads are never logged.

## Structure is kept

Payloads are sent exactly as given (nested objects stay nested). The SDK adds only
`_seq` (a per-client counter) and `_boot_id` (random per client) to each payload, and one
`sdk_session_start` event per client carrying the SDK name and version and the Python
version. It is an event like any other: it counts toward the plan's monthly events (one
per client, so a script that builds a new client every few minutes spends a share of a
free plan's 1,000). Pass `session_start_event=False` to turn that event off. `event_time` is stamped
when you call `track()` and keeps its value through retries; pass your own with
`event_time=`.

## Clock

Event times are stamped from the device clock, and the SDK corrects them. It learns how far
the clock is from the platform's in two ways.

**The clock check.** When a flush first has something to send, and again every 6 hours, the
SDK asks `GET /v1/time` (public: the request carries no API key and no header but `Accept`).
The skew is the platform's `unix_ms` minus the midpoint of the device's own send and receive
times, so it works however far off the clock is, even more than a day. It adds the skew to
every event time it sends (a batch gets no correction from the platform, so this is the only
place it can happen). If the skew is under 30 seconds nothing is changed. If it is more than
5 minutes the SDK logs one warning per check through the `metricsis` logger (or the logger
you pass): which way the clock is off, by how much, and, when the amount is close to a whole
number of hours, that the time zone may be wrong. The warning never includes the URL, the key
or anything the server sent.

**The fallback.** When the check gets no answer (an older platform without `/v1/time`, a rate
limit, no network, an answer the SDK cannot read, a round trip over 30 seconds), the SDK says
nothing, asks again after 5 minutes, and meanwhile uses the older method: it sends its first
event on its own with `X-Client-Time`, learns the offset from the answer and re-measures at
most once an hour. An offset of more than 24 hours is not taken from that answer, which is why
the check comes first. A custom transport without a `get` method
skips the check and always uses the fallback.

The check never raises, is never retried inside a flush, and never pauses, halts or delays
events. Until a measurement succeeds the device clock is the only reference;
`stats()["clock_source"]` is `device` before a measurement and `server` after one.

## Unit creation notice

When you send an event whose identifier names no unit yet, the platform creates the unit
a moment later, after it has already answered 202. The SDK asks about it once and logs
one line per unit it finds, at INFO level on the `metricsis` logger:

```
metricsis: You sent LOT-77. It did not exist, so it was created (event_id=01JD...)
```

The identifier is your own text, cleaned (control characters become spaces) and cut to
100 characters. Each unit is announced once.

This costs one extra `GET /v1/key/unit-creations` per flush window at most: about 15
seconds after events were accepted, at least 10 seconds after the last such request, with
up to 100 event ids each. The API key travels in the `X-API-Key` header only. The request
is tried once, never delays or holds back events, and never raises. If the key is refused
(401, 403) or the server has no such route (404, 405), the SDK stops asking. Any other
failure is ignored for that round. Nothing is asked after `close()`.

To turn it off completely, so that no extra request is made:

```python
client = MetricsisClient(api_key=KEY, unit_creation_notice=False)
```

## Help

Open an [issue](https://github.com/metricsis/metricsis-sdk/issues) or write to
hello@metricsis.com. Never put an API key in an issue.
