# Metricsis for Raspberry Pi

Send events from a Raspberry Pi, or any Linux device that runs Python 3.9 or
later, to a Metricsis project. It is the [Python SDK](https://pypi.org/project/metricsis/) plus
what a device that runs unattended needs:

- a **disk queue**, so an hour without network or a night without power does
  not lose what was measured, and every event still carries the time it
  happened;
- **MQTT** as an optional transport, next to HTTPS;
- a **clock check**, because a Pi has no battery backed clock: after a power
  cut without network it believes it is the time it was switched off;
- a **systemd unit** that starts the agent at boot, restarts it after a crash
  and sends what is left when it stops.

```python
from metricsis_pi import DeviceClient

client = DeviceClient(api_key="mts_k_...", queue_dir="/var/lib/metricsis-agent/queue")
client.track("temp_reading", {"temp_c": 21.4, "probe": {"id": "t1"}})
client.close()  # sends what is buffered; what it cannot send waits on disk
```

The guide at https://metricsis.com/docs/raspberry-pi/ walks through the same steps for
a first-time user, and https://metricsis.com/docs/device-recipes/ has snippets for boards without
a library of ours (Pico W, ESP8266, Arduino with an Ethernet shield, Node-RED,
an MQTT gateway).

## Install

On Raspberry Pi OS (Bookworm or later), in a virtual environment:

```sh
python3 -m venv ~/metricsis
~/metricsis/bin/pip install metricsis-raspberrypi          # HTTPS only, no dependencies
~/metricsis/bin/pip install "metricsis-raspberrypi[mqtt]"  # adds paho-mqtt for MQTT
```

The examples below are in the `raspberrypi/examples` folder of
https://github.com/metricsis/metricsis-sdk.

## Quick start (every plan, the free plan included)

1. In the console, open **Settings > API Keys** and create a key for the
   project. It is shown once.
2. Put it in the environment and run the first example, which sends the Pi's
   CPU temperature every 10 seconds over HTTPS:

   ```sh
   export METRICSIS_API_KEY=mts_k_...
   python3 examples/http_basic.py
   ```

   It prints `tracked reading 1, state running` and so on. The events appear
   in the console's event list within a few seconds.
3. Stop it with Ctrl+C. It prints how many readings were delivered and how many
   are queued for the next start.

The free plan allows 60 requests a minute and 1,000 events a month. The client
sends events in batches (one request for up to 100 events), so the rate is not
a problem; the monthly count is: one reading every 10 seconds uses it in under
three hours. When the month's events are used up the platform answers 402, the
client's state becomes `paused_plan`, it logs the platform's message once and
tries again an hour later.

## Set it up with an AI assistant

Open your project in your coding assistant on the Pi, or on the computer you write its code on, copy this prompt and paste it:

```text
Send readings from this Raspberry Pi to Metricsis with the PyPI package metricsis-raspberrypi.
Read the guide first: https://metricsis.com/docs/raspberry-pi/

1. Create a virtual environment and install the package in it.
2. Ask me which sensor I use and how it is connected, and how often to read it.
3. Write one script with one client:
   DeviceClient(api_key=os.environ["METRICSIS_API_KEY"], queue_dir=...),
   then client.track(event_type, {...}) for each reading, and client.close() when it stops.
   queue_dir must be a directory of its own that only this user can write to.
4. Send one test event and tell me how to find it on the Events page of the console.
5. When it works, set it up as a systemd service, with the key in an environment file that only
   root can read, as the guide shows.

Rules:
- Never write the API key into code, a commit, a log or a URL. Read it from the
  METRICSIS_API_KEY environment variable and tell me where to set it.
- Event types use only A-Z a-z 0-9 _ . - (for example order_placed), at most 100 characters.
- The payload is one JSON object. Do not use the keys _seq and _boot_id, and do not put
  passwords or card data in it.
- track() does not wait for the network and does not throw. Do not add your own retry or queue.
- Use only the functions in the guide. If something is missing there, ask me, do not guess.
```

## The first three problems

| What you see | Why | What to do |
|---|---|---|
| `Configuration problem: api_key must look like mts_k_ ...` | The key was not copied whole, or the variable is empty | Copy the key again from the console (32 characters after `mts_k_`) |
| State `halted`, `AUTH_INVALID_API_KEY` in the log | The key was revoked, has expired or belongs to nothing | Create a new key and restart with it, passing the old key once as `previous_api_key` (see "Changing the key"); the old key's queued events are then sent with the new one |
| `this device's clock (or its time zone) is ... behind or ahead of the platform's` | No network time yet (no battery backed clock), or a wrong time zone when the amount is close to whole hours | Nothing for the events, they are corrected; fix the clock with `timedatectl status` and a reachable NTP server. The line repeats at each check (every 6 hours) while the clock stays more than 5 minutes off |

## How it behaves

- `track()` validates the event and puts it in memory. It never raises and
  never waits for the network. It returns the event's id, or `None` when the
  event was refused (a malformed type, a payload that is not a JSON object).
- A background thread sends a batch every 10 seconds (`flush_interval`) or
  as soon as 20 events (`flush_size`) are waiting.
- When a send fails (no network, the API answers 5xx or 429, the broker is
  down), the batch is **written to the disk queue** and the next attempt waits
  1, 2, 4 seconds and so on up to a minute, each wait drawn between half and one
  and a half times that step, so a site full of devices coming back from a
  power cut does not knock all at once. The disk queue is sent first, oldest
  event first, as soon as the link is back.
- A batch request waits twice `request_timeout` (20 seconds by default) plus
  the time its body takes at 8 KiB/s, at most 10 minutes more, so a large
  queue replay on a slow line arrives instead of being cut and sent again
  from the start.
- `close()` (and SIGTERM through the systemd unit) makes one bounded attempt
  to send, 5 seconds by default, and writes the rest to the disk queue. The
  next start sends it first.
- Events keep the time they were tracked. The platform accepts event times up
  to 365 days old, so a queue sent after a long outage lands on the right
  timeline.
- The payload is sent as you give it, nested objects included; it is never
  flattened. Every event also carries `_seq` (a counter per process) and
  `_boot_id` (random per process), so a gap or a restart is visible in the
  data. One `sdk_session_start` event per process describes the SDK, the
  Python version and the board. It is an event like any other: it counts
  toward the plan's monthly events (one per start, so a service restarted
  every few minutes spends a share of a free plan's 1,000), and its
  `device_id` is the client's, by default the host name (`platform.node()`).
  `session_start_event=False` turns it off.
- HTTPS certificates are checked against the system's trust store. For a
  server whose certificate comes from a private certificate authority, pass
  that authority's PEM file as `ca_bundle="/etc/metricsis/server-ca.pem"`; it
  replaces the system store for this client and turns no check off (it is
  refused with an `http://` endpoint or your own `http_poster`). A failed
  handshake is logged with its reason: the certificate and OpenSSL's words
  for it (`certificate has expired`, `unable to get local issuer
  certificate`), a certificate that does not name the endpoint's host, or the
  protocol (a port that does not speak TLS). The MQTT broker has its own
  `ca_certs=` and `ssl_context=` (below).

`client.state` is `running`, `paused_rate` (429), `paused_plan` (402, or a
suspended account), `halted` (the key was refused) or `closed`.
`client.last_error` has the code, the message and the `request_id` support
needs. A redirect or a 4xx answer without an `error.code` was not written by
the platform but by something in between (a proxy, a firewall, a Wi-Fi login
page): the events are kept and retried, the state stays `running`, no redirect
is followed, and `last_error.code` is `HTTP_` and the status, for example
`HTTP_302`. If it stays there, check the network and `endpoint`.
`client.stats()` returns counters for a health check: `delivered`,
`rejected`, `queued` (on disk), `buffered` (in memory), `spilled`, `replayed`,
`dropped_overflow`, `dropped_oversize`, `corrupt_skipped`, `clock_offset_ms`.

`flush(timeout=)` and `close()` (5 seconds unless `close_timeout` says
otherwise) are bounded: when the time is up they do not wait for a request under
way. `close()` then writes every event that has no confirmation yet to the disk
queue, the ones in that request included, and the next start sends them; the
platform drops the ones it already has by their ids. Only the host name lookup
is outside this limit: the operating system has its own for that.

### The disk queue

`queue_dir` names a directory the client owns (one process per directory; a
second one is refused). Each API key has its own two files in it:
`events-<tag>.ndjson`, one event per line, and `events-<tag>.pos`, how far it
has been sent. `<tag>` is 16 hex characters derived from the key by a one-way
hash, so the key cannot be read back from the name. Both files are written with
`fsync`, so:

- a power cut loses at most the batch being written at that moment, plus what
  was tracked since the last send attempt (at most `flush_interval`, 10
  seconds by default). A line that is cut short or damaged is recognised and
  skipped, and counted in `corrupt_skipped`; the events after it are sent.
- a write that fails (a full or failing card) is undone, logged once a minute at
  most, and its events stay in memory, where the next attempt finds them. Events
  still in memory when the process ends are lost then, and `close()` logs how many.
- the queue keeps at most `queue_max_bytes` (50 MB by default). Past that the
  oldest events are dropped and counted in `dropped_overflow`: for readings
  the newest matter most, and a full SD card stops the whole device.
- an event that on its own is larger than `queue_max_bytes` can never fit, so
  it alone is not written: it is counted in `dropped_oversize`, logged once a
  minute at most, and every other queued event is kept.

The queue's files are `0600`, whatever the umask, and a directory the client
creates is `0700`. The client never changes the permissions of a directory that
was there already. It refuses to start (`MetricsisConfigError`) when the
directory or a file in it belongs to another user, when the directory is
writable by the group or by others (`/tmp` itself included), when a file is a
symbolic link, or when a file is writable by every user: whoever can write the
queue can put events into the project under the device's key. A directory that
others can only read (`0755`) is accepted: they see the file names, not the
events. If the client refuses yours, give the queue a directory of its own or run
`chmod go-w` on it.

After `os.fork()` the disk queue stays with the parent process. A client used in
the child keeps its events in memory only and logs one warning that says so; the
events from before the fork stay with the parent, and an MQTT connection is not
shared (the child opens its own). To keep a child's events on disk, create a
client with its own `queue_dir` there.

A client reads and sends only its own key's files. The files of another key,
and the `events.ndjson` written by SDK versions before this one, are never
read for sending, changed or removed. If one of them still holds undelivered
events, the client logs one warning at start that names the file and its size.
A client started with a new key therefore never sends an earlier key's events
into its project.

#### Changing the key

After a key is revoked or replaced (the client went `halted`, for example),
start the client once with the new key and the old one:

```python
client = DeviceClient(api_key="mts_k_new...", previous_api_key="mts_k_old...",
                      queue_dir="/var/lib/metricsis-agent/queue")
```

At start it moves the old key's undelivered events into the new key's queue,
sends them with the new key and then removes the old key's files. Only you
know that both keys belong to the same project, which is why this never
happens on its own. If the power is cut during the move, some events can be
sent twice but none are lost: the platform drops an event id it has already
received within the last 24 hours. Remove `previous_api_key` afterwards.

#### A queue from an earlier SDK version

An `events.ndjson` without a tag is not sent automatically: nothing in it says
which key wrote it. If the device wrote it with the key it uses now, start the
client once with `adopt_legacy_queue=True` (`METRICSIS_ADOPT_LEGACY_QUEUE=1`
for the agent). Its undelivered events are moved into this key's queue and
sent, the same way as for `previous_api_key`.

The queue is only written when sending fails, never for every event: writing
at sensor rate would wear out the SD card. Without `queue_dir` the client keeps
failed events in memory only and loses them when the process stops.

### The clock

Before the first send the client asks `GET /v1/time` how far the Pi's clock is
from the server's (no key and no custom header, one try, no event spent), and
again every 6 hours. The difference is the server's time minus the middle of the
Pi's own send and receive times, so it is right however far off the clock is,
days included. From 30 seconds the client corrects every event time it sends,
over HTTPS and MQTT alike, because the platform does not correct batches or MQTT
messages itself. From 5 minutes it also logs one warning per check, naming the
direction ("behind" or "ahead of the platform's") and the amount, and "or its
time zone" when the amount is close to a whole number of hours. An answer that
cannot be trusted (a 404 from an older platform, a 429, no network, a round trip
over 30 seconds, a body without a sane `unix_ms`) is no answer: nothing is logged,
nothing is held back, and the client asks again after 5 minutes.

### The unit creation notice

When you send an event whose identifier names no unit yet (a flow with
`auto_create_units`), the platform creates the unit a moment later, after it has
answered 202. Over HTTPS the client asks about it once and logs one line per unit
it finds, at INFO level on the `metricsis` logger (set it to INFO, or pass a
`logger`, or the line is hidden):

```
metricsis: You sent LOT-77. It did not exist, so it was created (event_id=01JD...)
```

The identifier is your own text, cleaned (control characters become spaces) and cut
to 100 characters. Each unit is announced once. This costs one extra
`GET /v1/key/unit-creations` per flush window at most: about 15 seconds after the
platform accepted events (an event replayed from the disk queue counts when it is
delivered), at least 10 seconds after the last such request, up to 100 event ids
each. The API key travels in the `X-API-Key` header only. The request is tried once,
never delays or holds back events and never raises. A refused key (401, 403) or a
platform without the route (404, 405) stops it for good; any other failure is
ignored for that round. Nothing is asked after `close()`. Over MQTT nothing is asked,
because a broker's acknowledgement is not the platform's acceptance.

To turn it off completely: `DeviceClient(api_key=KEY, unit_creation_notice=False)`.

## Delivery: at least once

Over HTTPS every event carries an id minted when it is tracked, and the same
id is sent on every retry. The platform remembers ids for 24 hours, so an
event retried within that window is stored once. An event replayed from the
disk queue more than 24 hours later, after an answer that was lost, can be
stored a second time.

Over MQTT every message carries the event's id as well, and the platform
remembers it together with the ids sent over HTTPS. An event whose
confirmation was lost on the way back is sent again with that id, also after a
reconnect or a restart, and a resend within the platform's window (24 hours by
default) is stored once. One resent later can be stored a second time. Treat
delivery as **at-least-once**.

## MQTT (trial, premium_monthly, premium_yearly and enterprise plans)

The free plan does not include MQTT. Use HTTPS there.

```python
from metricsis_pi import DeviceClient, MQTTTransport

transport = MQTTTransport("mqtt.metricsis.com", tenant_id=42,
                          project_id="0b9c8f4e-3c1d-4a5e-9f00-112233445566",
                          device_id="packing-lane-1")       # TLS on port 8883
client = DeviceClient("mts_k_...", transport=transport, queue_dir="queue")
```

- The topic is `metricsis/{tenant_id}/{project_id}/{device_id}/events`. The
  tenant id is the number in **Settings > Organization**, the project id the
  project's UUID. Their form is checked when the transport is created (a
  tenant id that is not a whole number, a project id that is not a UUID).
  Whether they are the API key's own is known only to the broker, which
  accepts the connection and then closes it on the first publish. After three
  connections in a row closed that way with nothing confirmed, the client
  logs one error naming the topic and reports `SDK_MQTT_TOPIC_REFUSED` as its
  `last_error` (and in `stats()["mqtt_topic_refusals"]`). It keeps the events
  and keeps trying, with the reconnect backoff below, because a network that
  fails under every publish looks the same and recovers by itself; fix the ids
  and restart it.
- The MQTT username is the device id and the password is the project's API
  key, the same key as for HTTPS. A key the platform does not know is refused
  when the client connects; the client's state becomes `halted` and it stops
  trying until it is restarted with a new key. Events stay queued under the
  refused key; pass it as `previous_api_key` to send them with the new one.
- Messages are published with QoS 1 in the short form
  `{"event_id":"01J...","t":"temp_reading","event_time":"...","d":{...}}`.
  `event_id` is the event's id (a ULID), the same on every resend.
- A message larger than the broker's packet limit can never be delivered (the
  broker closes the connection on it). The client measures each message
  before it publishes it: one over `max_packet_size` (1 MB by default, EMQX's
  default; pass the broker's own value if it was changed) is dropped alone and
  counted as rejected with `SDK_MQTT_MESSAGE_TOO_LARGE`
  (`stats()["mqtt_too_large"]`, the `on_rejected` hook), and the rest of the
  queue goes on. Send events that large over HTTPS. An event queued over HTTPS
  whose device id cannot be part of a topic (it holds a `/`, for example) is
  dropped the same way, with `SDK_MQTT_DEVICE_ID`.
- **The broker's confirmation is not the platform's.** The broker confirms
  every message it receives, and the platform can still drop it afterwards
  without telling the device: on a plan without MQTT, or when the month's
  events are used up. That is why `stats()` reports `handed_to_broker`, and
  why HTTPS stays the default: there a refusal is an answer you can see.
- TLS is on by default and certificates are always verified (`ca_certs=` for
  a broker with its own certificate authority; a file that cannot be read or
  holds no certificate raises `MetricsisConfigError` when the transport is
  created). Plain MQTT on port 1883 sends
  the key unencrypted and needs `tls=False, allow_insecure_mqtt=True`.
- A refused connection is logged with its reason, for a certificate the
  check's own words (`SSLCertVerificationError: Missing Authority Key
  Identifier`, `Hostname mismatch ...`). Python 3.13 and later check
  certificates more strictly (`VERIFY_X509_STRICT`), and some brokers' demo
  certificates fail that. Fix the certificate where you can; otherwise pass a
  context of your own, used exactly as given (and not together with
  `ca_certs=`):

  ```python
  import ssl
  context = ssl.create_default_context(cafile="/etc/metricsis/broker-ca.pem")
  context.verify_flags &= ~ssl.VERIFY_X509_STRICT
  transport = MQTTTransport(broker, tenant_id, project_id, device_id, ssl_context=context)
  ```

  The broker's host name must still match its certificate. Turning
  verification off (`CERT_NONE`) sends the key to whoever answers.
- A dropped connection is reconnected with the same jittered backoff as a
  failed send, up to one minute apart (one and a half with the jitter). A connection counts as working only
  once the broker has confirmed a message, so a broker that takes the
  connection and drops every publish is reconnected with the growing delay
  too, also when the program calls `flush()` often.

The clock check uses HTTPS even when events go over MQTT, so the client
still needs the API's address (`endpoint`).

## Running unattended with systemd

`examples/agent.py` is a small agent that sends the CPU temperature;
`examples/systemd/metricsis-agent.service` runs it as a service:

- starts at boot once the network is up, runs as its own system user, keeps
  its disk queue in `/var/lib/metricsis-agent/queue`;
- restarts after a crash (`Restart=always`), but not after a configuration
  error (exit status 2), which a restart cannot fix;
- on stop, sends what it can for up to 10 seconds, writes the rest to the
  queue, and then makes one more attempt (`ExecStopPost`, `agent.py --drain`);
- logs to the journal: `journalctl -u metricsis-agent -f`.

The install steps are at the top of the unit file. The key goes in
`/etc/metricsis-agent/agent.env` (`examples/systemd/agent.env.example`),
readable by root only. After changing the key, put the old one in
`METRICSIS_PREVIOUS_API_KEY` for one restart so its queued events are sent.

## The API key on a device

The key can only write events into its project: it cannot read anything or
reach another project. Anyone who can open the Pi's SD card can read it, so:
keep it in the environment file (mode 0600), not in code; give each device its
own key where the plan allows, so revoking one stops one device; and revoke a
key from the console as soon as a device is lost. The SDK never writes the key
to a log, an error message or the disk queue.

## Logging

The SDK logs through the `metricsis` logger: one line per problem, never one
per event, never the key, never a payload. A problem that repeats (a failing
send, a full queue) is logged at most once a minute; a refusal (a halted key,
a used up quota) once per state change.

## Help

Open an [issue](https://github.com/metricsis/metricsis-sdk/issues) or write to
hello@metricsis.com. Never put an API key in an issue.
