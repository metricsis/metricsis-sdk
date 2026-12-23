"""Shared helpers: paths, the contract files and a scripted HTTP poster."""

import json
import os
import sys
import threading
import time
from collections import deque

HERE = os.path.dirname(os.path.abspath(__file__))
SDK_DIR = os.path.normpath(os.path.join(HERE, "..", ".."))
CONTRACT_DIR = os.path.join(SDK_DIR, "contract")
sys.path.insert(0, os.path.join(SDK_DIR, "raspberrypi", "src"))
# The base package, from this repository until both are published.
sys.path.insert(1, os.path.join(SDK_DIR, "python", "src"))

from metricsis.transport import Response, TransportError  # noqa: E402

from metricsis_pi import DeviceClient  # noqa: E402

KEY = "mts_k_" + "0123456789abcdef" * 2
PROJECT = "0b9c8f4e-3c1d-4a5e-9f00-112233445566"


def expand(value):
    """Replaces {"$repeat": [text, count]} with the repeated text, recursively."""
    if isinstance(value, dict):
        if set(value) == {"$repeat"}:
            text, count = value["$repeat"]
            return text * count
        return {k: expand(v) for k, v in value.items()}
    if isinstance(value, list):
        return [expand(v) for v in value]
    return value


def load_json(name):
    with open(os.path.join(CONTRACT_DIR, name), encoding="utf-8") as handle:
        return json.load(handle)


CONTRACT = load_json("contract.json")
VECTORS = expand(load_json("vectors.json"))


def reply(status, body=None, headers=None):
    raw = body if isinstance(body, (bytes, bytearray)) else (
        body.encode() if isinstance(body, str) else json.dumps(body).encode())
    return Response(status=status, headers=dict(headers or {}), body=bytes(raw))


def accepted_batch(count, errors=None, duplicates=0):
    rejected = len(errors or [])
    return reply(202, {"data": {"accepted": count - rejected - duplicates, "duplicates": duplicates,
                                "rejected": rejected, "errors": errors}, "meta": {"request_id": "req-1"}})


def refusal(status, code, message="refused", headers=None):
    return reply(status, {"error": {"code": code, "message": message}, "meta": {"request_id": "req-e"}}, headers)


def network_down():
    return TransportError("connection", "The connection failed.")


class ScriptedPoster:
    """Answers each post() from a queue (a Response, or an exception to raise)
    and records every request; accepts everything when the queue is empty.
    get() answers the clock check as a server whose clock is ``offset_ms`` ahead
    of the device's (``wall``, which make_client points at its fake clock);
    ``offset_ms`` None is unreachable, ``get_reply`` replaces the whole answer
    (a Response, or an exception to raise), ``get_delay`` advances the fake
    clock during the request (a slow round trip)."""

    def __init__(self, *script, offset_ms=None, get_reply=None, get_delay=0.0):
        self.script = deque(script)
        self.calls = []
        self.gets = []
        self.unit_gets = []
        self.offset_ms = offset_ms
        self.get_reply = get_reply
        self.get_delay = get_delay
        self.wall = time.time
        self.advance = None
        self.lock = threading.Lock()

    def post(self, url, headers, body, timeout):
        with self.lock:
            self.calls.append({"url": url, "headers": dict(headers), "body": body})
            step = self.script.popleft() if self.script else None
        if isinstance(step, BaseException):
            raise step
        if callable(step):
            return step(url, headers, body, timeout)
        if step is not None:
            return step
        return accepted_batch(len(json.loads(body)["events"]))

    def get(self, url, headers, timeout):
        if "/v1/key/unit-creations" in url:
            # The unit creation notice (test_unit_creations.py) is not the clock check.
            self.unit_gets.append({"url": url, "headers": dict(headers)})
            return reply(200, {"data": []})
        self.gets.append({"url": url, "headers": dict(headers)})
        if self.get_reply is not None:
            if isinstance(self.get_reply, BaseException):
                raise self.get_reply
            return self.get_reply
        if self.offset_ms is None:
            raise network_down()
        if self.get_delay and self.advance is not None:
            self.advance(self.get_delay)
        # The server read its clock in the middle of the round trip.
        unix_ms = int(self.wall() * 1000) + self.offset_ms - int(self.get_delay * 500)
        return reply(200, {"data": {"server_time": "x", "unix_ms": unix_ms}, "meta": {"request_id": "t"}})

    def events_sent(self):
        out = []
        for call in self.calls:
            out.extend(json.loads(call["body"])["events"])
        return out


class FakeClock:
    def __init__(self, start=1_800_000_000.0):
        self.wall = start
        self.mono = 1000.0

    def advance(self, seconds):
        self.wall += seconds
        self.mono += seconds


def make_client(poster=None, clock=None, **kwargs):
    """A client with a scripted poster, no background thread and a fake clock."""
    kwargs.setdefault("background", False)
    kwargs.setdefault("endpoint", "https://api.example.test")
    kwargs.setdefault("device_id", "pi-1")
    kwargs.setdefault("close_timeout", 1)
    client = DeviceClient(KEY, http_poster=poster or ScriptedPoster(), **kwargs)
    clock = clock or FakeClock()
    client._time = lambda: clock.wall
    client._monotonic = lambda: clock.mono
    client._random = lambda: 0.5
    client.clock = clock
    if isinstance(client._http._poster, ScriptedPoster):
        client._http._poster.wall = lambda: clock.wall
        client._http._poster.advance = clock.advance
    return client
