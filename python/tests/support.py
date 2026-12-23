"""Shared helpers for the tests: the contract files and a scripted transport."""

import json
import os
import sys
import threading
from collections import deque

HERE = os.path.dirname(os.path.abspath(__file__))
CONTRACT_DIR = os.path.normpath(os.path.join(HERE, "..", "..", "contract"))
sys.path.insert(0, os.path.normpath(os.path.join(HERE, "..", "src")))

from metricsis import MetricsisClient  # noqa: E402
from metricsis.transport import Response, TransportError  # noqa: E402

KEY = "mts_k_" + "0123456789abcdef" * 2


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
    """A Response as the API would send it."""
    raw = body if isinstance(body, (bytes, bytearray)) else (
        body.encode() if isinstance(body, str) else json.dumps(body).encode())
    return Response(status=status, headers=dict(headers or {}), body=bytes(raw))


def accepted_batch(count, errors=None, duplicates=0, request_id="req-1"):
    rejected = len(errors or [])
    return reply(202, {"data": {"accepted": count - rejected - duplicates, "duplicates": duplicates,
                                "rejected": rejected, "errors": errors},
                       "meta": {"request_id": request_id}})


def accepted_single(offset_ms=0, duplicate=False):
    return reply(202, {"data": {"event_id": "X", "accepted": True, "duplicate": duplicate,
                                "time_offset_ms": offset_ms}, "meta": {"request_id": "req-s"}})


def refusal(status, code, message="refused", headers=None, request_id="req-e"):
    return reply(status, {"error": {"code": code, "message": message}, "meta": {"request_id": request_id}}, headers)


class ScriptedTransport:
    """Answers each post() from a queue (a Response, or an exception to raise)
    and records every request. When the queue is empty it accepts everything."""

    def __init__(self, *script):
        self.script = deque(script)
        self.calls = []
        self.lock = threading.Lock()

    def post(self, url, headers, body, timeout):
        with self.lock:
            self.calls.append({"url": url, "headers": dict(headers), "body": body, "timeout": timeout})
            step = self.script.popleft() if self.script else None
        if isinstance(step, BaseException):
            raise step
        if callable(step):
            return step(url, headers, body, timeout)
        if step is not None:
            return step
        parsed = json.loads(body)
        if "events" in parsed:
            return accepted_batch(len(parsed["events"]))
        return accepted_single()

    def bodies(self):
        return [json.loads(call["body"]) for call in self.calls]

    def events_sent(self):
        out = []
        for body in self.bodies():
            out.extend(body["events"] if "events" in body else [body])
        return out


def network_down():
    return TransportError("connection", "The connection failed.")


def make_client(transport=None, **kwargs):
    """A client with a scripted transport, no background thread and no real sleeping."""
    kwargs.setdefault("background", False)
    kwargs.setdefault("endpoint", "https://api.example.test")
    client = MetricsisClient(KEY, transport=transport or ScriptedTransport(), **kwargs)
    client._sleep = lambda seconds: client.slept.append(seconds)
    client.slept = []
    client._random = lambda: 0.5
    return client
