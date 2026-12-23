"""The clock check: ``GET /v1/time`` at the first flush and every six
hours, one warning per check when the clock is more than five minutes off, the
single-event probe as the fallback when the check gets no answer."""

import json
import logging
import unittest

from support import KEY, ScriptedTransport, make_client, network_down, reply

from metricsis import contract
from metricsis.clock import ClockSync
from metricsis.event import format_time
from metricsis.transport import TransportError

T0 = 1_800_000_000.0  # the platform's idea of "now" in these tests
BASE = "https://api.example.test"


def time_answer(server_seconds, **extra):
    data = {"server_time": "2026-10-18T15:20:00Z", "unix_ms": int(server_seconds * 1000)}
    data.update(extra)
    return reply(200, {"data": data, "meta": {"request_id": "11111111-2222-3333-4444-555555555555"}})


class CheckingTransport(ScriptedTransport):
    """A transport that also has ``get`` (the clock check). ``get_script`` is a
    queue of answers (a Response, an exception, or a callable); when it is empty
    the answer is the platform's true time, ``T0``."""

    def __init__(self, *script, get_script=()):
        super().__init__(*script)
        self.get_script = list(get_script)
        self.get_calls = []
        self.order = []

    def post(self, url, headers, body, timeout):
        self.order.append("POST")
        return super().post(url, headers, body, timeout)

    def get(self, url, headers, timeout):
        self.order.append("GET")
        self.get_calls.append({"url": url, "headers": dict(headers), "timeout": timeout})
        step = self.get_script.pop(0) if self.get_script else time_answer(T0)
        if isinstance(step, BaseException):
            raise step
        if callable(step):
            return step()
        return step


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def warnings(self):
        return [r.getMessage() for r in self.records if r.levelno >= logging.WARNING]


def make(transport, device_clock=T0, **kwargs):
    """A client whose device clock reads ``device_clock`` and whose monotonic clock
    only moves when the test says so. Returns (client, state, log)."""
    log = ListHandler()
    logger = logging.getLogger("metricsis-test-%d" % id(log))
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    logger.addHandler(log)
    kwargs.setdefault("session_start_event", False)
    # These tests count the GETs of the clock check; the unit creation notice has its own file.
    kwargs.setdefault("unit_creation_notice", False)
    client = make_client(transport, logger=logger, **kwargs)
    client._time = lambda: device_clock
    state = {"now": 1000.0}
    client._monotonic = lambda: state["now"]
    return client, state, log


def track_n(client, n):
    for i in range(n):
        client.track("reading", "dev-1", {"i": i})


def kinds(transport):
    return [c["url"].rsplit("/v1/", 1)[1] for c in transport.calls]


class TheCheck(unittest.TestCase):
    def test_the_first_flush_asks_for_the_time_before_anything_is_posted(self):
        transport = CheckingTransport()
        client, _, log = make(transport, device_clock=T0 - 3 * 3600)
        track_n(client, 3)
        result = client.flush()
        self.assertEqual(result.delivered, 3)
        self.assertEqual(transport.order, ["GET", "POST"])
        self.assertEqual(len(transport.get_calls), 1)
        self.assertEqual(transport.get_calls[0]["url"], BASE + "/v1/time")
        self.assertEqual(transport.get_calls[0]["headers"], {"Accept": "application/json"})
        self.assertEqual(kinds(transport), ["events/batch"], "no single-event probe after a successful check")
        self.assertNotIn("X-Client-Time", transport.calls[0]["headers"])
        self.assertEqual(len(transport.bodies()[0]["events"]), 3)
        self.assertEqual(client.stats()["clock_source"], "server")
        self.assertEqual(client.stats()["clock_offset_ms"], 3 * 3600 * 1000)
        self.assertEqual(len(log.warnings()), 1)

    def test_a_clock_three_hours_behind_is_corrected_in_the_first_batch(self):
        transport = CheckingTransport()
        client, _, _ = make(transport, device_clock=T0 - 3 * 3600)
        track_n(client, 2)
        client.flush()
        for item in transport.bodies()[0]["events"]:
            self.assertEqual(item["event_time"], format_time(T0))

    def test_an_offset_beyond_a_day_is_applied_too(self):
        transport = CheckingTransport()
        client, _, log = make(transport, device_clock=T0 + 3 * 86400)
        track_n(client, 2)
        client.flush()
        self.assertEqual(kinds(transport), ["events/batch"])
        for item in transport.bodies()[0]["events"]:
            self.assertEqual(item["event_time"], format_time(T0))
        self.assertEqual(len(log.warnings()), 1)
        self.assertIn("3 days", log.warnings()[0])

    def test_the_warning_says_which_way_and_by_how_much(self):
        cases = [
            (T0 - 3 * 3600, "3 hours behind", True),
            (T0 + 20 * 60, "20 minutes ahead of", False),
            (T0 - 3 * 3600 - 4 * 60, "3 hours 4 minutes behind", True),
            (T0 + 3 * 86400, "3 days ahead of", False),
        ]
        for device, words, zone in cases:
            with self.subTest(words):
                client, _, log = make(CheckingTransport(), device_clock=device)
                track_n(client, 1)
                client.flush()
                (text,) = log.warnings()
                self.assertIn(words, text)
                self.assertIn("corrected by that amount", text)
                self.assertEqual("time zone" in text, zone, text)
                self.assertIn("date, time and time zone" if zone else "date and time", text)

    def test_a_clock_that_is_right_logs_nothing_and_changes_nothing(self):
        transport = CheckingTransport()
        client, _, log = make(transport)
        track_n(client, 2)
        client.flush()
        self.assertEqual(log.warnings(), [])
        self.assertEqual(kinds(transport), ["events/batch"])
        self.assertEqual(client.stats()["clock_source"], "server")
        self.assertEqual(transport.bodies()[0]["events"][0]["event_time"], format_time(T0))

    def test_a_skew_of_exactly_five_minutes_is_not_warned_about(self):
        client, _, log = make(CheckingTransport(), device_clock=T0 - 300)
        track_n(client, 1)
        client.flush()
        self.assertEqual(log.warnings(), [])

    def test_no_second_request_within_six_hours_and_one_after(self):
        transport = CheckingTransport()
        client, clock, log = make(transport, device_clock=T0 - 3 * 3600)
        track_n(client, 1)
        client.flush()
        for _ in range(3):
            clock["now"] += 3600
            track_n(client, 1)
            client.flush()
        self.assertEqual(len(transport.get_calls), 1)
        self.assertEqual(len(log.warnings()), 1)
        clock["now"] = 1000.0 + contract.CLOCK_CHECK_SECONDS + 1
        track_n(client, 1)
        client.flush()
        self.assertEqual(len(transport.get_calls), 2)
        self.assertEqual(len(log.warnings()), 2, "one warning per check")
        self.assertEqual(set(kinds(transport)), {"events/batch"}, "the probe never runs while a check is fresh")

    def test_the_key_is_not_in_the_request_nor_in_the_log(self):
        transport = CheckingTransport(get_script=[time_answer(T0, server_time=KEY)])
        client, _, log = make(transport, device_clock=T0 - 3600)
        track_n(client, 1)
        client.flush()
        call = transport.get_calls[0]
        self.assertNotIn(KEY, json.dumps(call))
        self.assertNotIn("X-API-Key", call["headers"])
        for record in log.records:
            self.assertNotIn(KEY, record.getMessage())
            self.assertNotIn("api.example.test", record.getMessage())
            self.assertNotIn("/v1/time", record.getMessage())

    def test_server_text_never_reaches_the_log(self):
        transport = CheckingTransport(get_script=[time_answer(T0, server_time="LEAK-ME", note="LEAK-ME")])
        client, _, log = make(transport, device_clock=T0 - 3600)
        track_n(client, 1)
        client.flush()
        self.assertEqual(len(log.warnings()), 1)
        for record in log.records:
            self.assertNotIn("LEAK-ME", record.getMessage())

    def test_the_request_timeout_is_the_smaller_of_the_timeout_and_the_deadline(self):
        transport = CheckingTransport()
        client, _, _ = make(transport, request_timeout=10)
        track_n(client, 1)
        client.flush(timeout=4)
        self.assertEqual(transport.get_calls[0]["timeout"], 4)
        transport = CheckingTransport()
        client, _, _ = make(transport, request_timeout=10)
        track_n(client, 1)
        client.flush(timeout=50)
        self.assertEqual(transport.get_calls[0]["timeout"], 10)

    def test_a_deadline_with_no_time_left_skips_the_check_without_a_trace(self):
        transport = CheckingTransport()
        client, _, log = make(transport)
        track_n(client, 1)
        with self.assertRaises(Exception):
            client.flush(timeout=0)
        self.assertEqual(transport.get_calls, [])
        self.assertEqual(log.warnings(), [])
        self.assertEqual(client.state, "running")
        self.assertEqual(client.stats()["buffered"], 1)
        client.flush()
        self.assertEqual(len(transport.get_calls), 1, "the check is still due, not marked as failed")

    def test_nothing_is_checked_for_an_empty_buffer_or_while_closing(self):
        transport = CheckingTransport()
        client, _, _ = make(transport)
        client.flush()
        self.assertEqual(transport.get_calls, [])
        track_n(client, 1)
        client.close()
        self.assertEqual(transport.get_calls, [], "close() makes its last attempt without a check")
        self.assertEqual(kinds(transport), ["events"], "it falls back to the probe")


class NoAnswer(unittest.TestCase):
    cases = [
        ("a 404 from an older server", lambda: reply(404, {"error": {"code": "NOT_FOUND", "message": "x"}})),
        ("a 429", lambda: reply(429, {"error": {"code": "AUTH_RATE_LIMITED", "message": "x"}}, {"Retry-After": "30"})),
        ("a 500", lambda: reply(500, b"oops")),
        ("a redirect", lambda: reply(302, b"", {"location": "https://elsewhere.test"})),
        ("a network error", lambda: network_down()),
        ("a timeout", lambda: TransportError("timeout", "The request timed out.")),
        ("an exception of any kind", lambda: RuntimeError("boom")),
        ("a body that is not JSON", lambda: reply(200, b"<html>")),
        ("a body that is not an object", lambda: reply(200, [1, 2])),
        ("no unix_ms", lambda: reply(200, {"data": {"server_time": "x"}})),
        ("unix_ms as a string", lambda: reply(200, {"data": {"unix_ms": "1800000000000"}})),
        ("unix_ms as true", lambda: reply(200, {"data": {"unix_ms": True}})),
        ("unix_ms with a fraction", lambda: reply(200, {"data": {"unix_ms": 1800000000000.5}})),
        ("an empty body", lambda: reply(200, b"")),
    ]

    def test_each_falls_back_to_the_probe_without_a_warning(self):
        for name, step in self.cases:
            with self.subTest(name):
                transport = CheckingTransport(get_script=[step()])
                client, clock, log = make(transport, device_clock=T0 - 3 * 3600)
                track_n(client, 3)
                result = client.flush()
                self.assertEqual(result.delivered, 3)
                self.assertEqual(log.warnings(), [], "unknown is not wrong")
                self.assertEqual(client.state, "running")
                self.assertEqual(len(transport.get_calls), 1, "no retry inside the flush")
                self.assertEqual(kinds(transport), ["events", "events/batch"], "the probe runs as before")
                self.assertIn("X-Client-Time", transport.calls[0]["headers"])

    def test_the_next_check_comes_after_five_minutes_not_before(self):
        transport = CheckingTransport(get_script=[reply(404, b"{}")])
        client, clock, _ = make(transport)
        track_n(client, 1)
        client.flush()
        for wait in (60, 120, 100):  # 280 s in all
            clock["now"] += wait
            track_n(client, 1)
            client.flush()
        self.assertEqual(len(transport.get_calls), 1)
        clock["now"] += 30  # 310 s
        track_n(client, 1)
        client.flush()
        self.assertEqual(len(transport.get_calls), 2)
        self.assertEqual(client.stats()["clock_source"], "server")

    def test_a_round_trip_over_thirty_seconds_is_not_used(self):
        transport = CheckingTransport()
        client, clock, log = make(transport, device_clock=T0 - 3 * 3600)
        track_n(client, 2)
        ticks = iter([T0 - 3 * 3600, T0 - 3 * 3600 + 31])
        client._time = lambda: next(ticks, T0)
        client.flush()
        self.assertEqual(log.warnings(), [])
        self.assertEqual(kinds(transport), ["events", "events/batch"])

    def test_a_failed_check_after_a_good_one_leaves_the_old_offset_and_the_probe_in_charge(self):
        transport = CheckingTransport(get_script=[time_answer(T0), reply(404, b"{}")])
        client, clock, _ = make(transport, device_clock=T0 - 3 * 3600)
        track_n(client, 1)
        client.flush()
        clock["now"] += contract.CLOCK_CHECK_SECONDS + 1
        track_n(client, 1)
        client.flush()
        self.assertEqual(len(transport.get_calls), 2)
        self.assertEqual(kinds(transport), ["events/batch", "events", ], "the stale measurement is probed again")


class WithoutGet(unittest.TestCase):
    def test_a_transport_without_get_behaves_exactly_as_before(self):
        transport = ScriptedTransport()
        self.assertFalse(hasattr(transport, "get"))
        client, _, log = make(transport, device_clock=T0 - 3 * 3600)
        track_n(client, 4)
        client.flush()
        self.assertEqual(kinds(transport), ["events", "events/batch"])
        self.assertIn("X-Client-Time", transport.calls[0]["headers"])
        self.assertEqual(client.state, "running")
        self.assertEqual(log.warnings(), [])


class ClockSyncCheck(unittest.TestCase):
    def test_due_until_a_check_is_recorded_then_for_six_hours_not(self):
        sync = ClockSync()
        self.assertTrue(sync.check_due(0.0))
        sync.record_check(10_800_000, 100.0)
        self.assertFalse(sync.check_due(100.0))
        self.assertFalse(sync.check_due(100.0 + contract.CLOCK_CHECK_SECONDS - 1))
        self.assertTrue(sync.check_due(100.0 + contract.CLOCK_CHECK_SECONDS))

    def test_a_failed_check_is_due_again_after_five_minutes(self):
        sync = ClockSync()
        sync.check_failed(100.0)
        self.assertFalse(sync.check_due(399.0))
        self.assertTrue(sync.check_due(400.0))

    def test_a_check_measurement_needs_no_probe_for_six_hours(self):
        sync = ClockSync()
        self.assertTrue(sync.needs_probe(0.0))
        sync.record_check(10_800_000, 100.0)
        self.assertFalse(sync.needs_probe(100.0 + 3601))
        self.assertFalse(sync.needs_probe(100.0 + contract.CLOCK_CHECK_SECONDS - 1))
        self.assertTrue(sync.needs_probe(100.0 + contract.CLOCK_CHECK_SECONDS))
        self.assertEqual(sync.offset_ms, 10_800_000)
        self.assertEqual(sync.source, "server")
        self.assertEqual(sync.applied_seconds(), 10_800.0)

    def test_a_probe_measurement_is_remeasured_after_an_hour_as_before(self):
        sync = ClockSync()
        sync.record_check(10_800_000, 0.0)
        sync.record(5, 50.0)
        self.assertTrue(sync.needs_probe(50.0 + 3600))

    def test_a_failed_check_keeps_the_offset(self):
        sync = ClockSync()
        sync.record_check(-259_200_000, 0.0)
        sync.check_failed(10.0)
        self.assertEqual(sync.offset_ms, -259_200_000)


if __name__ == "__main__":
    unittest.main()
