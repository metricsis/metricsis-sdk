"""The client's behaviour against a scripted transport: one table-driven test per
row of the contract's status table, plus buffering, ids, clock, hooks and the
guarantees (track never raises, nothing is lost by an exception)."""

import json
import logging
import os
import shutil
import tempfile
import threading
import time
import unittest

from support import (CONTRACT, KEY, ScriptedTransport, accepted_batch, accepted_single, make_client,
                     network_down, refusal, reply)

from metricsis import (MetricsisAuthError, MetricsisClient, MetricsisPlanLimitError,
                       MetricsisRetryableError, contract)
from metricsis.event import format_time

T0 = 1_800_000_000.0


def fixed_clock(client, now=T0):
    client._time = lambda: now


def fake_time(client):
    """A monotonic clock that only moves when the client sleeps or the test says so."""
    state = {"now": 1000.0}
    client._monotonic = lambda: state["now"]

    def sleep(seconds):
        client.slept.append(seconds)
        state["now"] += seconds

    client._sleep = sleep
    return state


def track_n(client, n, device="dev-1"):
    return [client.track("reading", device, {"i": i}) for i in range(n)]


class Tracking(unittest.TestCase):
    def test_track_returns_a_ulid_and_buffers(self):
        client = make_client(session_start_event=False)
        event_id = client.track("page_view", "web-1", {"page": "/"})
        self.assertRegex(event_id, r"^[0-7][0-9A-HJKMNP-TV-Z]{25}$")
        self.assertEqual(client.stats()["buffered"], 1)

    def test_the_first_event_is_a_session_start_with_sequence_zero(self):
        transport = ScriptedTransport()
        client = make_client(transport)
        fixed_clock(client)
        client.track("reading", "dev-1", {"v": 1})
        client.flush()
        sent = transport.events_sent()
        self.assertEqual([e["event_type"] for e in sent], ["sdk_session_start", "reading"])
        session = sent[0]["payload"]
        self.assertEqual(session["sdk"], {"name": "metricsis-python", "version": "0.2.0"})
        self.assertEqual(session["_seq"], 0)
        self.assertEqual(sent[1]["payload"]["_seq"], 1)
        self.assertEqual(sent[0]["payload"]["_boot_id"], sent[1]["payload"]["_boot_id"])
        self.assertEqual(sent[0]["device_id"], "metricsis-python")

    def test_session_start_can_be_turned_off(self):
        transport = ScriptedTransport()
        client = make_client(transport, session_start_event=False)
        client.track("reading", "dev-1")
        client.flush()
        self.assertEqual([e["event_type"] for e in transport.events_sent()], ["reading"])

    def test_payload_is_sent_nested_and_the_callers_dict_is_untouched(self):
        transport = ScriptedTransport()
        client = make_client(transport, session_start_event=False)
        payload = {"spindle": {"rpm": 1200, "load_pct": 40}, "flow_hint": "f1", "_seq": 99}
        client.track("reading", "dev-1", payload)
        client.flush()
        sent = transport.events_sent()[0]["payload"]
        self.assertEqual(sent["spindle"], {"rpm": 1200, "load_pct": 40})
        self.assertEqual(sent["flow_hint"], "f1")
        self.assertEqual(sent["_seq"], 0)
        self.assertEqual(payload, {"spindle": {"rpm": 1200, "load_pct": 40}, "flow_hint": "f1", "_seq": 99})

    def test_sequence_numbers_have_no_gaps_across_rejected_events(self):
        transport = ScriptedTransport()
        client = make_client(transport, session_start_event=False)
        client.track("reading", "dev-1")
        self.assertIsNone(client.track("bad type", "dev-1"))
        client.track("reading", "dev-1")
        client.flush()
        self.assertEqual([e["payload"]["_seq"] for e in transport.events_sent()], [0, 1])

    def test_track_never_raises(self):
        class Hostile:
            def __str__(self):
                raise RuntimeError("no")

            __repr__ = __str__

        rejected = []
        client = make_client(session_start_event=False, on_rejected=lambda e, i: rejected.append((e, i)))
        for args in [(None, None), (5, 5), (Hostile(), Hostile()), ("ok", "dev", [1]), ("ok", "dev", {"a": object()}),
                     ("ok", "dev", {"a": float("nan")}), ("", ""), ("ok", "d" * 300)]:
            self.assertIsNone(client.track(*args))
        self.assertEqual(client.stats()["buffered"], 0)
        self.assertGreaterEqual(len(rejected), 6)
        for _, info in rejected:
            self.assertEqual(info.code, "SDK_VALIDATION_FAILED")

    def test_a_raising_on_rejected_hook_does_not_break_track(self):
        client = make_client(on_rejected=lambda e, i: 1 / 0)
        self.assertIsNone(client.track("bad type", "dev"))

    def test_overflow_drops_the_oldest_and_counts(self):
        client = make_client(session_start_event=False, flush_size=2, max_buffer_events=5)
        ids = track_n(client, 8)
        self.assertEqual(client.stats()["buffered"], 5)
        self.assertEqual(client.stats()["dropped_overflow"], 3)
        transport = client._transport
        client.flush()
        self.assertEqual([e["event_id"] for e in transport.events_sent()], ids[3:])

    def test_byte_cap_also_drops_oldest(self):
        client = make_client(session_start_event=False, max_buffer_bytes=2048)
        for _ in range(30):
            client.track("reading", "dev-1", {"blob": "x" * 200})
        stats = client.stats()
        self.assertLessEqual(stats["buffered_bytes"], 2048)
        self.assertGreater(stats["dropped_overflow"], 0)


class Delivery(unittest.TestCase):
    def test_first_send_is_single_with_the_client_time_then_batches(self):
        transport = ScriptedTransport(accepted_single(offset_ms=5))
        client = make_client(transport, session_start_event=False)
        fixed_clock(client)
        track_n(client, 4)
        result = client.flush()
        self.assertEqual(result.delivered, 4)
        urls = [c["url"] for c in transport.calls]
        self.assertEqual(urls, ["https://api.example.test/v1/events", "https://api.example.test/v1/events/batch"])
        self.assertEqual(transport.calls[0]["headers"]["X-Client-Time"], format_time(T0))
        self.assertNotIn("X-Client-Time", transport.calls[1]["headers"])
        self.assertEqual(len(transport.bodies()[1]["events"]), 3)

    def test_a_second_flush_goes_straight_to_the_batch_endpoint(self):
        transport = ScriptedTransport()
        client = make_client(transport, session_start_event=False)
        track_n(client, 1)
        client.flush()
        track_n(client, 3)
        client.flush()
        self.assertEqual([c["url"].rsplit("/v1/", 1)[1] for c in transport.calls], ["events", "events/batch"])

    def test_the_learned_offset_is_applied_to_batches_including_events_buffered_before_it(self):
        transport = ScriptedTransport(accepted_single(offset_ms=-7200123))
        client = make_client(transport, session_start_event=False)
        fixed_clock(client)
        track_n(client, 3)
        client.flush()
        probe, batch = transport.bodies()
        self.assertEqual(probe["event_time"], format_time(T0), "the probe is sent raw: the server corrects it")
        for item in batch["events"]:
            self.assertEqual(item["event_time"], format_time(T0 - 7200.123))
        self.assertEqual(client.stats()["clock_source"], "server")
        self.assertEqual(client.stats()["clock_offset_ms"], -7200123)

    def test_a_small_offset_is_not_applied(self):
        transport = ScriptedTransport(accepted_single(offset_ms=4000))
        client = make_client(transport, session_start_event=False)
        fixed_clock(client)
        track_n(client, 2)
        client.flush()
        self.assertEqual(transport.bodies()[1]["events"][0]["event_time"], format_time(T0))

    def test_the_clock_is_measured_again_after_an_hour(self):
        transport = ScriptedTransport()
        client = make_client(transport, session_start_event=False)
        clock = fake_time(client)
        track_n(client, 1)
        client.flush()
        track_n(client, 2)
        client.flush()
        clock["now"] += 3601
        track_n(client, 2)
        client.flush()
        self.assertEqual([c["url"].rsplit("/v1/", 1)[1] for c in transport.calls],
                         ["events", "events/batch", "events", "events/batch"])

    def test_the_device_clock_is_the_source_until_measured(self):
        client = make_client()
        self.assertEqual(client.stats()["clock_source"], "device")
        self.assertIsNone(client.stats()["clock_offset_ms"])

    def test_retries_resend_the_same_bytes_and_ids(self):
        transport = ScriptedTransport(accepted_single(), network_down(), refusal(503, "QUEUE_FULL"), None)
        client = make_client(transport, session_start_event=False)
        track_n(client, 3)
        result = client.flush()
        self.assertEqual(result.delivered, 3)
        batch_bodies = [c["body"] for c in transport.calls[1:]]
        self.assertEqual(len(batch_bodies), 3)
        self.assertEqual(len(set(batch_bodies)), 1, "a retry must send the identical body")
        self.assertEqual(client.slept, [1.0, 2.0])
        self.assertEqual(client.stats()["retries"], 2)

    def test_headers_carry_the_key_and_nothing_secret_goes_elsewhere(self):
        transport = ScriptedTransport()
        client = make_client(transport, session_start_event=False)
        track_n(client, 1)
        client.flush()
        call = transport.calls[0]
        self.assertEqual(call["headers"]["X-API-Key"], KEY)
        self.assertEqual(call["headers"]["Content-Type"], "application/json")
        self.assertNotIn(KEY, call["url"])
        self.assertNotIn(KEY.encode(), call["body"])

    def test_partial_batch_rejects_and_requeues_by_index(self):
        errors = [{"index": 1, "code": "VALIDATION_FAILED", "message": "bad"},
                  {"index": 3, "code": "QUEUE_FULL", "message": "queue unavailable"}]
        transport = ScriptedTransport(accepted_single(), accepted_batch(5, errors=errors))
        rejected = []
        client = make_client(transport, session_start_event=False, flush_size=50,
                             on_rejected=lambda e, i: rejected.append((e, i)))
        ids = track_n(client, 6)
        with self.assertRaises(MetricsisRetryableError) as ctx:
            client.flush()
        self.assertEqual(ctx.exception.code, "QUEUE_FULL")
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0][0].event_id, ids[2])
        self.assertEqual(rejected[0][1].code, "VALIDATION_FAILED")
        self.assertEqual(rejected[0][1].request_id, "req-1")
        self.assertEqual(client.stats()["buffered"], 1)
        result = client.flush()
        self.assertEqual(result.delivered, 1)
        resent = transport.events_sent()[-1]
        self.assertEqual(resent["event_id"], ids[4], "the requeued event keeps its id")

    def test_duplicates_are_counted_not_failed(self):
        transport = ScriptedTransport(accepted_single(duplicate=True), accepted_batch(2, duplicates=2))
        client = make_client(transport, session_start_event=False)
        track_n(client, 3)
        result = client.flush()
        self.assertEqual((result.delivered, result.duplicates), (0, 3))

    def test_the_413_batch_is_split_in_halves_until_it_fits(self):
        def too_large_if_more_than_two(url, headers, body, timeout):
            n = len(json.loads(body)["events"])
            return refusal(413, "PAYLOAD_TOO_LARGE") if n > 2 else accepted_batch(n)

        transport = ScriptedTransport(accepted_single(), *[too_large_if_more_than_two] * 7)
        client = make_client(transport, session_start_event=False, flush_size=50)
        ids = track_n(client, 9)
        result = client.flush()
        self.assertEqual(result.delivered, 9)
        accepted_ids = [e["event_id"] for call in transport.bodies()[1:] for e in call["events"]
                        if len(call["events"]) <= 2]
        self.assertEqual(accepted_ids, ids[1:], "every event delivered once, in order")

    def test_a_single_event_refused_as_too_large_is_dropped_and_reported(self):
        transport = ScriptedTransport(accepted_single(), refusal(413, "PAYLOAD_TOO_LARGE"))
        rejected = []
        client = make_client(transport, session_start_event=False, on_rejected=lambda e, i: rejected.append(i))
        track_n(client, 2)
        result = client.flush()
        self.assertEqual(result.rejected, 1)
        self.assertEqual(rejected[0].code, "PAYLOAD_TOO_LARGE")

    def test_the_usage_warning_reaches_the_hook_once_per_hour(self):
        warning = {"x-usage-warning": "80% of the monthly event quota used"}
        transport = ScriptedTransport(
            accepted_single(),
            reply(202, {"data": {"accepted": 1, "duplicates": 0, "rejected": 0, "errors": None}}, warning),
            reply(202, {"data": {"accepted": 1, "duplicates": 0, "rejected": 0, "errors": None}}, warning))
        seen = []
        client = make_client(transport, session_start_event=False, on_usage_warning=seen.append)
        clock = fake_time(client)
        track_n(client, 2)
        client.flush()
        track_n(client, 1)
        client.flush()
        self.assertEqual(seen, ["80% of the monthly event quota used"])
        clock["now"] += 3601
        transport.script.append(reply(202, {"data": {"accepted": 1, "duplicates": 0, "rejected": 0, "errors": None}}, warning))
        track_n(client, 1)
        client.flush()
        self.assertEqual(len(seen), 2)

    def test_a_raising_usage_hook_does_not_stop_delivery(self):
        warning = {"x-usage-warning": "w"}
        transport = ScriptedTransport(accepted_single(), reply(
            202, {"data": {"accepted": 1, "duplicates": 0, "rejected": 0, "errors": None}}, warning))
        client = make_client(transport, session_start_event=False, on_usage_warning=lambda t: 1 / 0)
        track_n(client, 2)
        self.assertEqual(client.flush().delivered, 2)

    def test_a_transport_that_raises_anything_is_a_retryable_failure(self):
        transport = ScriptedTransport(*[RuntimeError("secret detail " + KEY)] * 4)
        client = make_client(transport, session_start_event=False)
        track_n(client, 1)
        with self.assertRaises(MetricsisRetryableError) as ctx:
            client.flush()
        self.assertNotIn(KEY, str(ctx.exception))
        self.assertNotIn("secret detail", str(ctx.exception))

    def test_an_internal_fault_in_a_flush_puts_the_events_back_instead_of_losing_them(self):
        transport = ScriptedTransport(accepted_single(), network_down())
        client = make_client(transport, session_start_event=False)
        ids = track_n(client, 4)

        def fault():
            raise RuntimeError("a fault with a secret detail")

        client._random = fault
        with self.assertRaises(MetricsisRetryableError) as ctx:
            client.flush()
        self.assertEqual(ctx.exception.code, "SDK_INTERNAL")
        self.assertNotIn("secret detail", str(ctx.exception))
        self.assertEqual(client.stats()["buffered"], 3, "the three events of the failed batch are back")
        self.assertEqual(client.stats()["internal_errors"], 1)
        client._random = lambda: 0.5
        self.assertEqual(client.flush().delivered, 3)
        self.assertEqual([e["event_id"] for e in transport.events_sent()[-3:]], ids[1:])

    def test_an_absurd_clock_offset_in_an_answer_loses_nothing(self):
        transport = ScriptedTransport(accepted_single(offset_ms=10 ** 18))
        client = make_client(transport, session_start_event=False)
        track_n(client, 3)
        self.assertEqual(client.flush().delivered, 3)
        self.assertEqual(client.stats()["clock_offset_ms"], 0, "the offset is ignored, not applied")

    def test_flush_with_nothing_buffered_makes_no_request(self):
        transport = ScriptedTransport()
        client = make_client(transport)
        result = client.flush()
        self.assertEqual((result.delivered, len(transport.calls)), (0, 0))


class BodyTimeout(unittest.TestCase):
    """The request timeout grows with the body: a large batch on
    a slow line is not cut by the client before the server can answer."""

    def test_the_rule_adds_the_body_at_eight_kib_a_second_capped_at_ten_minutes(self):
        from metricsis.transport import body_timeout
        self.assertEqual(body_timeout(10.0, 0), 10.0)
        self.assertEqual(body_timeout(10.0, 8192), 11.0)
        self.assertEqual(body_timeout(10.0, 4718592), 10.0 + 576.0)
        self.assertEqual(body_timeout(10.0, 1 << 40), 610.0)
        self.assertEqual(body_timeout(10.0, -5), 10.0)

    def test_a_large_batch_gets_a_longer_timeout_than_a_small_one(self):
        from metricsis.transport import body_timeout
        transport = ScriptedTransport(accepted_single())
        client = make_client(transport, session_start_event=False, flush_size=50, request_timeout=10)
        track_n(client, 1)
        client.flush()
        for i in range(20):
            client.track("reading", "dev-1", {"i": i, "blob": "x" * 50_000})
        client.flush()
        small, large = transport.calls[0], transport.calls[-1]
        self.assertEqual(small["timeout"], body_timeout(10.0, len(small["body"])))
        self.assertLess(small["timeout"], 10.5, "a small body adds well under a second")
        self.assertGreater(len(large["body"]), 1_000_000)
        self.assertEqual(large["timeout"], body_timeout(10.0, len(large["body"])))
        self.assertGreater(large["timeout"], 120, "about 1 MB at 8 KiB/s is about two minutes more")

    def test_a_flush_deadline_still_caps_the_grown_timeout(self):
        transport = ScriptedTransport(accepted_single())
        client = make_client(transport, session_start_event=False, flush_size=50)
        track_n(client, 1)
        client.flush()
        for i in range(20):
            client.track("reading", "dev-1", {"i": i, "blob": "x" * 50_000})
        client.flush(timeout=3)
        self.assertLessEqual(transport.calls[-1]["timeout"], 3)


class StatusTable(unittest.TestCase):
    """One scenario per row of the contract's status table (202 is Delivery)."""

    def rows(self):
        return [r for r in CONTRACT["status_table"] if r["status"] != 202]

    def make(self, row):
        def answer(*_):
            code = row.get("code", "X_UNKNOWN")
            headers = {"retry-after": "9"} if row["status"] == 429 else {}
            return refusal(row["status"], code, "message from the server", headers, request_id="req-%d" % row["status"])

        # The probe is the first request. Answer the probe with the row under test
        # so every row exercises a single, then re-run on the batch path below.
        transport = ScriptedTransport(*[answer] * 40)
        client = make_client(transport, session_start_event=False)
        clock = fake_time(client)
        ids = track_n(client, 3)
        return client, transport, clock, ids

    def test_each_row(self):
        for row in self.rows():
            with self.subTest("%s %s" % (row["status"], row.get("code"))):
                client, transport, clock, ids = self.make(row)
                action = row["action"]
                if action == "halt":
                    with self.assertRaises(MetricsisAuthError) as ctx:
                        client.flush()
                    self.assertEqual(client.state, "halted")
                    self.assertEqual(ctx.exception.request_id, "req-%d" % row["status"])
                    self.assertEqual(ctx.exception.status, row["status"])
                    self.assertEqual(client.stats()["buffered"], 3, "nothing is lost")
                    calls = len(transport.calls)
                    with self.assertRaises(MetricsisAuthError):
                        client.flush()
                    self.assertEqual(len(transport.calls), calls, "a halted client does not spin")
                    self.assertEqual(client.last_error.code, row.get("code", "X_UNKNOWN"))
                elif action == "pause_plan":
                    with self.assertRaises(MetricsisPlanLimitError):
                        client.flush()
                    self.assertEqual(client.state, "paused_plan")
                    self.assertEqual(client.stats()["buffered"], 3)
                    calls = len(transport.calls)
                    with self.assertRaises(MetricsisPlanLimitError):
                        client.flush()
                    self.assertEqual(len(transport.calls), calls, "no hot retry")
                    clock["now"] += contract.PLAN_PROBE_SECONDS + 1
                    transport.script.clear()
                    transport.script.extend([accepted_single(), None])
                    self.assertEqual(client.flush().delivered, 3)
                    self.assertEqual(client.state, "running")
                elif action == "pause_rate":
                    with self.assertRaises(MetricsisRetryableError) as ctx:
                        client.flush()
                    self.assertEqual(ctx.exception.retry_after, 9)
                    self.assertEqual(client.state, "paused_rate")
                    calls = len(transport.calls)
                    with self.assertRaises(MetricsisRetryableError) as again:
                        client.flush()
                    self.assertEqual(len(transport.calls), calls)
                    self.assertAlmostEqual(again.exception.retry_after, 9)
                    clock["now"] += 9
                    transport.script.clear()
                    transport.script.extend([accepted_single(), None])
                    self.assertEqual(client.flush().delivered, 3)
                    self.assertEqual(client.state, "running")
                elif action == "drop":
                    rejected = []
                    client._on_rejected = lambda e, i: rejected.append((e, i))
                    result = client.flush()
                    self.assertEqual(client.state, "running")
                    self.assertEqual(result.rejected, 3, "every event the server refuses for good is reported")
                    self.assertEqual(len(rejected), 3)
                    self.assertEqual(rejected[0][1].request_id, "req-%d" % row["status"])
                elif action == "retry":
                    with self.assertRaises(MetricsisRetryableError) as ctx:
                        client.flush()
                    self.assertEqual(client.state, "running")
                    self.assertEqual(client.slept, [1.0, 2.0, 4.0], "backoff 1s 2s 4s")
                    self.assertEqual(len(transport.calls), 4, "one try and three retries")
                    self.assertEqual(client.stats()["buffered"], 3, "nothing is lost")
                    self.assertEqual(ctx.exception.status, row["status"] if row["status"] else None)
                elif action == "split":
                    result = client.flush()
                    self.assertEqual(result.rejected, 3, "split down to single events, which are dropped")
                    self.assertEqual(client.state, "running")
                else:
                    self.fail("unhandled action " + action)

    def test_413_on_the_probe_drops_that_one_event(self):
        # A single event the server calls too large cannot be split further.
        transport = ScriptedTransport(refusal(413, "PAYLOAD_TOO_LARGE"))
        rejected = []
        client = make_client(transport, session_start_event=False, on_rejected=lambda e, i: rejected.append(e))
        ids = track_n(client, 3)
        result = client.flush()
        self.assertEqual(result.rejected, 1)
        self.assertEqual(rejected[0].event_id, ids[0])
        self.assertEqual(result.delivered, 2)

    def test_state_changes_surface_once(self):
        transport = ScriptedTransport(*[refusal(401, "AUTH_INVALID_API_KEY", "revoked")] * 5)
        client = make_client(transport, session_start_event=False)
        track_n(client, 1)
        with self.assertLogs("metricsis", level="DEBUG") as logs:
            for _ in range(3):
                with self.assertRaises(MetricsisAuthError):
                    client.flush()
        halted = [r for r in logs.records if r.levelno >= logging.ERROR]
        self.assertEqual(len(halted), 1)
        self.assertIn("revoked", halted[0].getMessage())
        self.assertIn("request_id=req-e", halted[0].getMessage())

    def test_a_halted_client_keeps_buffering_up_to_the_cap(self):
        transport = ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY"))
        client = make_client(transport, session_start_event=False, max_buffer_events=10, flush_size=2)
        track_n(client, 3)
        with self.assertRaises(MetricsisAuthError):
            client.flush()
        track_n(client, 20)
        self.assertEqual(client.stats()["buffered"], 10)
        self.assertEqual(client.state, "halted")


class Clock(unittest.TestCase):
    def test_a_client_time_offset_refusal_keeps_the_events_and_probes_later(self):
        refused = refusal(400, "VALIDATION_FAILED", "invalid client time offset")
        transport = ScriptedTransport(refused, accepted_single(offset_ms=0), None)
        client = make_client(transport, session_start_event=False)
        clock = fake_time(client)
        track_n(client, 3)
        with self.assertRaises(MetricsisRetryableError) as ctx:
            client.flush()
        self.assertEqual(ctx.exception.retry_after, contract.CLOCK_RETRY_SECONDS)
        self.assertEqual(client.stats()["buffered"], 3, "no event is lost to a clock fault")
        calls = len(transport.calls)
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        self.assertEqual(len(transport.calls), calls, "one probe a minute, not one per flush")
        clock["now"] += contract.CLOCK_RETRY_SECONDS + 1
        self.assertEqual(client.flush().delivered, 3)


    def test_a_clock_running_far_ahead_is_a_clock_fault_not_a_bad_event(self):
        # The server checks the event's time before the offset, so a clock a day
        # ahead is refused as "event_time too far in the future".
        too_far = reply(400, {"error": {"code": "VALIDATION_FAILED", "message": "Validation failed", "details": [
            {"field": "event_time", "reason": "too_far_future", "message": "future"}]},
            "meta": {"request_id": "req-f"}})
        transport = ScriptedTransport(too_far)
        rejected = []
        client = make_client(transport, session_start_event=False, on_rejected=lambda e, i: rejected.append(e))
        fake_time(client)
        track_n(client, 3)
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        self.assertEqual((client.stats()["buffered"], rejected), (3, []))

    def test_an_event_whose_own_time_is_bad_is_dropped_not_held(self):
        # Its time is a day and a half from the device clock: a fault of the event.
        too_far = reply(400, {"error": {"code": "VALIDATION_FAILED", "message": "Validation failed", "details": [
            {"field": "event_time", "reason": "too_far_past", "message": "past"}]}, "meta": {"request_id": "req-f"}})
        transport = ScriptedTransport(too_far)
        rejected = []
        client = make_client(transport, session_start_event=False, on_rejected=lambda e, i: rejected.append(e))
        fixed_clock(client)
        from datetime import datetime, timezone
        client.track("reading", "dev-1", event_time=datetime.fromtimestamp(T0 - 36 * 3600, tz=timezone.utc))
        client.track("reading", "dev-1")
        result = client.flush()
        self.assertEqual((result.rejected, result.delivered, len(rejected)), (1, 1, 1))


class Closing(unittest.TestCase):
    def test_close_drains_and_further_use_is_harmless(self):
        transport = ScriptedTransport()
        client = make_client(transport)
        track_n(client, 5)
        client.close()
        self.assertEqual(len(transport.events_sent()), 6)
        self.assertEqual(client.state, "closed")
        self.assertIsNone(client.track("reading", "dev-1"))
        self.assertEqual(client.stats()["dropped_closed"], 1)
        self.assertEqual(client.flush().delivered, 0)
        client.close()

    def test_context_manager_closes(self):
        transport = ScriptedTransport()
        with make_client(transport) as client:
            track_n(client, 2)
        self.assertEqual(client.state, "closed")
        self.assertEqual(len(transport.events_sent()), 3)

    def test_close_is_bounded_when_the_platform_is_down(self):
        transport = ScriptedTransport(*[network_down()] * 50)
        client = make_client(transport, close_timeout=5.0)
        clock = fake_time(client)
        track_n(client, 3)
        started = clock["now"]
        client.close()
        self.assertLessEqual(clock["now"] - started, 5.0)
        self.assertEqual(client.stats()["dropped_on_close"], 4)
        self.assertEqual(client.state, "closed")

    def test_a_thread_the_system_would_not_start_is_tried_again_and_close_still_works(self):
        import threading
        transport = ScriptedTransport()
        client = make_client(transport, background=True, session_start_event=False, flush_interval=3600)
        start = threading.Thread.start

        def refused(thread):
            raise RuntimeError("can't start new thread")

        threading.Thread.start = refused
        try:
            with self.assertLogs("metricsis", level="ERROR"):
                self.assertIsNotNone(client.track("reading", "dev-1"), "the event is buffered, so it has an id")
            self.assertIsNone(client._thread)
            self.assertEqual(client.stats()["buffered"], 1)
        finally:
            threading.Thread.start = start
        client.track("reading", "dev-1")
        self.assertTrue(client._thread.is_alive(), "the next track() starts it")
        client.close()
        self.assertEqual(len(transport.events_sent()), 2)

    def test_close_sends_when_the_thread_never_started(self):
        import threading
        transport = ScriptedTransport()
        client = make_client(transport, background=True, session_start_event=False)
        start = threading.Thread.start

        def refused(thread):
            raise RuntimeError("can't start new thread")

        threading.Thread.start = refused
        try:
            client.track("reading", "dev-1")
            client.close()
        finally:
            threading.Thread.start = start
        self.assertEqual((client.state, len(transport.events_sent())), ("closed", 1))

    def test_close_does_not_hang_on_a_stuck_flush_lock(self):
        client = make_client(ScriptedTransport(), close_timeout=0.3)
        track_n(client, 2)
        client._flush_lock.acquire()
        started = time.monotonic()
        client.close()
        self.assertLess(time.monotonic() - started, 2.0)
        client._flush_lock.release()


class SecretsStayOut(unittest.TestCase):
    def test_the_key_is_in_no_text_the_sdk_produces(self):
        transport = ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY", "revoked"), *[network_down()] * 8)
        rejected = []
        with self.assertLogs("metricsis", level="DEBUG") as logs:
            client = make_client(transport, on_rejected=lambda e, i: rejected.append((e, i)))
            track_n(client, 2)
            client.track("bad type", "dev")
            with self.assertRaises(MetricsisAuthError) as ctx:
                client.flush()
            texts = [str(ctx.exception), repr(ctx.exception), repr(client), str(client.stats()), repr(client.last_error)]
            texts += [r.getMessage() for r in logs.records]
            texts += [repr(client.__dict__)]
        for text in texts:
            self.assertNotIn(KEY, text)
            self.assertNotIn(KEY[6:], text)

    def test_payload_bodies_are_never_logged(self):
        transport = ScriptedTransport(*[network_down()] * 8)
        with self.assertLogs("metricsis", level="DEBUG") as logs:
            client = make_client(transport, session_start_event=False)
            client.track("reading", "dev-1", {"customer": "SENSITIVE-VALUE"})
            with self.assertRaises(MetricsisRetryableError):
                client.flush()
        for record in logs.records:
            self.assertNotIn("SENSITIVE-VALUE", record.getMessage())

    def test_a_bulk_path_logs_a_summary_not_a_line_per_event(self):
        transport = ScriptedTransport()
        with self.assertLogs("metricsis", level="DEBUG") as logs:
            client = make_client(transport, session_start_event=False, flush_size=1000, max_buffer_events=20000)
            track_n(client, 500)
            client.flush()
        self.assertLessEqual(len(logs.records), 3)


class ThreadsAndBackground(unittest.TestCase):
    def test_sixteen_producers_lose_and_duplicate_nothing(self):
        transport = ScriptedTransport()
        client = MetricsisClient(KEY, "https://api.example.test", transport=transport,
                                 flush_size=20, flush_interval=0.05, max_buffer_events=100_000)
        per_thread = 400
        ids = [[] for _ in range(16)]

        def produce(slot):
            for i in range(per_thread):
                ids[slot].append(client.track("reading", "dev-%d" % slot, {"i": i}))

        threads = [threading.Thread(target=produce, args=(n,)) for n in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        client.close(timeout=10)
        tracked = {event_id for slot in ids for event_id in slot}
        self.assertEqual(len(tracked), 16 * per_thread)
        sent = transport.events_sent()
        sent_ids = [e["event_id"] for e in sent if e["event_type"] == "reading"]
        self.assertEqual(sorted(sent_ids), sorted(tracked), "every event delivered exactly once")
        seqs = sorted(e["payload"]["_seq"] for e in sent)
        self.assertEqual(seqs, list(range(len(sent))), "the sequence has no gap and no repeat")
        self.assertEqual(client.stats()["buffered"], 0)

    def test_the_interval_flushes_without_the_caller(self):
        transport = ScriptedTransport()
        client = MetricsisClient(KEY, "https://api.example.test", transport=transport,
                                 flush_size=500, flush_interval=0.1)
        client.track("reading", "dev-1")
        self.wait_for(lambda: len(transport.events_sent()) == 2)
        client.close()

    def test_reaching_flush_size_flushes_early(self):
        transport = ScriptedTransport()
        client = MetricsisClient(KEY, "https://api.example.test", transport=transport,
                                 flush_size=5, flush_interval=3600, session_start_event=False)
        track_n(client, 5)
        self.wait_for(lambda: len(transport.events_sent()) == 5)
        client.close()

    def test_a_paused_background_thread_does_not_spin(self):
        transport = ScriptedTransport(refusal(429, "ING_RATE_LIMITED", headers={"retry-after": "30"}))
        client = MetricsisClient(KEY, "https://api.example.test", transport=transport,
                                 flush_size=1, flush_interval=0.05, session_start_event=False)
        client.track("reading", "dev-1")
        self.wait_for(lambda: client.state == "paused_rate")
        time.sleep(0.4)
        track_n(client, 20)
        time.sleep(0.4)
        self.assertEqual(len(transport.calls), 1, "no request while Retry-After has not passed")
        self.assertEqual(client.stats()["buffered"], 21)
        client.close(timeout=0.2)

    def test_a_halted_background_thread_makes_no_more_requests(self):
        transport = ScriptedTransport(refusal(401, "AUTH_INVALID_API_KEY"))
        client = MetricsisClient(KEY, "https://api.example.test", transport=transport,
                                 flush_size=1, flush_interval=0.05, session_start_event=False)
        client.track("reading", "dev-1")
        self.wait_for(lambda: client.state == "halted")
        track_n(client, 10)
        time.sleep(0.4)
        self.assertEqual(len(transport.calls), 1)
        client.close(timeout=0.2)

    def test_network_failures_in_the_background_keep_the_events(self):
        transport = ScriptedTransport(*[network_down()] * 4)
        client = MetricsisClient(KEY, "https://api.example.test", transport=transport,
                                 flush_size=1, flush_interval=0.05, session_start_event=False)
        client._wait_interruptibly = lambda delay: False
        client.track("reading", "dev-1")
        self.wait_for(lambda: len(transport.events_sent()) >= 1 and client.stats()["delivered"] == 1, timeout=15)
        client.close()

    @staticmethod
    def wait_for(condition, timeout=5.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if condition():
                return
            time.sleep(0.01)
        raise AssertionError("timed out waiting for the condition")


class Configuration(unittest.TestCase):
    def test_bad_settings_are_refused_before_any_io(self):
        from metricsis import MetricsisConfigError
        for kwargs in ({"flush_size": 0}, {"flush_size": 1001}, {"flush_size": True}, {"flush_interval": 0},
                       {"max_retries": -1}, {"request_timeout": 0}, {"max_buffer_events": 5, "flush_size": 20},
                       {"device_id": ""}, {"device_id": "a" * 300}):
            with self.subTest(kwargs):
                with self.assertRaises(MetricsisConfigError):
                    MetricsisClient(KEY, "https://api.example.test", background=False, **kwargs)

    def test_a_ca_bundle_that_cannot_apply_or_cannot_be_read_is_refused(self):
        from metricsis import MetricsisConfigError
        folder = tempfile.mkdtemp(prefix="metricsis-ca-")
        self.addCleanup(shutil.rmtree, folder, True)
        not_pem = os.path.join(folder, "not.pem")
        with open(not_pem, "w", encoding="utf-8") as handle:
            handle.write("this is not a certificate\n")
        missing = os.path.join(folder, "missing.pem")
        cases = (
            ({"ca_bundle": not_pem, "transport": ScriptedTransport()}, "own transport"),
            ({"ca_bundle": not_pem, "endpoint": "http://127.0.0.1:1", "allow_insecure_http": True}, "http"),
            ({"ca_bundle": missing}, "cannot be read"),
            ({"ca_bundle": not_pem}, "no certificate"),
            ({"ca_bundle": 42}, "path"),
        )
        for kwargs, why in cases:
            with self.subTest(why):
                kwargs.setdefault("endpoint", "https://api.example.test")
                with self.assertRaises(MetricsisConfigError) as ctx:
                    MetricsisClient(KEY, background=False, **kwargs)
                self.assertNotIn(folder, str(ctx.exception), "the path stays out of the error text")

    def test_the_constructor_does_no_io_and_starts_no_thread(self):
        before = threading.active_count()
        transport = ScriptedTransport()
        MetricsisClient(KEY, "https://api.example.test", transport=transport)
        self.assertEqual(threading.active_count(), before)
        self.assertEqual(transport.calls, [])

    def test_insecure_http_is_loud(self):
        with self.assertLogs("metricsis", level="WARNING") as logs:
            MetricsisClient(KEY, "http://127.0.0.1:1", allow_insecure_http=True, background=False)
        self.assertIn("unencrypted", logs.records[0].getMessage())
        self.assertNotIn(KEY, logs.records[0].getMessage())

    def test_repr_shows_no_key(self):
        client = MetricsisClient(KEY, "https://api.example.test", background=False)
        self.assertNotIn(KEY, repr(client))
        self.assertNotIn(KEY, repr(client._key))
        self.assertNotIn(KEY, str(client._key))


if __name__ == "__main__":
    unittest.main()
