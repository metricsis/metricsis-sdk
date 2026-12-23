"""The shared contract (contract/) against this SDK: constants, validation,
response classification, backoff, clock, batching. The same vectors are read by
the other SDKs' tests."""

import re
import unittest
from datetime import datetime, timedelta, timezone

from support import CONTRACT, VECTORS, KEY  # noqa: F401  (support also sets sys.path)

from metricsis import MetricsisClient, MetricsisConfigError, contract
from metricsis import buffer as buffer_module
from metricsis import clock as clock_module
from metricsis import event, transport, ulid
from metricsis.client import _validate_config
from metricsis.transport import STATUS_TABLE, classify


class ConstantsMatchTheContract(unittest.TestCase):
    def test_defaults(self):
        d = CONTRACT["defaults"]
        pairs = {
            "flush_size": contract.FLUSH_SIZE, "flush_interval_seconds": contract.FLUSH_INTERVAL_SECONDS,
            "max_retries": contract.MAX_RETRIES, "close_timeout_seconds": contract.CLOSE_TIMEOUT_SECONDS,
            "request_timeout_seconds": contract.REQUEST_TIMEOUT_SECONDS, "max_batch_events": contract.MAX_BATCH_EVENTS,
            "max_batch_bytes": contract.MAX_BATCH_BYTES, "max_payload_bytes": contract.MAX_PAYLOAD_BYTES,
            "max_response_bytes": contract.MAX_RESPONSE_BYTES, "clock_warn_seconds": contract.CLOCK_WARN_SECONDS,
            "clock_remeasure_seconds": contract.CLOCK_REMEASURE_SECONDS,
            "clock_check_seconds": contract.CLOCK_CHECK_SECONDS,
            "clock_check_retry_seconds": contract.CLOCK_CHECK_RETRY_SECONDS,
            "clock_too_far_seconds": contract.CLOCK_TOO_FAR_SECONDS,
            "clock_max_round_trip_seconds": contract.CLOCK_MAX_ROUND_TRIP_SECONDS,
            "plan_probe_seconds": contract.PLAN_PROBE_SECONDS,
            "rate_limit_fallback_seconds": contract.RATE_LIMIT_FALLBACK_SECONDS,
            "retry_after_max_seconds": contract.RETRY_AFTER_MAX_SECONDS,
            "usage_warning_repeat_seconds": contract.USAGE_WARNING_REPEAT_SECONDS,
            "unit_creation_delay_seconds": contract.UNIT_CREATION_DELAY_SECONDS,
            "unit_creation_min_gap_seconds": contract.UNIT_CREATION_MIN_GAP_SECONDS,
            "unit_creation_max_ids": contract.UNIT_CREATION_MAX_IDS,
            "unit_creation_max_pending": contract.UNIT_CREATION_MAX_PENDING,
            "unit_creation_text_max_chars": contract.UNIT_CREATION_TEXT_MAX_CHARS,
            "jitter_low": contract.JITTER_LOW, "jitter_high": contract.JITTER_HIGH,
        }
        for name, value in pairs.items():
            self.assertEqual(d[name], value, name)
        self.assertEqual(tuple(d["backoff_seconds"]), contract.BACKOFF_SECONDS)
        self.assertEqual(set(d), set(pairs) | {"backoff_seconds"})

    def test_event_rules(self):
        e = CONTRACT["event"]
        self.assertEqual(e["event_type_pattern"], "^" + contract.EVENT_TYPE_REGEX + "$")
        self.assertEqual(e["event_id_pattern"], "^" + contract.EVENT_ID_REGEX + "$")
        self.assertEqual(e["device_id_max_bytes"], contract.DEVICE_ID_MAX_BYTES)
        self.assertEqual(e["max_future_seconds"], contract.MAX_FUTURE_SECONDS)
        self.assertEqual(e["max_past_seconds"], contract.MAX_PAST_SECONDS)
        self.assertEqual(tuple(e["reserved_payload_keys"]), contract.RESERVED_PAYLOAD_KEYS)
        self.assertEqual(e["session_event_type"], contract.SESSION_EVENT_TYPE)
        self.assertEqual(CONTRACT["key"]["pattern"], "^" + contract.KEY_REGEX + "$")
        self.assertEqual(CONTRACT["key"]["header"], contract.KEY_HEADER)
        self.assertEqual(CONTRACT["endpoints"], {"single": contract.PATH_SINGLE, "batch": contract.PATH_BATCH,
                                                 "time": contract.PATH_TIME,
                                                 "unit_creations": contract.PATH_UNIT_CREATIONS})

    def test_status_table(self):
        expected = [(row["status"], row.get("code"), row["action"], row["state"]) for row in CONTRACT["status_table"]]
        # The SDK adds status-only rows for 401/402/403/413/429 so an unknown code on those
        # statuses behaves like the known ones; every row of the contract must be present.
        for row in expected:
            self.assertIn(row, STATUS_TABLE)
        for row in STATUS_TABLE:
            if row not in expected:
                self.assertIsNone(row[1], "an extra row must be a status-only fallback: %r" % (row,))
        self.assertEqual(CONTRACT["states"], ["running", "paused_rate", "paused_plan", "halted", "closed"])
        self.assertEqual(CONTRACT["batch_error_codes"], {"VALIDATION_FAILED": "drop", "INTERNAL_ERROR": "drop", "QUEUE_FULL": "requeue"})

    def test_answers_without_a_code(self):
        rule = CONTRACT["answers_without_a_code"]
        self.assertEqual({k: v for k, v in rule.items() if k != "note"}, {
            "from_status": transport.WITHOUT_CODE_FROM_STATUS, "to_status": transport.WITHOUT_CODE_TO_STATUS,
            "except": list(transport.WITHOUT_CODE_EXCEPT), "action": "retry", "state": "running"})
        table = {}
        for row in CONTRACT["status_table"]:
            table.setdefault(row["status"], (row["action"], row["state"]))
        for status in range(rule["from_status"], rule["to_status"] + 1):
            got = transport.classify(status, {}, b"<html>", True, 2)
            expected = table[status] if status in rule["except"] else (rule["action"], rule["state"])
            self.assertEqual((got.action, got.state, got.code), expected + ("HTTP_%d" % status,), status)
        for status in (rule["from_status"] - 1, 307):
            got = transport.classify(status, {}, b'{"error":{"code":"X"}}', True, 1)
            self.assertEqual(got.action, "halt", "outside the rule")


class Validation(unittest.TestCase):
    def check(self, case):
        now = 1_800_000_000.0
        moment = None
        if "event_time_offset_seconds" in case:
            moment = datetime.fromtimestamp(now + case["event_time_offset_seconds"], tz=timezone.utc)
        try:
            event.check_identity(case["event_type"], case["device_id"])
            event.check_event_time(moment, now)
            event.encode_payload(case["payload"])
        except event.EventValidationError as err:
            return {"ok": False, "field": err.field, "reason": err.reason}
        return {"ok": True}

    def test_vectors(self):
        for case in VECTORS["validation"]:
            with self.subTest(case["name"]):
                self.assertEqual(self.check(case), case["expect"])

    def test_reserved_keys_are_dropped_not_overwritten_in_place(self):
        import json
        for case in VECTORS["reserved_payload_keys"]:
            with self.subTest(case["name"]):
                self.assertEqual(json.loads(event.encode_payload(case["payload"])), case["kept"])

    def test_stamp(self):
        import json
        for case in VECTORS["stamp"]:
            with self.subTest(case["name"]):
                raw = event.encode_payload(case["payload"])
                stamped = json.loads(event.stamp_payload(raw, case["seq"], case["boot_id"]))
                self.assertEqual(stamped, case["expect"])

    def test_nan_and_unserialisable_payloads_are_refused(self):
        for bad in ({"a": float("nan")}, {"a": float("inf")}, {"a": object()}, {"a": {1, 2}}, {("t",): 1}):
            with self.subTest(repr(bad)):
                with self.assertRaises(event.EventValidationError):
                    event.encode_payload(bad)

    def test_circular_and_deep_payloads_are_refused_not_crashing(self):
        loop = {}
        loop["self"] = loop
        with self.assertRaises(event.EventValidationError):
            event.encode_payload(loop)
        deep = current = {}
        for _ in range(200000):
            current["x"] = {}
            current = current["x"]
        with self.assertRaises(event.EventValidationError):
            event.encode_payload(deep)

    def test_naive_event_time_is_refused(self):
        with self.assertRaises(event.EventValidationError) as ctx:
            event.check_event_time(datetime(2026, 1, 1), 1_800_000_000.0)
        self.assertEqual(ctx.exception.reason, "naive_datetime")

    def test_an_offset_datetime_is_converted(self):
        plus_three = timezone(timedelta(hours=3))
        when = datetime(2026, 10, 18, 12, 0, 0, tzinfo=plus_three)
        self.assertEqual(event.check_event_time(when, when.timestamp()), when.timestamp())

    def test_lone_surrogate_is_refused(self):
        with self.assertRaises(event.EventValidationError):
            event.encode_payload({"a": "\ud800"})

    def test_time_format_is_fixed_width_utc(self):
        self.assertEqual(event.format_time(0.0), "1970-01-01T00:00:00.000000Z")
        self.assertEqual(event.format_time(1_800_000_000.123456), "2027-01-15T08:00:00.123456Z")


class UlidAndKeys(unittest.TestCase):
    def test_encode_vectors(self):
        for case in VECTORS["ulid"]["encode"]:
            with self.subTest(case):
                out = ulid.encode(case["time_ms"], int(case["randomness_hex"], 16))
                if "expect" in case:
                    self.assertEqual(out, case["expect"])
                else:
                    self.assertTrue(out.startswith(case["expect_prefix"]))

    def test_event_id_shapes(self):
        for good in VECTORS["ulid"]["valid_ids"]:
            self.assertTrue(event.is_event_id(good), good)
        for bad in VECTORS["ulid"]["invalid_ids"]:
            self.assertFalse(event.is_event_id(bad), repr(bad))

    def test_generated_ids_are_valid_unique_and_ordered(self):
        factory = ulid.UlidFactory()
        ids = [factory.new() for _ in range(5000)]
        self.assertEqual(len(set(ids)), 5000)
        self.assertEqual(ids, sorted(ids))
        for value in ids[:50]:
            self.assertTrue(event.is_event_id(value))

    def test_ids_stay_ordered_when_the_clock_steps_back(self):
        factory = ulid.UlidFactory()
        first = factory.new(now_ms=2_000)
        second = factory.new(now_ms=1_000)
        self.assertGreater(second, first)

    def test_keys(self):
        for good in VECTORS["key"]["valid"]:
            _validate_config(good, "https://api.example.test", False)
        for bad in VECTORS["key"]["invalid"]:
            with self.subTest(repr(bad)):
                with self.assertRaises(MetricsisConfigError) as ctx:
                    _validate_config(bad, "https://api.example.test", False)
                if len(bad) > 8:
                    self.assertNotIn(bad, str(ctx.exception), "the message must not echo the key")

    def test_non_string_key(self):
        for bad in (None, 5, b"mts_k_" + b"0" * 32):
            with self.assertRaises(MetricsisConfigError):
                _validate_config(bad, "https://api.example.test", False)

    def test_endpoints(self):
        for case in VECTORS["endpoints"]["valid"]:
            with self.subTest(case["url"]):
                self.assertEqual(_validate_config(KEY, case["url"], case["insecure"])[1], case["base"])
        for case in VECTORS["endpoints"]["invalid"]:
            with self.subTest(case["url"]):
                with self.assertRaises(MetricsisConfigError):
                    _validate_config(KEY, case["url"], case["insecure"])


class Classification(unittest.TestCase):
    def test_vectors(self):
        for case in VECTORS["responses"]:
            with self.subTest(case["name"]):
                body = case["body"]
                raw = body.encode() if isinstance(body, str) else __import__("json").dumps(body).encode()
                got = classify(case["status"], case["headers"], raw, case["batch"], case["count"])
                for field, want in case["expect"].items():
                    if field == "dropped":
                        self.assertEqual([[i, c] for i, c, _ in got.dropped], want)
                    elif field == "request_id":
                        self.assertEqual(got.request_id, want)
                    elif field == "anomalies":
                        self.assertEqual(got.anomalies, want)
                    else:
                        self.assertEqual(getattr(got, field), want, field)

    def test_every_status_of_the_contract_table(self):
        for row in CONTRACT["status_table"]:
            body = b"" if row["status"] == 202 else (
                __import__("json").dumps({"error": {"code": row.get("code", "X"), "message": "m"}}).encode())
            if row["status"] == 202:
                body = b'{"data":{"accepted":1,"duplicates":0,"rejected":0,"errors":null}}'
            got = classify(row["status"], {}, body, True, 1)
            self.assertEqual((got.action, got.state), (row["action"], row["state"]), row)

    def test_a_giant_error_message_is_cut(self):
        body = ('{"error":{"code":"X","message":"%s"}}' % ("a" * 10_000)).encode()
        self.assertEqual(len(classify(400, {}, body, True, 1).message), 300)


class BackoffClockBatching(unittest.TestCase):
    def test_backoff_vectors(self):
        client = MetricsisClient(KEY, "https://api.example.test", background=False)
        for case in VECTORS["backoff"]:
            with self.subTest(case):
                client._random = lambda value=case["random"]: value
                self.assertAlmostEqual(client._backoff(case["attempt"]), case["expect_seconds"])

    def test_clock_vectors(self):
        for case in VECTORS["clock"]:
            with self.subTest(case["name"]):
                sync = clock_module.ClockSync()
                if case["offset_ms"] is not None:
                    sync.record(case["offset_ms"], 0.0)
                self.assertAlmostEqual(sync.applied_seconds(), case["applied_seconds"])

    def test_clock_check_vectors(self):
        for case in VECTORS["clock_check"]:
            with self.subTest(case["name"]):
                skew = clock_module.skew_from_time_answer(case["sent_ms"], case["received_ms"], case["body"])
                self.assertEqual(skew, case["expect"]["skew_ms"])
                if skew is not None:
                    self.assertEqual(clock_module.is_too_far(skew), case["expect"]["too_far"])
                    self.assertEqual(clock_module.zone_hint(skew), case["expect"]["zone_hint"])

    def test_clock_is_remeasured_after_an_hour(self):
        sync = clock_module.ClockSync()
        self.assertTrue(sync.needs_probe(0.0))
        sync.record(0, 100.0)
        self.assertFalse(sync.needs_probe(100.0 + 3599))
        self.assertTrue(sync.needs_probe(100.0 + 3600))

    def test_batching_vectors(self):
        class Sized:
            def __init__(self, size):
                self.size = size

        for case in VECTORS["batching"]:
            with self.subTest(case["name"]):
                buf = buffer_module.Buffer(10_000, 1 << 30)
                items = [Sized(size) for size in case["sizes"]]
                for item in items:
                    buf.append(item)
                got = []
                while len(buf):
                    got.append([items.index(e) for e in buf.take(case["max_events"], case["max_bytes"])])
                self.assertEqual(got, case["expect"])


if __name__ == "__main__":
    unittest.main()
