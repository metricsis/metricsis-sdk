"""DeviceClient offline: the shared contract's vectors, the disk spill and
replay, the states, the clock, MQTT's wire form, and the key staying secret."""

import contextlib
import io
import json
import logging
import os
import shutil
import ssl
import tempfile
import unittest
from datetime import datetime, timezone

from support import (CONTRACT, KEY, PROJECT, VECTORS, FakeClock, ScriptedPoster, accepted_batch,
                     make_client, network_down, refusal, reply)

from metricsis import contract
from metricsis.event import BufferedEvent
from metricsis_pi import (DeviceClient, MetricsisAuthError, MetricsisConfigError, MetricsisPlanLimitError,
                          MetricsisRetryableError, MQTTTransport)
from metricsis_pi import mqtt as mqtt_module
from metricsis_pi.outcome import SendOutcome, all_retry
from metricsis_pi.web import PiHTTP
from metricsis_pi.topic import (TopicError, build_topic, check_device_id, check_project_id, check_tenant_id,
                                wire_message)


def temp_dir(case):
    path = tempfile.mkdtemp(prefix="mts-pi-")
    case.addCleanup(shutil.rmtree, path, True)
    return path


def sent_numbers(poster):
    return [e["payload"]["n"] for e in poster.events_sent() if "n" in e["payload"]]


class ResponseVectors(unittest.TestCase):
    """Every batch response vector of contract/, through the whole client."""

    def test_every_batch_vector(self):
        for vector in VECTORS["responses"]:
            if not vector.get("batch"):
                continue  # the single endpoint is not used by this SDK
            with self.subTest(vector["name"]):
                self._run(vector)

    def _run(self, vector):
        count = vector["count"]
        expect = vector["expect"]
        body = vector["body"]
        response = reply(vector["status"], body if body is not None else b"", vector.get("headers"))
        poster = ScriptedPoster(response, *([response] * 20 if expect["action"] == "split" else []))
        rejected = []
        client = make_client(poster, queue_dir=temp_dir(self), session_start_event=False, clock_check=False,
                             on_rejected=lambda event, info: rejected.append(info.code))
        for i in range(count):
            client.track("reading", {"n": i})
        try:
            client.flush()
        except (MetricsisAuthError, MetricsisPlanLimitError, MetricsisRetryableError):
            pass
        stats = client.stats()
        action = expect["action"]
        if action == "deliver":
            requeue, dropped = expect.get("requeue", []), expect.get("dropped", [])
            self.assertEqual(sorted(rejected), sorted(code for _, code in dropped))
            self.assertEqual(stats["delivered"], count - len(requeue) - len(dropped))
            self.assertEqual(stats["queued"] + stats["buffered"], len(requeue))
            self.assertEqual(client.state, "running")
        elif action == "retry":
            self.assertEqual(stats["delivered"], 0)
            self.assertEqual(stats["queued"], count)  # spilled, not lost
            self.assertEqual(client.state, "running")
        elif action == "drop":
            self.assertEqual(len(rejected), count)
            self.assertEqual(stats["queued"] + stats["buffered"], 0)
        elif action == "split":
            sizes = [len(json.loads(call["body"])["events"]) for call in poster.calls]
            self.assertEqual(sizes[0], count)
            if count == 1:
                self.assertEqual(rejected, [expect.get("code", "PAYLOAD_TOO_LARGE")])  # a single event is dropped
            else:
                self.assertGreater(len(sizes), 1)
        else:
            state = {"halt": "halted", "pause_plan": "paused_plan", "pause_rate": "paused_rate"}[action]
            self.assertEqual(client.state, state)
            self.assertEqual(stats["queued"], count)
            if "retry_after" in expect:
                self.assertAlmostEqual(client._resume_at - client.clock.mono, expect["retry_after"])
            if "code" in expect:
                self.assertEqual(client.last_error.code, expect["code"])
        client.close(timeout=0)

    def test_split_follows_the_contract_halves(self):
        for vector in VECTORS["splitting"]:
            with self.subTest(vector["name"]):
                poster = ScriptedPoster(refusal(413, "PAYLOAD_TOO_LARGE"))
                client = make_client(poster, session_start_event=False, clock_check=False)
                for i in range(vector["count"]):
                    client.track("reading", {"n": i})
                client.flush()
                halves = [[e["payload"]["n"] for e in json.loads(call["body"])["events"]] for call in poster.calls[1:]]
                self.assertEqual(halves, vector["expect"])
                client.close(timeout=0)

    def test_validation_vectors_at_track(self):
        client = make_client(session_start_event=False)
        for vector in VECTORS["validation"]:
            if not isinstance(vector.get("device_id"), str):
                continue
            with self.subTest(vector["name"]):
                when = None
                if "event_time_offset_seconds" in vector:
                    when = datetime.fromtimestamp(client.clock.wall + vector["event_time_offset_seconds"], tz=timezone.utc)
                result = client.track(vector["event_type"], vector.get("payload"), device_id=vector["device_id"],
                                      event_time=when)
                self.assertEqual(result is not None, vector["expect"]["ok"])
        client.close(timeout=0)

    def test_the_contract_key_pattern_is_enforced(self):
        self.assertEqual(CONTRACT["key"]["pattern"], "^" + contract.KEY_REGEX + "$")
        for bad in ("", "mts_k_short", KEY.upper(), "mts_x_" + "0" * 32):
            with self.assertRaises(MetricsisConfigError):
                DeviceClient(bad, background=False)


class DiskSpillAndReplay(unittest.TestCase):
    def test_a_failed_batch_is_spilled_and_sent_first_next_time(self):
        queue = temp_dir(self)
        poster = ScriptedPoster(network_down())
        client = make_client(poster, queue_dir=queue, session_start_event=False, clock_check=False)
        for i in range(3):
            client.track("reading", {"n": i})
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        self.assertEqual(client.stats()["queued"], 3)
        self.assertEqual(client.stats()["spilled"], 3)
        client.track("reading", {"n": 3})
        client.clock.advance(5)  # the backoff is over
        client.flush()
        # The disk (older) went first, then memory.
        self.assertEqual(sent_numbers(poster), [0, 1, 2, 0, 1, 2, 3])
        self.assertEqual(client.stats()["replayed"], 3)
        self.assertEqual(client.stats()["queued"], 0)
        client.close()

    def test_one_event_over_the_queue_cap_is_dropped_alone_and_said(self):
        # The large event is the newest, and before the
        # fix the cap emptied the whole queue for it.
        queue = temp_dir(self)
        poster = ScriptedPoster(network_down())
        client = make_client(poster, queue_dir=queue, queue_max_bytes=4096, session_start_event=False,
                             clock_check=False)
        for i in range(3):
            client.track("reading", {"n": i})
        client.track("reading", {"n": 3, "pad": "x" * 6000})
        with self.assertLogs("metricsis", level="WARNING") as logged:
            with self.assertRaises(MetricsisRetryableError):
                client.flush()
        stats = client.stats()
        self.assertEqual(stats["queued"], 3)
        self.assertEqual(stats["dropped_oversize"], 1)
        self.assertEqual(stats["dropped_overflow"], 0)
        self.assertEqual(stats["spilled"], 3)
        self.assertTrue(any("queue_max_bytes" in line for line in logged.output), logged.output)
        client.clock.advance(5)
        client.flush()
        self.assertEqual(sent_numbers(poster)[-3:], [0, 1, 2])  # the rest still go, in order
        client.close(timeout=0)

    def test_a_failed_send_from_disk_keeps_the_events_on_disk(self):
        queue = temp_dir(self)
        first = make_client(ScriptedPoster(*[network_down()] * 3), queue_dir=queue, session_start_event=False,
                            clock_check=False)
        for i in range(3):
            first.track("reading", {"n": i})
        first.close(timeout=0)
        poster = ScriptedPoster(network_down(), refusal(503, "QUEUE_FULL"))
        client = make_client(poster, queue_dir=queue, session_start_event=False, clock_check=False)
        for _ in range(2):
            with self.assertRaises(MetricsisRetryableError):
                client.flush()
            client.clock.advance(5)
            self.assertEqual(client.stats()["queued"], 3)
        client.flush()
        self.assertEqual(sent_numbers(poster), [0, 1, 2] * 3)
        self.assertEqual(client.stats()["queued"], 0)
        client.close()

    def test_close_writes_memory_to_disk_and_the_next_start_sends_it_with_its_time(self):
        queue = temp_dir(self)
        clock = FakeClock()
        first = make_client(ScriptedPoster(*[network_down()] * 5), clock=clock, queue_dir=queue,
                            session_start_event=False, clock_check=False)
        first.track("reading", {"n": 0})
        happened = clock.wall
        first.close(timeout=1)
        clock.advance(3600)  # an hour later
        poster = ScriptedPoster()
        second = make_client(poster, clock=clock, queue_dir=queue, session_start_event=False, clock_check=False)
        self.assertEqual(second.stats()["queued"], 1)
        second.flush()
        event = poster.events_sent()[0]
        self.assertEqual(_epoch(event["event_time"]), happened)
        second.close()

    def test_partial_delivery_from_disk_does_not_resend_what_went_through(self):
        queue = temp_dir(self)
        failing = make_client(ScriptedPoster(*[network_down()] * 5), queue_dir=queue, session_start_event=False,
                              clock_check=False)
        for i in range(3):
            failing.track("reading", {"n": i})
        failing.close(timeout=0)
        partial = accepted_batch(3, errors=[{"index": 1, "code": "QUEUE_FULL", "message": "queue unavailable"}])
        poster = ScriptedPoster(partial)
        client = make_client(poster, queue_dir=queue, session_start_event=False, clock_check=False)
        with self.assertRaises(MetricsisRetryableError):
            client.flush()  # the one the platform asked for again waits for the next cycle
        self.assertEqual(client.stats()["queued"], 1)
        client.flush()
        self.assertEqual(sent_numbers(poster), [0, 1, 2, 1])
        client.close()

    def test_without_a_queue_failed_events_stay_in_memory(self):
        poster = ScriptedPoster(network_down())
        client = make_client(poster, session_start_event=False, clock_check=False)
        client.track("reading", {"n": 0})
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        self.assertEqual(client.stats()["buffered"], 1)
        client.clock.advance(5)
        client.flush()
        self.assertEqual(sent_numbers(poster), [0, 0])
        client.close()

    def test_a_halted_client_keeps_queueing_and_sends_nothing(self):
        queue = temp_dir(self)
        poster = ScriptedPoster(refusal(401, "AUTH_INVALID_API_KEY", "The API key is invalid"))
        client = make_client(poster, queue_dir=queue, session_start_event=False, clock_check=False)
        client.track("reading", {"n": 0})
        with self.assertRaises(MetricsisAuthError):
            client.flush()
        for i in range(1, 4):
            client.track("reading", {"n": i})
        with self.assertRaises(MetricsisAuthError):
            client.flush()
        self.assertEqual(len(poster.calls), 1)
        client.close(timeout=1)
        self.assertEqual(client.stats()["queued"], 4)

    def test_rate_limit_waits_retry_after_and_drops_nothing(self):
        poster = ScriptedPoster(refusal(429, "ING_RATE_LIMITED", headers={"Retry-After": "7"}))
        client = make_client(poster, queue_dir=temp_dir(self), session_start_event=False, clock_check=False)
        client.track("reading", {"n": 0})
        with self.assertRaises(MetricsisPlanLimitError):
            client.flush()
        client.clock.advance(6)
        with self.assertRaises(MetricsisPlanLimitError):
            client.flush()
        self.assertEqual(len(poster.calls), 1)
        client.clock.advance(1.5)
        client.flush()
        self.assertEqual(client.state, "running")
        self.assertEqual(sent_numbers(poster), [0, 0])
        client.close()

    def test_quota_pauses_for_an_hour_and_surfaces_once(self):
        stream = io.StringIO()
        logger = logging.getLogger("pi-test-quota")
        logger.addHandler(logging.StreamHandler(stream))
        logger.setLevel(logging.INFO)
        poster = ScriptedPoster(*[refusal(402, "PLAN_LIMIT_REACHED", "Monthly event limit reached")] * 3)
        client = make_client(poster, queue_dir=temp_dir(self), session_start_event=False, clock_check=False,
                             logger=logger)
        client.track("reading", {"n": 0})
        for _ in range(3):
            with self.assertRaises(MetricsisPlanLimitError):
                client.flush()
        self.assertEqual(len(poster.calls), 1)
        client.clock.advance(contract.PLAN_PROBE_SECONDS)
        with self.assertRaises(MetricsisPlanLimitError):
            client.flush()
        self.assertEqual(len(poster.calls), 2)
        self.assertEqual(stream.getvalue().count("PLAN_LIMIT_REACHED"), 1)
        client.close(timeout=0)

    def test_usage_warning_reaches_the_hook(self):
        warnings = []
        poster = ScriptedPoster(reply(202, {"data": {"accepted": 1, "rejected": 0, "errors": None}},
                                      {"X-Usage-Warning": "80% of the monthly event quota used"}))
        client = make_client(poster, session_start_event=False, clock_check=False, on_usage_warning=warnings.append)
        client.track("reading", {"n": 0})
        client.flush()
        self.assertEqual(warnings, ["80% of the monthly event quota used"])
        client.close()


class Clock(unittest.TestCase):
    def test_the_time_endpoint_offset_is_applied_to_every_event(self):
        poster = ScriptedPoster(offset_ms=7_200_000)  # the device is two hours behind
        client = make_client(poster, session_start_event=False)
        client.track("reading", {"n": 0})
        tracked = client.clock.wall
        client.flush()
        self.assertEqual(poster.gets[0]["url"], "https://api.example.test/v1/time")
        self.assertEqual(poster.gets[0]["headers"], {"Accept": "application/json"})  # no key, no custom header
        self.assertEqual(_epoch(poster.events_sent()[0]["event_time"]), tracked + 7200)
        self.assertEqual(client.stats()["clock_source"], "server")
        client.close()

    def test_a_small_offset_is_not_applied(self):
        poster = ScriptedPoster(offset_ms=1500)
        client = make_client(poster, session_start_event=False)
        client.track("reading", {"n": 0})
        tracked = client.clock.wall
        client.flush()
        self.assertEqual(_epoch(poster.events_sent()[0]["event_time"]), tracked)
        client.close()

    def test_an_unreachable_time_endpoint_asks_again_later_not_per_batch(self):
        poster = ScriptedPoster(offset_ms=None)
        client = make_client(poster, session_start_event=False)
        for i in range(3):
            client.track("reading", {"n": i})
            client.flush()
        self.assertEqual(len(poster.gets), 1)
        client.clock.advance(contract.CLOCK_CHECK_RETRY_SECONDS)
        client.track("reading", {"n": 9})
        client.flush()
        self.assertEqual(len(poster.gets), 2)
        client.close()


class ClockWarning(unittest.TestCase):
    """One warning per check when the clock is over five minutes off,
    naming the direction; a smaller skew is corrected silently."""

    @contextlib.contextmanager
    def no_logs(self, logger, level):
        """assertNoLogs, which Python 3.9 does not have."""
        records = []
        handler = logging.Handler(getattr(logging, level) if isinstance(level, str) else level)
        handler.emit = records.append
        target = logging.getLogger(logger)
        target.addHandler(handler)
        try:
            yield
        finally:
            target.removeHandler(handler)
        self.assertEqual([record.getMessage() for record in records], [])

    def _flush_once(self, client):
        client.track("reading", {"n": 0})
        client.flush()

    def test_a_clock_hours_behind_warns_once_per_check_and_says_so(self):
        poster = ScriptedPoster(offset_ms=3 * 3_600_000)  # the device is three hours behind
        client = make_client(poster, session_start_event=False)
        with self.assertLogs("metricsis", level="WARNING") as logs:
            self._flush_once(client)
            self._flush_once(client)  # the same check still stands: no second request, no second line
            self.assertEqual(len(poster.gets), 1)
            client.clock.advance(contract.CLOCK_CHECK_SECONDS)
            self._flush_once(client)  # the next check warns again
        lines = [line for line in logs.output if "clock" in line]
        self.assertEqual(len(lines), 2)
        self.assertIn("or its time zone is 3 hours behind the platform's", lines[0])
        self.assertNotIn(KEY, "".join(logs.output))
        client.close()

    def test_a_clock_ahead_says_ahead(self):
        client = make_client(ScriptedPoster(offset_ms=-20 * 60_000), session_start_event=False)
        with self.assertLogs("metricsis", level="WARNING") as logs:
            self._flush_once(client)
        self.assertIn("is 20 minutes ahead of the platform's", logs.output[0])
        self.assertNotIn("time zone", logs.output[0].split("Check")[0])
        client.close()

    def test_two_minutes_off_is_corrected_without_a_warning(self):
        poster = ScriptedPoster(offset_ms=120_000)
        client = make_client(poster, session_start_event=False)
        with self.no_logs("metricsis", level="WARNING"):
            self._flush_once(client)
        self.assertEqual(client.stats()["clock_offset_ms"], 120_000)
        client.close()

    def test_an_answer_that_cannot_be_trusted_is_no_answer(self):
        cases = {
            "a slow round trip": ScriptedPoster(offset_ms=3_600_000, get_delay=31.0),
            "a 404": ScriptedPoster(get_reply=refusal(404, "NOT_FOUND")),
            "a 429": ScriptedPoster(get_reply=refusal(429, "AUTH_RATE_LIMITED")),
            "data is not an object": ScriptedPoster(get_reply=reply(200, {"data": "x"})),
            "not JSON": ScriptedPoster(get_reply=reply(200, b"<html>")),
            "no unix_ms": ScriptedPoster(get_reply=reply(200, {"data": {"server_time": "x"}})),
            "unix_ms is a string": ScriptedPoster(get_reply=reply(200, {"data": {"unix_ms": "1800000000000"}})),
            "unix_ms is true": ScriptedPoster(get_reply=reply(200, {"data": {"unix_ms": True}})),
            "unix_ms in 1970": ScriptedPoster(get_reply=reply(200, {"data": {"unix_ms": 1}})),
            "the poster raises": ScriptedPoster(get_reply=RuntimeError("boom")),
        }
        for name, poster in cases.items():
            with self.subTest(name):
                client = make_client(poster, session_start_event=False)
                with self.no_logs("metricsis", level="WARNING"):
                    self._flush_once(client)
                self.assertEqual(client.stats()["clock_source"], "device")
                self.assertEqual(len(poster.events_sent()), 1)  # nothing was held back
                client.close()

    def test_the_check_is_not_made_while_closing_or_with_nothing_to_send(self):
        poster = ScriptedPoster(offset_ms=3_600_000)
        client = make_client(poster, session_start_event=False)
        client.flush()
        self.assertEqual(poster.gets, [])
        client.close()


class FakeInfo:
    def __init__(self, ok):
        self.ok = ok

    def wait_for_publish(self, timeout):
        pass

    def is_published(self):
        return self.ok


class FakePaho:
    def __init__(self, confirm=True):
        self.published = []
        self.confirm = confirm

    def disconnect(self):
        pass

    def loop_stop(self):
        pass

    def publish(self, topic, payload, qos):
        self.published.append((topic, payload, qos))
        ok = self.confirm(len(self.published) - 1) if callable(self.confirm) else self.confirm
        return FakeInfo(ok)


def mqtt_transport(fake, **kwargs):
    transport = MQTTTransport("broker.example", 42, PROJECT, "pi-mq", **kwargs)
    transport._ensure_connected = lambda *args: True
    transport._client = fake
    transport._connected.set()
    return transport


@unittest.skipIf(mqtt_module.paho is None, "paho-mqtt is not installed (the mqtt extra)")
class MQTT(unittest.TestCase):
    def test_wire_form_topic_and_qos(self):
        fake = FakePaho()
        client = make_client(transport=mqtt_transport(fake), device_id=None, session_start_event=False,
                             clock_check=False)
        first_id = client.track("temp_reading", {"temp_c": 21.4, "probe": {"id": "t1"}})
        second_id = client.track("temp_reading", {"temp_c": 21.5}, device_id="pi-other")
        client.flush()
        (topic1, body1, qos1), (topic2, body2, _) = fake.published
        self.assertEqual(topic1, "metricsis/42/%s/pi-mq/events" % PROJECT)
        self.assertEqual(topic2, "metricsis/42/%s/pi-other/events" % PROJECT)
        self.assertEqual(qos1, 1)
        message = json.loads(body1)
        self.assertEqual(set(message), {"event_id", "t", "event_time", "d"})
        self.assertEqual(message["event_id"], first_id)
        self.assertRegex(message["event_id"], contract.EVENT_ID_REGEX)
        self.assertEqual(json.loads(body2)["event_id"], second_id)
        self.assertNotEqual(first_id, second_id)
        self.assertEqual(message["t"], "temp_reading")
        self.assertEqual(message["d"]["probe"], {"id": "t1"})
        self.assertEqual(message["d"]["_seq"], 0)
        self.assertEqual(len(message["d"]["_boot_id"]), 32)
        stats = client.stats()
        self.assertEqual(stats["handed_to_broker"], 2)
        self.assertEqual(stats["transport"], "mqtt")
        client.close()

    def test_a_missing_puback_keeps_only_that_event(self):
        fake = FakePaho(confirm=lambda i: i != 1)
        client = make_client(transport=mqtt_transport(fake), queue_dir=temp_dir(self), session_start_event=False,
                             clock_check=False)
        for i in range(3):
            client.track("reading", {"n": i})
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        self.assertEqual(client.stats()["handed_to_broker"], 2)
        self.assertEqual(client.stats()["queued"], 1)
        fake.confirm = True
        client.clock.advance(5)
        client.flush()
        self.assertEqual([json.loads(p)["d"]["n"] for _, p, _ in fake.published], [0, 1, 2, 1])
        client.close()

    def test_a_message_over_the_packet_limit_is_dropped_alone_and_the_queue_goes_on(self):
        # The broker closes the connection on a
        # packet over its limit, so the message held the queue's head and read
        # as a refused topic. Now it is measured first and dropped alone.
        fake = FakePaho()
        rejected = []
        client = make_client(transport=mqtt_transport(fake, max_packet_size=4096), queue_dir=temp_dir(self),
                             session_start_event=False, clock_check=False,
                             on_rejected=lambda event, error: rejected.append(error.code))
        client.track("reading", {"n": 0})
        client.track("reading", {"n": 1, "pad": "x" * 5000})
        client.track("reading", {"n": 2})
        with self.assertLogs("metricsis", level="WARNING") as logged:
            client.flush()
        self.assertEqual([json.loads(p)["d"]["n"] for _, p, _ in fake.published], [0, 2])
        self.assertEqual(rejected, ["SDK_MQTT_MESSAGE_TOO_LARGE"])
        stats = client.stats()
        self.assertEqual(stats["mqtt_too_large"], 1)
        self.assertEqual(stats["rejected"], 1)
        self.assertEqual(stats["queued"], 0)
        self.assertEqual(stats["mqtt_topic_refusals"], 0)
        self.assertEqual(client.state, "running")
        self.assertNotIn("SDK_MQTT_TOPIC_REFUSED", "\n".join(logged.output))
        self.assertTrue(any("max_packet_size=4096" in line for line in logged.output), logged.output)
        client.close()

    def test_the_packet_size_counts_the_whole_publish(self):
        from metricsis_pi.mqtt import publish_packet_size
        # 1 header byte, 1 length byte, 2+5 topic, 2 packet id, 3 message.
        self.assertEqual(publish_packet_size("a/b/c", b"xyz"), 1 + 1 + 7 + 2 + 3)
        self.assertEqual(publish_packet_size("t", b"x" * 200), 1 + 2 + 3 + 2 + 200)
        for bad in (0, 1023, True, "4096", 1 << 29):
            with self.assertRaises(MetricsisConfigError, msg=repr(bad)):
                MQTTTransport("broker.example", 42, PROJECT, "pi", max_packet_size=bad)

    def test_a_resend_after_a_missing_puback_carries_the_same_event_id(self):
        fake = FakePaho(confirm=lambda i: i != 0)
        client = make_client(transport=mqtt_transport(fake), queue_dir=temp_dir(self), session_start_event=False,
                             clock_check=False)
        event_id = client.track("reading", {"n": 0})
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        fake.confirm = True
        client.clock.advance(5)
        client.flush()
        ids = [json.loads(p)["event_id"] for _, p, _ in fake.published]
        self.assertEqual(ids, [event_id, event_id])
        client.close()

    def test_a_resend_after_a_restart_carries_the_same_event_id(self):
        queue = temp_dir(self)
        down = FakePaho(confirm=False)
        first = make_client(transport=mqtt_transport(down), queue_dir=queue, session_start_event=False,
                            clock_check=False)
        event_id = first.track("reading", {"n": 0})
        with self.assertRaises(MetricsisRetryableError):
            first.flush()
        first.close(timeout=0)
        self.assertEqual(json.loads(down.published[0][1])["event_id"], event_id)
        fake = FakePaho()
        second = make_client(transport=mqtt_transport(fake), queue_dir=queue, session_start_event=False,
                             clock_check=False)
        self.assertEqual(second.stats()["queued"], 1)
        second.flush()
        self.assertEqual([json.loads(p)["event_id"] for _, p, _ in fake.published], [event_id])
        self.assertEqual(second.stats()["replayed"], 1)
        second.close()

    def test_the_clock_offset_is_applied_to_mqtt_event_times(self):
        fake = FakePaho()
        poster = ScriptedPoster(offset_ms=-3_600_000)
        client = make_client(poster, transport=mqtt_transport(fake), session_start_event=False)
        client.track("reading", {"n": 0})
        tracked = client.clock.wall
        client.flush()
        self.assertEqual(_epoch(json.loads(fake.published[0][1])["event_time"]), tracked - 3600)
        client.close()

    def test_a_refused_key_halts(self):
        transport = mqtt_transport(FakePaho())
        transport._refused_code = 0x86
        client = make_client(transport=transport, queue_dir=temp_dir(self), session_start_event=False,
                             clock_check=False)
        client.track("reading", {"n": 0})
        with self.assertRaises(MetricsisAuthError):
            client.flush()
        self.assertEqual(client.state, "halted")
        self.assertEqual(client.last_error.code, "AUTH_INVALID_API_KEY")
        client.close(timeout=0)
        self.assertEqual(client.stats()["queued"], 1)

    def test_a_device_id_that_cannot_be_a_topic_segment_is_refused_at_track(self):
        rejected = []
        client = make_client(transport=mqtt_transport(FakePaho()), session_start_event=False, clock_check=False,
                             on_rejected=lambda event, info: rejected.append(info.message))
        for bad in ("a/b", "a+b", "a#", "$SYS"):
            self.assertIsNone(client.track("reading", {}, device_id=bad))
        self.assertEqual(len(rejected), 4)
        client.close()

    def test_reconnect_delay_has_jitter_and_grows(self):
        transport = MQTTTransport("broker.example", 42, PROJECT, "pi-mq")
        transport._connect = lambda *args: False
        now = [0.0]
        transport._monotonic = lambda: now[0]
        delays = []
        for draw in (0.0, 1.0, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5):
            transport._random = lambda d=draw: d
            self.assertFalse(transport._ensure_connected())
            delays.append(transport._next_connect - now[0])
            now[0] = transport._next_connect
        self.assertEqual(delays[:3], [0.5, 3.0, 4.0])  # 1 x 0.5, 2 x 1.5, 4 x 1.0
        self.assertEqual(delays[-1], 60.0)  # capped at one minute

    def _outage(self, **options):
        """A client whose broker is unreachable until ``down[0]`` is False."""
        fake, down = FakePaho(), [True]
        transport = MQTTTransport("broker.example", 42, PROJECT, "pi-mq")

        def connect(*args):
            if down[0]:
                return False
            transport._client = fake
            transport._connected.set()
            return True

        transport._connect = connect
        client = make_client(transport=transport, device_id=None, session_start_event=False, clock_check=False,
                             **options)
        transport._monotonic = client._monotonic
        transport._random = lambda: 0.5
        return client, transport, fake, down

    def test_an_outage_has_one_delay_not_two(self):
        # The client's own backoff on top of the transport's kept it asleep for
        # half a minute after a 12 second outage.
        client, transport, fake, down = self._outage()
        client.track("reading", {"n": 1})
        for expected in (1.0, 2.0, 4.0, 8.0):
            # The second and third attempt fall inside the delay and change nothing.
            for _ in range(3):
                with self.assertRaises(MetricsisRetryableError):
                    client.flush()
                self.assertEqual(client._resume_at - client.clock.mono, expected)
            client.clock.advance(expected)
            self.assertTrue(client._sendable())
        down[0] = False
        client.flush()
        self.assertEqual(client.stats()["handed_to_broker"], 1)
        client.close()

    def test_close_right_after_an_outage_still_sends(self):
        client, transport, fake, down = self._outage()
        client.track("reading", {"n": 1})
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        down[0] = False
        client.close()  # inside the reconnect delay
        self.assertEqual(len(fake.published), 1)
        self.assertEqual(client.stats()["handed_to_broker"], 1)

    def _dropping_broker(self, accepts=lambda attempt: False):
        """A transport whose broker always takes the CONNECT and, on the
        connections ``accepts`` says no to, closes under the first publish
        without a PUBACK: EMQX's answer to a topic outside the key's grant
        (measured on 5.8.9: MQTT 3.1.1 gets a bare close, MQTT 5 a
        DISCONNECT 0x87 that paho 2.1 does not parse)."""
        from metricsis_pi._secret import _Secret
        transport = MQTTTransport("broker.example", 42, PROJECT, "pi-mq")
        transport.bind(_Secret(KEY), logging.getLogger("metricsis"))
        now = [0.0]
        transport._monotonic = lambda: now[0]
        transport._random = lambda: 0.5

        class Dropping(FakePaho):
            def __init__(self, ok):
                super().__init__(confirm=ok)

            def publish(self, topic, payload, qos):
                info = super().publish(topic, payload, qos)
                if not self.confirm:
                    transport._connected.clear()  # the broker closed the socket
                return info

        attempts = [0]

        def connect(*args):
            attempts[0] += 1
            transport._client = Dropping(accepts(attempts[0]))
            transport._connected.set()
            return True

        transport._connect = connect
        return transport, now

    def _events(self, n=1):
        client = make_client(transport=mqtt_transport(FakePaho()), session_start_event=False, clock_check=False)
        for i in range(n):
            client.track("reading", {"n": i})
        events = client._buffer.take(n, 1 << 20)
        client.close(timeout=0)
        return events

    def test_a_broker_that_drops_every_publish_is_not_reconnected_at_every_flush(self):
        # A caller's flush() skips the client's backoff, so the transport's
        # reconnect delay is the only brake (a test once measured 863
        # CONNECTs a minute on the ESP32 for the same reason).
        transport, now = self._dropping_broker()
        events = self._events()
        while now[0] < 60.0:
            transport.send(events, 0.0)
            now[0] += 0.05
        # Delays 1, 2, 4, 8, 16, 32 s: seven connections in a minute.
        self.assertLessEqual(transport.connects, 8)
        self.assertGreaterEqual(transport.connects, 5)

    def test_a_topic_the_broker_refuses_is_named_after_three_drops(self):
        transport, now = self._dropping_broker()
        events = self._events()
        codes = []
        with self.assertLogs("metricsis", level="ERROR") as logged:
            for _ in range(5):
                now[0] = max(now[0], transport._next_connect)
                outcome = transport.send(events, 0.0)
                self.assertEqual(outcome.retry, [0])
                self.assertEqual(outcome.state, "running")  # retried, not halted
                codes.append(outcome.error.code)
        self.assertEqual(codes, ["SDK_MQTT_NO_PUBACK", "SDK_MQTT_NO_PUBACK", "SDK_MQTT_TOPIC_REFUSED",
                                 "SDK_MQTT_TOPIC_REFUSED", "SDK_MQTT_TOPIC_REFUSED"])
        errors = [line for line in logged.output if line.startswith("ERROR")]
        self.assertEqual(len(errors), 1, errors)  # once per run of refusals
        self.assertIn("tenant_id or project_id", errors[0])
        self.assertIn("metricsis/42/%s/" % PROJECT, errors[0])
        self.assertEqual(transport.topic_refusals, 1)
        # Waiting out the delay says why, not "could not be reached".
        self.assertLess(now[0], transport._next_connect)
        self.assertEqual(transport.send(events, 0.0).error.code, "SDK_MQTT_TOPIC_REFUSED")

    def test_a_confirmed_message_resets_the_refusal_count_and_the_delay(self):
        # The second connection works: a platform that lost the session record
        # refuses one publish, and the reconnect authenticates afresh.
        transport, now = self._dropping_broker(accepts=lambda attempt: attempt in (2, 5))
        events = self._events()
        codes = []
        for _ in range(5):
            now[0] = max(now[0], transport._next_connect)
            transport._drop_connection()  # each send on a connection of its own
            codes.append(getattr(transport.send(events, 0.0).error, "code", None))
        self.assertEqual(codes, ["SDK_MQTT_NO_PUBACK", None, "SDK_MQTT_NO_PUBACK", "SDK_MQTT_NO_PUBACK", None])
        self.assertEqual(transport.topic_refusals, 0)
        self.assertEqual(transport._delay, 0.0)
        self.assertEqual(transport._silent_drops, 0)

    def test_an_outage_after_refusals_is_not_reported_as_one(self):
        transport, now = self._dropping_broker()
        events = self._events()
        for _ in range(3):
            now[0] = max(now[0], transport._next_connect)
            transport.send(events, 0.0)
        self.assertEqual(transport._silent_drops, 3)
        transport._connect = lambda *args: False  # the broker is gone
        now[0] = transport._next_connect
        self.assertEqual(transport.send(events, 0.0).error.code, "SDK_MQTT_UNAVAILABLE")
        self.assertEqual(transport.send(events, 0.0).error.code, "SDK_MQTT_UNAVAILABLE")  # while waiting

    def test_timeouts_must_be_finite_and_positive(self):
        for bad in (0, -1, float("nan"), float("inf"), True, "10"):
            for name in ("connect_timeout", "publish_timeout"):
                with self.assertRaises(MetricsisConfigError, msg="%s=%r" % (name, bad)):
                    MQTTTransport("broker.example", 42, PROJECT, "pi", **{name: bad})
        MQTTTransport("broker.example", 42, PROJECT, "pi", connect_timeout=0.5, publish_timeout=30)

    def test_a_connect_alone_does_not_reset_the_reconnect_delay(self):
        transport, now = self._dropping_broker()
        events = self._events()
        transport.send(events, 0.0)
        transport.send(events, 0.0)  # inside the delay: no connection
        self.assertEqual(transport.connects, 1)
        now[0] = transport._next_connect
        transport.send(events, 0.0)
        self.assertEqual(transport._delay, 2.0)  # doubled, not back to 1

    def test_tls_off_needs_an_explicit_yes_and_the_key_is_the_password(self):
        with self.assertRaises(MetricsisConfigError):
            MQTTTransport("broker.example", 42, PROJECT, "pi", tls=False)
        transport = MQTTTransport("broker.example", 42, PROJECT, "pi", tls=False, allow_insecure_mqtt=True)
        self.assertEqual(transport.port, 1883)
        self.assertEqual(MQTTTransport("broker.example", 42, PROJECT, "pi").port, 8883)
        for bad in ("mqtt://broker", "broker:8883", "", "a b"):
            with self.assertRaises(MetricsisConfigError):
                MQTTTransport(bad, 42, PROJECT, "pi")

    def test_an_own_ssl_context_is_used_as_given_and_never_with_ca_certs(self):
        import ssl
        context = ssl.create_default_context()
        with self.assertRaises(MetricsisConfigError):
            MQTTTransport("broker.example", 42, PROJECT, "pi", ssl_context=context, ca_certs="/etc/ca.pem")
        with self.assertRaises(MetricsisConfigError):
            MQTTTransport("broker.example", 42, PROJECT, "pi", ssl_context=context, tls=False,
                          allow_insecure_mqtt=True)
        with self.assertRaises(MetricsisConfigError):
            MQTTTransport("broker.example", 42, PROJECT, "pi", ssl_context="strict-off")
        transport, client = self._connect_with(ssl.SSLError(1, "unused"), ssl_context=context)
        self.assertIs(client.context, context)
        # Without one, the transport builds its own, at TLS 1.2 or later.
        transport, client = self._connect_with(ssl.SSLError(1, "unused"))
        self.assertIsNot(client.context, context)
        self.assertGreaterEqual(client.context.minimum_version, ssl.TLSVersion.TLSv1_2)

    def test_a_refused_certificate_is_logged_with_its_reason_and_no_key(self):
        import ssl
        refused = ssl.SSLCertVerificationError(1, "[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed")
        refused.verify_message = "Missing Authority Key Identifier"
        with self.assertLogs("metricsis", level="WARNING") as logs:
            self._connect_with(refused)
        line = "\n".join(logs.output)
        self.assertIn("SSLCertVerificationError: Missing Authority Key Identifier", line)
        self.assertNotIn(KEY, line)
        with self.assertLogs("metricsis", level="WARNING") as logs:
            self._connect_with(ConnectionRefusedError(111, "Connection refused"))
        self.assertIn("ConnectionRefusedError: [Errno 111] Connection refused", "\n".join(logs.output))

    def test_a_ca_file_that_cannot_be_used_is_refused_at_the_start(self):
        # It was read at the first connect: every send raised, with the events in hand.
        folder = temp_dir(self)
        empty = os.path.join(folder, "secret-name.pem")
        with open(empty, "w", encoding="ascii") as handle:
            handle.write("not a certificate: hunter2")
        for path in (os.path.join(folder, "missing.pem"), empty):
            with self.assertRaises(MetricsisConfigError) as ctx:
                MQTTTransport("broker.example", 42, PROJECT, "pi", ca_certs=path)
            self.assertIn("ca_certs", str(ctx.exception))
            self.assertNotIn("hunter2", str(ctx.exception))

    def test_a_queued_device_id_that_cannot_be_a_topic_does_not_hold_the_rest(self):
        fake = FakePaho()
        transport = mqtt_transport(fake)
        events = [BufferedEvent("01ARZ3NDEKTSV4RRFFQ69G5FA%d" % i, "reading", device, 1.8e9, b"{}")
                  for i, device in enumerate(("line/1", "pi-mq"))]
        outcome = transport.send(events, 0.0)
        self.assertEqual((outcome.delivered, [code for _, code, _ in outcome.dropped]), ([1], ["SDK_MQTT_DEVICE_ID"]))

    def test_the_callers_deadline_bounds_the_connect_and_the_wait(self):
        import ssl
        transport, client = self._connect_with(ssl.SSLError(1, "unused"), left=lambda: 2.0, last=True)
        self.assertEqual((client.connect_timeout, client.keepalive), (2.0, 2))
        transport, client = self._connect_with(ssl.SSLError(1, "unused"))
        self.assertEqual((client.connect_timeout, client.keepalive), (10.0, 60))

    def test_a_forked_child_does_not_use_the_parents_connection(self):
        class Socket:
            closed = False

            def close(self):
                self.closed = True

        fake = FakePaho()
        fake.disconnected = 0
        fake.disconnect = lambda: setattr(fake, "disconnected", fake.disconnected + 1)
        sock = Socket()
        fake.socket = lambda: sock
        transport = mqtt_transport(fake)
        before = transport.client_id
        transport.reset_after_fork()
        transport.close()
        self.assertTrue(sock.closed)
        self.assertEqual(fake.disconnected, 0, "a DISCONNECT would end the parent's session")
        self.assertIsNone(transport._client)
        self.assertNotEqual(transport.client_id, before)

    def _connect_with(self, error, left=None, last=False, **kwargs):
        """Runs one _connect against a paho stand-in whose connect raises error;
        returns the transport and the stand-in."""
        from metricsis_pi._secret import _Secret

        class Refusing:
            def __init__(self, *args, **kw):
                self.context = None

            def username_pw_set(self, username, password):
                pass

            def enable_logger(self, logger):
                pass

            def max_inflight_messages_set(self, n):
                pass

            def tls_set_context(self, context):
                self.context = context

            def connect(self, host, port, keepalive):
                self.keepalive = keepalive
                raise error

        made = []
        saved = mqtt_module.paho.Client

        def factory(*args, **kw):
            made.append(Refusing())
            return made[-1]

        mqtt_module.paho.Client = factory
        try:
            transport = MQTTTransport("broker.example", 42, PROJECT, "pi", **kwargs)
            transport.bind(_Secret(KEY), logging.getLogger("metricsis"))
            self.assertFalse(transport._connect(left, last))
        finally:
            mqtt_module.paho.Client = saved
        return transport, made[0]


class WithoutTheExtra(unittest.TestCase):
    def test_mqtt_without_paho_is_a_clear_configuration_error(self):
        saved = mqtt_module.paho
        mqtt_module.paho = None
        try:
            with self.assertRaises(MetricsisConfigError) as caught:
                MQTTTransport("broker.example", 42, PROJECT, "pi")
            self.assertIn("metricsis-raspberrypi[mqtt]", str(caught.exception))
        finally:
            mqtt_module.paho = saved

    def test_http_needs_nothing_but_the_standard_library(self):
        import subprocess
        import sys
        # -I: no site packages, so paho-mqtt cannot be found.
        code = ("import sys; sys.path[:0] = %r; import metricsis_pi; "
                "print(metricsis_pi.DeviceClient.__name__)" % sys.path[:2])
        out = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, timeout=30)
        self.assertEqual(out.stdout.strip(), "DeviceClient", out.stderr)


class Topic(unittest.TestCase):
    def test_tenant_ids(self):
        self.assertEqual(check_tenant_id(11), "11")
        self.assertEqual(check_tenant_id("11"), "11")
        for bad in ("011", "11abc", "", "-1", "0", 0, True, 1.0, "١١", 4294967296, " 11"):
            with self.assertRaises(TopicError, msg=repr(bad)):
                check_tenant_id(bad)

    def test_project_ids(self):
        self.assertEqual(check_project_id(PROJECT.upper()), PROJECT)
        for bad in ("", "not-a-uuid", PROJECT[:-1], "{%s}" % PROJECT[:-2], PROJECT.replace("-", "") + "abcd", None):
            with self.assertRaises(TopicError, msg=repr(bad)):
                check_project_id(bad)

    def test_device_ids(self):
        self.assertEqual(check_device_id("lane-1.scale"), "lane-1.scale")
        for bad in ("", "  ", "a/b", "a+", "#", "a\x00", "$x", "x" * 256, 5):
            with self.assertRaises(TopicError, msg=repr(bad)):
                check_device_id(bad)

    def test_topic_and_message(self):
        self.assertEqual(build_topic("7", PROJECT, "pi"), "metricsis/7/%s/pi/events" % PROJECT)
        event_id = "01J0Z3V4W5X6Y7Z8A9BCDEFGHJ"
        body = wire_message(event_id, "t1", 1_800_000_000.25, b'{"a":{"b":1}}')
        self.assertTrue(body.startswith(b'{"event_id":"01J0Z3V4W5X6Y7Z8A9BCDEFGHJ","t":"t1",'), body)
        message = json.loads(body)
        self.assertEqual(message, {"event_id": event_id, "t": "t1", "event_time": "2027-01-15T08:00:00.250000Z",
                                   "d": {"a": {"b": 1}}})


class Secrecy(unittest.TestCase):
    def test_the_key_appears_in_no_text(self):
        stream = io.StringIO()
        logger = logging.getLogger("pi-test-secret")
        logger.addHandler(logging.StreamHandler(stream))
        logger.setLevel(logging.DEBUG)
        poster = ScriptedPoster(network_down(), refusal(401, "AUTH_INVALID_API_KEY", "The API key is invalid"))
        client = make_client(poster, queue_dir=temp_dir(self), logger=logger)
        client.track("reading", {"n": 0})
        texts = [repr(client), str(client.stats())]
        for _ in range(2):
            try:
                client.flush()
            except Exception as err:  # noqa: BLE001
                texts.append(repr(err))
            client.clock.advance(5)
        client.close(timeout=0)
        texts += [stream.getvalue(), repr(client._key), repr(client.last_error)]
        for text in texts:
            self.assertNotIn(KEY, text)

    def test_the_transports_hold_the_key_wrapped(self):
        # A traceback with locals or an error tracker's object dump walks the
        # transports' attributes: the key is there only behind the wrapper,
        # and still goes out in the header and as the MQTT password.
        poster = ScriptedPoster(accepted_batch(1))
        holders = [make_client(poster, session_start_event=False, clock_check=False)]
        holders[0].track("reading", {"n": 0})
        holders[0].flush()
        self.assertEqual(poster.calls[0]["headers"][contract.KEY_HEADER], KEY)
        transports = [holders[0]._http]
        if mqtt_module.paho is not None:
            transport = MQTTTransport("broker.example", 42, PROJECT, "pi-mq")
            make_client(transport=transport, session_start_event=False, clock_check=False).close(timeout=0)
            transports.append(transport)
        for transport in transports:
            for name, value in vars(transport).items():
                self.assertNotEqual(value, KEY, name)
                self.assertNotIn(KEY, repr(value), name)
        holders[0].close(timeout=0)

    def test_the_disk_queue_holds_no_key(self):
        queue = temp_dir(self)
        client = make_client(ScriptedPoster(*[network_down()] * 3), queue_dir=queue)
        client.track("reading", {"n": 0})
        client.close(timeout=0)
        import os
        for name in os.listdir(queue):
            with open(os.path.join(queue, name), "rb") as handle:
                self.assertNotIn(KEY.encode(), handle.read())


class Construction(unittest.TestCase):
    def test_no_network_in_the_constructor(self):
        poster = ScriptedPoster()
        client = make_client(poster)
        self.assertEqual(poster.calls, [])
        self.assertEqual(poster.gets, [])
        client.close(timeout=0)

    def test_plain_http_needs_an_explicit_yes(self):
        with self.assertRaises(MetricsisConfigError):
            DeviceClient(KEY, "http://api.example.test", background=False)

    def test_a_queue_directory_in_use_is_refused(self):
        queue = temp_dir(self)
        first = make_client(queue_dir=queue)
        with self.assertRaises(MetricsisConfigError):
            make_client(queue_dir=queue)
        first.close(timeout=0)

    def test_track_never_raises(self):
        client = make_client()
        self.assertIsNone(client.track("bad type!", {}))
        self.assertIsNone(client.track("ok", "not a mapping"))
        self.assertIsNone(client.track("ok", {"x": float("nan")}))
        client.close(timeout=0)
        self.assertIsNone(client.track("ok", {}))

    def test_session_event_describes_the_device_once(self):
        poster = ScriptedPoster()
        client = make_client(poster, clock_check=False)
        client.track("a", {})
        client.track("b", {})
        client.flush()
        kinds = [e["event_type"] for e in poster.events_sent()]
        self.assertEqual(kinds, ["sdk_session_start", "a", "b"])
        session = poster.events_sent()[0]["payload"]
        self.assertEqual(session["sdk"]["name"], "metricsis-raspberrypi")
        self.assertEqual(session["transport"], "http")
        self.assertIn("machine", session["platform"])
        client.close()


class CaBundle(unittest.TestCase):
    """``ca_bundle`` reaches the HTTPS client, or is refused where it could not apply."""

    def test_a_bundle_that_cannot_apply_or_cannot_be_read_is_refused(self):
        folder = temp_dir(self)
        not_pem = os.path.join(folder, "not.pem")
        with open(not_pem, "w", encoding="utf-8") as handle:
            handle.write("this is not a certificate\n")
        cases = (
            (lambda: make_client(ca_bundle=not_pem), "own http_poster"),
            (lambda: DeviceClient(KEY, "http://127.0.0.1:1", allow_insecure_http=True, background=False,
                                  ca_bundle=not_pem), "http"),
            (lambda: DeviceClient(KEY, background=False, ca_bundle=os.path.join(folder, "missing.pem")),
             "cannot be read"),
            (lambda: DeviceClient(KEY, background=False, ca_bundle=not_pem), "no certificate"),
        )
        for build, why in cases:
            with self.subTest(why):
                with self.assertRaises(MetricsisConfigError) as ctx:
                    build()
                self.assertNotIn(folder, str(ctx.exception), "the path stays out of the error text")

    def test_a_readable_bundle_builds_the_https_client_with_it(self):
        cafile = ssl.get_default_verify_paths().cafile
        if not cafile or not os.path.isfile(cafile):
            self.skipTest("no system CA file to load")
        client = DeviceClient(KEY, background=False, clock_check=False, ca_bundle=cafile)
        self.addCleanup(client.close, 0)
        self.assertIsInstance(client._http._poster, PiHTTP)


class BatchTimeout(unittest.TestCase):
    def test_the_batch_timeout_grows_with_the_body(self):
        from metricsis.transport import body_timeout
        seen = []

        def record(url, headers, body, timeout):
            seen.append((len(body), timeout))
            return accepted_batch(len(json.loads(body)["events"]))

        poster = ScriptedPoster(record, record)
        client = make_client(poster, clock_check=False, session_start_event=False, request_timeout=10)
        client.track("small", {})
        client.flush()
        for i in range(10):
            client.track("large", {"i": i, "blob": "x" * 100_000})
        client.flush()
        client.close(timeout=0)
        (small_bytes, small), (large_bytes, large) = seen
        self.assertEqual(small, body_timeout(20.0, small_bytes))
        self.assertLess(small, 21, "a small body keeps about twice the request timeout")
        self.assertGreater(large_bytes, 1_000_000)
        self.assertEqual(large, body_timeout(20.0, large_bytes))
        self.assertGreater(large, 140)


class OutcomeShape(unittest.TestCase):
    def test_all_retry(self):
        outcome = all_retry(3, "halted")
        self.assertEqual(outcome.retry, [0, 1, 2])
        self.assertEqual(outcome.state, "halted")
        self.assertIsInstance(SendOutcome(), SendOutcome)
        self.assertIsInstance(BufferedEvent, type)


def _epoch(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp()


if __name__ == "__main__":
    unittest.main()
