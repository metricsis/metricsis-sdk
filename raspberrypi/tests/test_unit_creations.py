"""The unit creation notice through DeviceClient: the watcher itself is the base
SDK's (its vectors and timing are tested there); this file proves the Pi client
feeds it the events the platform accepted, asks after the delay, logs one line,
and leaves delivery alone when the lookup fails."""

import logging
import threading
import unittest

from support import KEY, PROJECT, ScriptedPoster, accepted_batch, make_client, network_down, reply

from metricsis import contract
from metricsis_pi import DeviceClient, MetricsisRetryableError, MQTTTransport
from metricsis_pi import mqtt as mqtt_module

BASE = "https://api.example.test"
DELAY = contract.UNIT_CREATION_DELAY_SECONDS


def answer_for(*pairs):
    rows = [{"event_id": e, "event_type": "barcode_scan", "unique_id": u, "unit_id": "unit-" + u,
             "created_at": "2026-11-18T10:00:00Z"} for e, u in pairs]
    return reply(200, {"data": rows, "meta": {"request_id": "11111111-2222-3333-4444-555555555555"}})


class LogCollector(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def infos(self):
        return [r.getMessage() for r in self.records if r.levelno == logging.INFO]


def make_logger():
    log = LogCollector()
    logger = logging.getLogger("metricsis-pi-units-%d" % id(log))
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    logger.addHandler(log)
    return logger, log


class UnitPoster(ScriptedPoster):
    """POSTs are accepted; GET unit-creations pops ``get_script`` (a Response or an
    exception) and is recorded apart from any other GET."""

    def __init__(self, *script, get_script=()):
        super().__init__(*script)
        self.get_script = list(get_script)
        self.unit_calls = []

    def get(self, url, headers, timeout):
        if contract.PATH_UNIT_CREATIONS not in url:
            return super().get(url, headers, timeout)
        self.unit_calls.append({"url": url, "headers": dict(headers), "timeout": timeout})
        step = self.get_script.pop(0) if self.get_script else reply(200, {"data": []})
        if isinstance(step, BaseException):
            raise step
        return step

    def asked_ids(self, index):
        query = self.unit_calls[index]["url"].split("?", 1)[1]
        return [part.split("=", 1)[1] for part in query.split("&")]


class TheClient(unittest.TestCase):
    def make(self, *get_script, **kwargs):
        poster = UnitPoster(get_script=get_script)
        logger, log = make_logger()
        kwargs.setdefault("session_start_event", False)
        kwargs.setdefault("clock_check", False)
        client = make_client(poster, logger=logger, **kwargs)
        return client, poster, log

    def test_delivered_events_are_asked_about_after_the_delay_and_the_line_is_logged(self):
        client, poster, log = self.make()
        sent = [client.track("barcode_scan", {"i": i}) for i in range(3)]
        client.flush()
        self.assertEqual(poster.unit_calls, [])
        client.clock.advance(DELAY - 1)
        client.flush()
        self.assertEqual(poster.unit_calls, [])
        poster.get_script.append(answer_for((sent[1], "LOT-9")))
        client.clock.advance(1)
        client.flush()
        self.assertEqual(len(poster.unit_calls), 1)
        self.assertEqual(poster.asked_ids(0), sent)
        self.assertEqual(poster.unit_calls[0]["headers"][contract.KEY_HEADER], KEY)
        self.assertEqual(log.infos(), [
            "metricsis: You sent LOT-9. It did not exist, so it was created (event_id=%s)" % sent[1]])

    def test_requeued_and_dropped_events_are_not_asked_about(self):
        errors = [{"index": 1, "code": "VALIDATION_FAILED", "message": "bad"},
                  {"index": 3, "code": "QUEUE_FULL", "message": "queue unavailable"}]
        client, poster, _ = self.make(flush_size=50)
        poster.script.append(accepted_batch(6, errors=errors))
        sent = [client.track("barcode_scan", {"i": i}) for i in range(6)]
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        client.clock.advance(DELAY)
        client.flush()  # the requeued event goes out now, so it is not yet due
        self.assertEqual(len(poster.unit_calls), 1)
        self.assertEqual(poster.asked_ids(0), [sent[0], sent[2], sent[4], sent[5]])

    def test_events_replayed_from_the_disk_queue_are_asked_about_too(self):
        import shutil
        import tempfile
        queue = tempfile.mkdtemp(prefix="mts-pi-")
        self.addCleanup(shutil.rmtree, queue, True)
        first, _, _ = self.make(queue_dir=queue, background=False)
        poster_down = first._http._poster
        poster_down.script.extend([network_down(), network_down()])  # flush() and close()'s last attempt
        sent = first.track("barcode_scan", {"i": 1})
        with self.assertRaises(MetricsisRetryableError):
            first.flush()
        first.close()
        second, poster, _ = self.make(queue_dir=queue)
        second.flush()
        second.clock.advance(DELAY)
        second.flush()
        self.assertEqual(len(poster.unit_calls), 1)
        self.assertEqual(poster.asked_ids(0), [sent])

    def test_a_failed_request_changes_nothing_in_the_client(self):
        for failure in (reply(500, {"error": {"code": "X", "message": "m"}}), network_down(),
                        reply(403, {"error": {"code": "AUTH_INSUFFICIENT_SCOPE", "message": "m"}})):
            with self.subTest(repr(failure)):
                client, poster, log = self.make(failure)
                client.track("barcode_scan", {})
                client.flush()
                client.track("barcode_scan", {})
                client.clock.advance(DELAY)
                before = client.stats()
                client.flush()
                self.assertEqual(len(poster.unit_calls), 1)
                self.assertEqual(client.state, "running")
                self.assertIsNone(client.last_error)
                after = client.stats()
                self.assertEqual(after["delivered"], before["delivered"] + 1)
                self.assertEqual(log.infos(), [])
                self.assertEqual([r for r in log.records if r.levelno >= logging.WARNING], [])

    def test_the_off_switch_asks_nothing(self):
        client, poster, log = self.make(unit_creation_notice=False)
        client.track("barcode_scan", {})
        client.flush()
        client.clock.advance(10_000)
        client.flush()
        client.close()
        self.assertEqual(poster.unit_calls, [])
        self.assertEqual(log.infos(), [])

    @unittest.skipIf(mqtt_module.paho is None, "paho-mqtt is not installed (the mqtt extra)")
    def test_mqtt_asks_nothing(self):
        # A broker acknowledgement is not the platform's acceptance.
        client = DeviceClient(KEY, BASE, http_poster=UnitPoster(), background=False,
                              transport=MQTTTransport("broker.example", 42, PROJECT, "pi-1"))
        self.addCleanup(client.close)
        self.assertIsNone(client._units)

    def test_no_request_after_close(self):
        client, poster, _ = self.make()
        client.track("barcode_scan", {})
        client.flush()
        client.close()
        client.clock.advance(10_000)
        client._poll_units()
        self.assertEqual(poster.unit_calls, [])

    def test_a_poster_without_get_makes_no_request_and_no_fuss(self):
        class PostOnly:
            def __init__(self):
                self.posts = 0

            def post(self, url, headers, body, timeout):
                self.posts += 1
                return accepted_batch(1)

        poster = PostOnly()
        client = make_client(poster, session_start_event=False, clock_check=False)
        client.track("barcode_scan", {})
        client.flush()
        client.clock.advance(10_000)
        client.flush()
        self.assertEqual(poster.posts, 1)

    def test_the_key_is_in_no_log_line_and_no_url(self):
        client, poster, log = self.make()
        event_id = client.track("barcode_scan", {})
        client.flush()
        poster.get_script.append(answer_for((event_id, "LOT-1")))
        client.clock.advance(DELAY)
        client.flush()
        client.close()
        self.assertTrue(log.records)
        for record in log.records:
            self.assertNotIn(KEY, record.getMessage())
            self.assertNotIn(KEY, repr(record.args))
        for call in poster.unit_calls:
            self.assertNotIn(KEY, call["url"])

    def test_the_option_is_on_by_default(self):
        client, _, _ = self.make()
        self.assertIsNotNone(client._units)

    def test_the_background_thread_asks_without_a_flush_call(self):
        # Real clock and a short delay: the thread's own wake-up makes the request.
        seen = threading.Event()

        class Signalling(UnitPoster):
            def get(self, url, headers, timeout):
                out = super().get(url, headers, timeout)
                if contract.PATH_UNIT_CREATIONS in url:
                    seen.set()
                return out

        original = contract.UNIT_CREATION_DELAY_SECONDS
        contract.UNIT_CREATION_DELAY_SECONDS = 0.05
        try:
            poster = Signalling()
            client = DeviceClient(KEY, BASE, http_poster=poster, session_start_event=False,
                                  clock_check=False, flush_interval=0.05, device_id="pi-1")
            client.track("barcode_scan", {})
            self.assertTrue(seen.wait(5.0), "the background thread never asked")
            client.close()
        finally:
            contract.UNIT_CREATION_DELAY_SECONDS = original
        self.assertEqual(len(poster.unit_calls), 1)


if __name__ == "__main__":
    unittest.main()
