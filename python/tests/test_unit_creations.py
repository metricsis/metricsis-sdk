"""The unit creation notice: the shared vectors (query and answers) against the pure
part, and the watcher and the client against a fake clock and a scripted GET."""

import logging
import unittest

from support import CONTRACT, KEY, VECTORS, ScriptedTransport, accepted_batch, make_client, network_down, reply

from metricsis import MetricsisClient, MetricsisRetryableError, contract
from metricsis.ulid import UlidFactory
from metricsis.unit_creations import UnitCreationWatcher, build_query, notice_line, read_answer

BASE = "https://api.example.test"
T0 = 1_800_000_000.0
DELAY = contract.UNIT_CREATION_DELAY_SECONDS
GAP = contract.UNIT_CREATION_MIN_GAP_SECONDS
UNIT_URL = BASE + contract.PATH_UNIT_CREATIONS


def answer_for(*pairs):
    """A 200 answer with one created unit per (event_id, unique_id)."""
    rows = [{"event_id": e, "event_type": "barcode_scan", "unique_id": u, "unit_id": "unit-" + u,
             "created_at": "2026-11-18T10:00:00Z"} for e, u in pairs]
    return reply(200, {"data": rows, "meta": {"request_id": "11111111-2222-3333-4444-555555555555"}})


def empty_answer():
    return reply(200, {"data": [], "meta": {"request_id": "11111111-2222-3333-4444-555555555555"}})


class LogCollector(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def lines(self):
        return [r.getMessage() for r in self.records]

    def infos(self):
        return [r.getMessage() for r in self.records if r.levelno == logging.INFO]


def make_logger():
    log = LogCollector()
    logger = logging.getLogger("metricsis-units-%d" % id(log))
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    logger.addHandler(log)
    return logger, log


class GetTransport(ScriptedTransport):
    """POSTs are accepted; GET /v1/time answers the true time; GET unit-creations
    pops ``get_script`` (a Response or an exception) and records the call."""

    def __init__(self, *script, get_script=()):
        super().__init__(*script)
        self.get_script = list(get_script)
        self.unit_calls = []

    def get(self, url, headers, timeout):
        if url.endswith(contract.PATH_TIME):
            return reply(200, {"data": {"server_time": "x", "unix_ms": int(T0 * 1000)}})
        self.unit_calls.append({"url": url, "headers": dict(headers), "timeout": timeout})
        step = self.get_script.pop(0) if self.get_script else empty_answer()
        if isinstance(step, BaseException):
            raise step
        return step

    def asked_ids(self, index):
        query = self.unit_calls[index]["url"].split("?", 1)[1]
        return [part.split("=", 1)[1] for part in query.split("&")]


class Watched:
    """A watcher with a hand-moved clock and a scripted transport."""

    def __init__(self, *get_script):
        self.transport = GetTransport(get_script=get_script)
        self.now = 1000.0
        self.logger, self.log = make_logger()
        self.watcher = UnitCreationWatcher(BASE, self.transport, lambda: KEY, self.logger,
                                           lambda: self.now, 10.0)

    def at(self, seconds):
        self.now = 1000.0 + seconds
        return self

    def poll(self, seconds=None):
        if seconds is not None:
            self.at(seconds)
        self.watcher.poll()


def ids(count):
    factory = UlidFactory()
    return [factory.new() for _ in range(count)]


class TheSharedVectors(unittest.TestCase):
    def test_the_contract_names_the_route(self):
        self.assertEqual(CONTRACT["endpoints"]["unit_creations"], contract.PATH_UNIT_CREATIONS)

    def test_query_vectors(self):
        for case in VECTORS["unit_creations"]["query"]:
            with self.subTest(case["name"]):
                self.assertEqual(build_query(case["ids"]), case["expect"])

    def test_only_well_formed_ids_reach_the_query(self):
        good = ids(1)[0]
        self.assertEqual(build_query([good, "x&event_id=y", "", "not-an-id"]), "event_id=" + good)

    def test_answer_vectors(self):
        for case in VECTORS["unit_creations"]["answers"]:
            with self.subTest(case["name"]):
                got = read_answer(case["status"], case["body"], case["asked"])
                want = case["expect"]
                self.assertEqual(got.stop, want["stop"])
                self.assertEqual(list(got.answered), want["answered"])
                self.assertEqual([{"event_id": r.event_id, "unique_id": r.unique_id, "unit_id": r.unit_id}
                                  for r in got.rows], want["rows"])
                self.assertEqual([notice_line(r) for r in got.rows], want["notices"])

    def test_answer_vectors_through_the_watcher_log_the_notices_once(self):
        for case in VECTORS["unit_creations"]["answers"]:
            with self.subTest(case["name"]):
                watched = Watched(reply(case["status"], case["body"]))
                watched.watcher.note_accepted(case["asked"])
                watched.poll(DELAY)
                self.assertEqual(len(watched.transport.unit_calls), 1)
                self.assertEqual(watched.log.lines(), case["expect"]["notices"])
                for record in watched.log.records:
                    self.assertEqual(record.levelno, logging.INFO)
                watched.watcher.note_accepted(ids(1))
                watched.poll(DELAY + 2 * GAP + DELAY)
                self.assertEqual(len(watched.transport.unit_calls), 1 if case["expect"]["stop"] else 2,
                                 "only a stop answer ends the asking")


class TheWatcher(unittest.TestCase):
    def test_nothing_is_asked_before_the_delay(self):
        watched = Watched()
        watched.watcher.note_accepted(ids(2))
        watched.poll(0)
        watched.poll(DELAY - 0.5)
        self.assertEqual(watched.transport.unit_calls, [])
        self.assertAlmostEqual(watched.watcher.due_in(), 0.5)
        watched.poll(DELAY)
        self.assertEqual(len(watched.transport.unit_calls), 1)

    def test_one_request_with_the_right_ids_the_key_in_the_header_only(self):
        watched = Watched()
        sent = ids(3)
        watched.watcher.note_accepted(sent)
        watched.poll(DELAY)
        call = watched.transport.unit_calls[0]
        self.assertEqual(call["url"], UNIT_URL + "?" + build_query(sent))
        self.assertEqual(call["headers"][contract.KEY_HEADER], KEY)
        self.assertNotIn(KEY, call["url"])
        self.assertEqual(call["timeout"], 10.0)

    def test_an_id_is_asked_once(self):
        watched = Watched()
        sent = ids(2)
        watched.watcher.note_accepted(sent)
        watched.watcher.note_accepted(sent[:1])
        watched.poll(DELAY)
        watched.watcher.note_accepted(sent[:1])
        watched.poll(DELAY + 100)
        self.assertEqual(len(watched.transport.unit_calls), 1)
        self.assertEqual(watched.transport.asked_ids(0), sent)
        self.assertEqual(watched.watcher.due_in(), float("inf"))

    def test_requests_are_at_least_the_gap_apart(self):
        watched = Watched()
        first, second = ids(2)
        watched.watcher.note_accepted([first])
        watched.at(1).watcher.note_accepted([second])
        watched.poll(DELAY)
        self.assertEqual(len(watched.transport.unit_calls), 1)
        self.assertEqual(watched.transport.asked_ids(0), [first])
        watched.poll(DELAY + 1)  # the second id is due (1 + DELAY) but the gap is not over
        self.assertEqual(len(watched.transport.unit_calls), 1)
        self.assertAlmostEqual(watched.watcher.due_in(), GAP - 1)
        watched.poll(DELAY + GAP - 0.1)
        self.assertEqual(len(watched.transport.unit_calls), 1)
        watched.poll(DELAY + GAP)
        self.assertEqual(len(watched.transport.unit_calls), 2)
        self.assertEqual(watched.transport.asked_ids(1), [second])

    def test_a_request_holds_only_ids_that_are_due(self):
        watched = Watched()
        early, late = ids(2)
        watched.watcher.note_accepted([early])
        watched.at(5).watcher.note_accepted([late])
        watched.poll(DELAY)
        self.assertEqual(watched.transport.asked_ids(0), [early])

    def test_a_request_is_cut_at_the_id_cap_oldest_first_and_the_rest_wait(self):
        watched = Watched()
        sent = ids(250)
        watched.watcher.note_accepted(sent)
        watched.poll(DELAY)
        self.assertEqual(watched.transport.asked_ids(0), sent[:100])
        watched.poll(DELAY + GAP - 1)
        self.assertEqual(len(watched.transport.unit_calls), 1)
        watched.poll(DELAY + GAP)
        self.assertEqual(watched.transport.asked_ids(1), sent[100:200])
        watched.poll(DELAY + 2 * GAP)
        self.assertEqual(watched.transport.asked_ids(2), sent[200:])
        self.assertEqual(len(watched.transport.unit_calls), 3)

    def test_at_most_the_pending_cap_is_kept_and_the_oldest_are_forgotten(self):
        watched = Watched()
        cap = contract.UNIT_CREATION_MAX_PENDING
        sent = ids(cap + 5)
        watched.watcher.note_accepted(sent)
        asked = []
        for step in range(cap // contract.UNIT_CREATION_MAX_IDS + 3):
            watched.poll(DELAY + step * GAP)
        for index in range(len(watched.transport.unit_calls)):
            asked.extend(watched.transport.asked_ids(index))
        self.assertEqual(asked, sent[5:])

    def test_a_unit_is_announced_once_ever(self):
        first, second = ids(2)
        same_unit = reply(200, {"data": [{"event_id": first, "unique_id": "LOT-1", "unit_id": "u-1"}]})
        again = reply(200, {"data": [{"event_id": second, "unique_id": "LOT-1", "unit_id": "u-1"}]})
        watched = Watched(same_unit, again)
        watched.watcher.note_accepted([first])
        watched.poll(DELAY)
        watched.watcher.note_accepted([second])
        watched.poll(DELAY + GAP + DELAY)
        self.assertEqual(len(watched.transport.unit_calls), 2)
        self.assertEqual(watched.log.lines(), [notice_line(read_answer(200, {"data": [
            {"event_id": first, "unique_id": "LOT-1", "unit_id": "u-1"}]}, [first]).rows[0])])

    def test_the_log_line_text(self):
        event_id = ids(1)[0]
        watched = Watched(answer_for((event_id, "LOT-77")))
        watched.watcher.note_accepted([event_id])
        watched.poll(DELAY)
        self.assertEqual(watched.log.lines(), [
            "metricsis: You sent LOT-77. It did not exist, so it was created (event_id=%s)" % event_id])

    def test_403_stops_for_good(self):
        watched = Watched(reply(403, {"error": {"code": "AUTH_INSUFFICIENT_SCOPE", "message": "m"}}))
        watched.watcher.note_accepted(ids(1))
        watched.poll(DELAY)
        watched.watcher.note_accepted(ids(1))
        self.assertEqual(watched.watcher.due_in(), float("inf"))
        watched.poll(DELAY + 1000)
        self.assertEqual(len(watched.transport.unit_calls), 1)
        self.assertEqual(watched.log.lines(), [])

    def test_a_server_error_or_a_network_error_drops_the_round_and_asks_later_for_others(self):
        for failure in (reply(500, {"error": {"code": "X", "message": "m"}}), reply(429, b"slow down"),
                        network_down(), RuntimeError("boom")):
            with self.subTest(repr(failure)):
                watched = Watched(failure)
                lost, next_one = ids(2)
                watched.watcher.note_accepted([lost])
                watched.poll(DELAY)
                self.assertEqual(watched.log.lines(), [])
                watched.poll(DELAY + 1000)
                self.assertEqual(len(watched.transport.unit_calls), 1, "the lost round is not retried")
                watched.watcher.note_accepted([next_one])
                watched.poll(DELAY + 1000 + DELAY)
                self.assertEqual(len(watched.transport.unit_calls), 2)
                self.assertEqual(watched.transport.asked_ids(1), [next_one])
                self.assertEqual(watched.log.lines(), [])

    def test_a_transport_without_get_does_nothing(self):
        transport = ScriptedTransport()
        logger, log = make_logger()
        clock = {"now": 1000.0}
        watcher = UnitCreationWatcher(BASE, transport, lambda: KEY, logger, lambda: clock["now"], 10.0)
        watcher.note_accepted(ids(2))
        clock["now"] += 1000
        watcher.poll()
        self.assertEqual(watcher.due_in(), float("inf"))
        self.assertEqual(transport.calls, [])
        self.assertEqual(log.lines(), [])

    def test_no_request_after_close(self):
        watched = Watched()
        watched.watcher.note_accepted(ids(2))
        watched.watcher.close()
        watched.poll(DELAY + 100)
        watched.watcher.note_accepted(ids(1))
        watched.poll(DELAY + 200)
        self.assertEqual(watched.transport.unit_calls, [])
        self.assertEqual(watched.watcher.due_in(), float("inf"))

    def test_an_answer_that_arrives_after_close_logs_nothing(self):
        event_id = ids(1)[0]
        watched = Watched(answer_for((event_id, "LOT-1")))
        real_get = watched.transport.get

        def get_then_close(url, headers, timeout):
            out = real_get(url, headers, timeout)
            watched.watcher.close()  # the client was closed while the request was out
            return out

        watched.transport.get = get_then_close
        watched.watcher.note_accepted([event_id])
        watched.poll(DELAY)
        self.assertEqual(len(watched.transport.unit_calls), 1)
        self.assertEqual(watched.log.lines(), [])


class TheClient(unittest.TestCase):
    def make(self, *get_script, **kwargs):
        transport = GetTransport(get_script=get_script)
        logger, log = make_logger()
        kwargs.setdefault("session_start_event", False)
        client = make_client(transport, logger=logger, **kwargs)
        client._time = lambda: T0
        state = {"now": 1000.0}
        client._monotonic = lambda: state["now"]
        return client, transport, state, log

    def test_delivered_events_are_asked_about_after_the_delay_and_the_line_is_logged(self):
        client, transport, state, log = self.make()
        sent = [client.track("barcode_scan", "dev-1", {"i": i}) for i in range(3)]
        client.flush()
        self.assertEqual(transport.unit_calls, [])
        state["now"] += DELAY - 1
        client.flush()
        self.assertEqual(transport.unit_calls, [])
        transport.get_script.append(answer_for((sent[1], "LOT-9")))
        state["now"] += 1
        client.flush()
        self.assertEqual(len(transport.unit_calls), 1)
        self.assertEqual(transport.asked_ids(0), sent)
        self.assertEqual(transport.unit_calls[0]["headers"][contract.KEY_HEADER], KEY)
        self.assertEqual(log.infos(), [
            "metricsis: You sent LOT-9. It did not exist, so it was created (event_id=%s)" % sent[1]])

    def test_requeued_and_dropped_events_are_not_asked_about(self):
        errors = [{"index": 1, "code": "VALIDATION_FAILED", "message": "bad"},
                  {"index": 3, "code": "QUEUE_FULL", "message": "queue unavailable"}]
        client, transport, state, _ = self.make(flush_size=50)
        transport.script.append(accepted_batch(6, errors=errors))
        sent = [client.track("barcode_scan", "dev-1", {"i": i}) for i in range(6)]
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        state["now"] += DELAY
        client.flush()  # the requeued event goes out now, so it is not yet due
        self.assertEqual(len(transport.unit_calls), 1)
        self.assertEqual(transport.asked_ids(0), [sent[0], sent[2], sent[4], sent[5]])

    def test_a_failed_request_changes_nothing_in_the_client(self):
        for failure in (reply(500, {"error": {"code": "X", "message": "m"}}), network_down(),
                        reply(403, {"error": {"code": "AUTH_INSUFFICIENT_SCOPE", "message": "m"}})):
            with self.subTest(repr(failure)):
                client, transport, state, log = self.make(failure)
                client.track("barcode_scan", "dev-1", {})
                client.flush()
                client.track("barcode_scan", "dev-1", {})
                state["now"] += DELAY
                before = client.stats()
                client.flush()
                self.assertEqual(len(transport.unit_calls), 1)
                self.assertEqual(client.state, "running")
                self.assertIsNone(client.last_error)
                after = client.stats()
                self.assertEqual(after["buffered"], 0)
                self.assertEqual(after["delivered"], before["delivered"] + 1)
                self.assertEqual(log.infos(), [])
                self.assertEqual([r for r in log.records if r.levelno >= logging.WARNING], [])

    def test_the_off_switch_asks_nothing(self):
        client, transport, state, log = self.make(unit_creation_notice=False)
        client.track("barcode_scan", "dev-1", {})
        client.flush()
        state["now"] += 10_000
        client.flush()
        client.close()
        self.assertEqual(transport.unit_calls, [])
        self.assertEqual(log.infos(), [])

    def test_no_request_after_close(self):
        client, transport, state, _ = self.make()
        client.track("barcode_scan", "dev-1", {})
        client.flush()
        client.close()
        state["now"] += 10_000
        client._poll_units()
        client.flush()
        self.assertEqual(transport.unit_calls, [])

    def test_a_transport_without_get_makes_no_request_and_no_fuss(self):
        transport = ScriptedTransport()
        client = make_client(transport, session_start_event=False)
        state = {"now": 1000.0}
        client._monotonic = lambda: state["now"]
        client.track("barcode_scan", "dev-1", {})
        client.flush()
        state["now"] += 10_000
        client.flush()
        self.assertEqual(len(transport.calls), 1)

    def test_the_key_is_in_no_log_line_and_no_url(self):
        client, transport, state, log = self.make()
        event_id = client.track("barcode_scan", "dev-1", {})
        client.flush()
        transport.get_script.append(answer_for((event_id, "LOT-1")))
        state["now"] += DELAY
        client.flush()
        client.close()
        self.assertTrue(log.records)
        for record in log.records:
            self.assertNotIn(KEY, record.getMessage())
            self.assertNotIn(KEY, repr(record.args))
        for call in transport.unit_calls:
            self.assertNotIn(KEY, call["url"])
        self.assertNotIn("mts_k_", " ".join(log.lines()))

    def test_the_option_is_on_by_default_and_accepts_a_bool(self):
        self.assertIsNotNone(MetricsisClient(KEY, BASE, transport=GetTransport(), background=False)._units)
        self.assertIsNone(MetricsisClient(KEY, BASE, transport=GetTransport(), background=False,
                                          unit_creation_notice=False)._units)

    def test_the_background_thread_asks_without_a_flush_call(self):
        # A real clock and a short wait: the delay is patched down so the thread's own
        # wake-up (not an explicit flush) is what makes the request.
        import threading
        seen = threading.Event()

        class Signalling(GetTransport):
            def get(self, url, headers, timeout):
                out = super().get(url, headers, timeout)
                if not url.endswith(contract.PATH_TIME):
                    seen.set()
                return out

        original = contract.UNIT_CREATION_DELAY_SECONDS
        contract.UNIT_CREATION_DELAY_SECONDS = 0.05
        try:
            transport = Signalling()
            client = MetricsisClient(KEY, BASE, transport=transport, session_start_event=False,
                                     flush_interval=0.05)
            client.track("barcode_scan", "dev-1", {})
            client.flush()
            self.assertTrue(seen.wait(5.0), "the background thread never asked")
            client.close()
        finally:
            contract.UNIT_CREATION_DELAY_SECONDS = original
        self.assertEqual(len(transport.unit_calls), 1)


if __name__ == "__main__":
    unittest.main()
