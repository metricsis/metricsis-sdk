"""Closing in time, a card that fails, threads that do not start, and fork."""

import errno
import json
import logging
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
import warnings

from support import KEY, ScriptedPoster, accepted_batch, make_client, network_down

from metricsis import MetricsisRetryableError
from metricsis_pi import DeviceClient


def real_client(poster, **kwargs):
    """A client on the real clock, with no session event and no other requests."""
    kwargs.setdefault("background", False)
    return DeviceClient(KEY, "https://api.example.test", device_id="pi-1", http_poster=poster,
                        session_start_event=False, clock_check=False, unit_creation_notice=False, **kwargs)


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="mts-life-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def on_disk(self):
        """The numbers of the events the next start finds, in order."""
        client = real_client(ScriptedPoster(), queue_dir=self.dir)
        poster = client._http._poster
        if client.stats()["queued"]:
            client.flush()
        client.close()
        return [e["payload"]["n"] for e in poster.events_sent()]


class Closing(Base):
    def test_close_is_bounded_during_a_backlog(self):
        # The background thread used to drain the whole queue first, however long.
        first = real_client(ScriptedPoster(*[network_down()] * 9), queue_dir=self.dir)
        for n in range(40):
            first.track("reading", {"n": n})
        first.close(timeout=0)

        def slow(url, headers, body, timeout):
            time.sleep(0.2)
            return accepted_batch(len(json.loads(body)["events"]))

        client = real_client(ScriptedPoster(*[slow] * 40), queue_dir=self.dir, background=True,
                             flush_interval=0.05, max_send_events=1, flush_size=1)
        time.sleep(0.5)
        started = time.monotonic()
        client.close(timeout=1)
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual(client.state, "closed")
        sent = client.stats()["delivered"]
        self.assertLess(sent, 40)
        self.assertEqual(self.on_disk(), list(range(sent, 40)))

    def test_close_does_not_wait_for_a_request_that_hangs_and_saves_its_events(self):
        release, entered = threading.Event(), threading.Event()
        self.addCleanup(release.set)

        def hang(url, headers, body, timeout):
            entered.set()
            release.wait(20)
            return accepted_batch(len(json.loads(body)["events"]))

        client = real_client(ScriptedPoster(hang), queue_dir=self.dir, background=True, flush_interval=0.05,
                             flush_size=2)
        for n in range(2):
            client.track("reading", {"n": n})
        self.assertTrue(entered.wait(5))
        client.track("reading", {"n": 2})
        thread = client._thread
        started = time.monotonic()
        with self.assertLogs("metricsis", level="INFO") as logs:
            client.close(timeout=0.3)
            self.assertLess(time.monotonic() - started, 2)
            release.set()  # the answer comes after all: it changes nothing any more
            thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(client.state, "closed")
        self.assertEqual([r.getMessage() for r in logs.records if r.levelno >= logging.WARNING], [])
        self.assertEqual(self.on_disk(), [0, 1, 2])

    def test_a_request_gets_no_more_time_than_the_caller_has(self):
        seen = []

        def note(url, headers, body, timeout):
            seen.append(timeout)
            raise network_down()

        client = real_client(ScriptedPoster(note, note), queue_dir=self.dir)
        client.track("reading", {"n": 1})
        with self.assertRaises(MetricsisRetryableError):
            client.flush(timeout=2)
        client._resume_at = 0.0
        client.close(timeout=1)
        self.assertLessEqual(seen[0], 2)
        self.assertLessEqual(seen[1], 1)

    def test_flush_does_not_wait_for_another_flush_past_its_timeout(self):
        client = real_client(ScriptedPoster())
        self.addCleanup(client.close)
        with client._flush_lock:
            with self.assertRaises(MetricsisRetryableError) as ctx:
                client.flush(timeout=0.1)
        self.assertEqual(ctx.exception.code, "SDK_FLUSH_BUSY")


class FailingCard(Base):
    def fail(self, name):
        real = getattr(os, name)

        def full(*args):
            raise OSError(errno.ENOSPC, "No space left on device")

        setattr(os, name, full)
        restore = lambda: setattr(os, name, real)  # noqa: E731
        self.addCleanup(restore)
        return restore

    def test_events_a_full_card_refuses_stay_in_memory_and_go_out_later(self):
        poster = ScriptedPoster(network_down(), network_down())
        client = make_client(poster, queue_dir=self.dir, session_start_event=False, clock_check=False)
        for n in range(5):
            client.track("reading", {"n": n})
        restore = self.fail("fsync")
        with self.assertLogs("metricsis", level="ERROR") as logs:
            for _ in range(2):  # an error of the SDK's own, not a bare OSError
                with self.assertRaises(MetricsisRetryableError):
                    client.flush()
        self.assertEqual(len(logs.output), 1, "said once")
        self.assertIn("No space left on device", logs.output[0])
        self.assertEqual((client.stats()["buffered"], client.stats()["queued"]), (5, 0))
        restore()
        poster.calls.clear()
        self.assertEqual(client.flush().delivered, 5)
        self.assertEqual([e["payload"]["n"] for e in poster.events_sent()], list(range(5)))
        client.close()

    def test_close_finishes_on_a_full_card(self):
        client = make_client(ScriptedPoster(*[network_down()] * 3), queue_dir=self.dir, session_start_event=False,
                             clock_check=False)
        client.track("reading", {"n": 1})
        self.fail("fsync")
        with self.assertLogs("metricsis", level="WARNING") as logs:
            client.close()
        self.assertEqual(client.state, "closed")
        self.assertIn("1 event(s) undelivered and not written to the disk queue", logs.output[-1])

    def test_a_send_that_raises_keeps_the_events(self):
        def broken(url, headers, body, timeout):
            raise RuntimeError("a poster of the caller's own")

        for queue_dir in (None, self.dir):
            client = make_client(ScriptedPoster(broken), queue_dir=queue_dir, session_start_event=False,
                                 clock_check=False)
            client.track("reading", {"n": 1})
            with self.assertRaises(MetricsisRetryableError):
                client.flush()
            self.assertEqual(client.stats()["buffered"] + client.stats()["queued"], 1)
            self.assertEqual(client.flush().delivered, 1)
            client.close()

    def test_a_queue_that_cannot_be_read_does_not_stop_new_events(self):
        poster = ScriptedPoster(network_down())
        client = make_client(poster, queue_dir=self.dir, session_start_event=False, clock_check=False)
        client.track("reading", {"n": 1})
        with self.assertRaises(MetricsisRetryableError):
            client.flush()
        peek = client._queue.peek

        def unreadable(*args):
            raise OSError(errno.EIO, "Input/output error")

        client._queue.peek = unreadable
        client.track("reading", {"n": 2})
        poster.calls.clear()
        with self.assertLogs("metricsis", level="ERROR"):
            with self.assertRaises(MetricsisRetryableError):
                client.flush()
        self.assertEqual([e["payload"]["n"] for e in poster.events_sent()], [2])
        client._queue.peek = peek
        client.flush()
        self.assertEqual([e["payload"]["n"] for e in poster.events_sent()], [2, 1])
        client.close()


class ThreadStart(Base):
    def test_a_thread_the_system_would_not_start_is_tried_again_and_close_still_works(self):
        poster = ScriptedPoster()
        client = real_client(poster, background=True, flush_interval=3600)
        start = threading.Thread.start

        def refused(thread):
            raise RuntimeError("can't start new thread")

        threading.Thread.start = refused
        try:
            with self.assertLogs("metricsis", level="ERROR"):
                self.assertIsNotNone(client.track("reading", {"n": 1}), "the event is kept, so it has an id")
            self.assertIsNone(client._thread)
        finally:
            threading.Thread.start = start
        client.track("reading", {"n": 2})
        self.assertTrue(client._thread.is_alive())
        client.close()
        self.assertEqual([e["payload"]["n"] for e in poster.events_sent()], [1, 2])


@unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
class Fork(Base):
    def in_child(self, work):
        """Forks, runs work() in a thread of the child and returns what it
        returned, or "deadlock" when it did not finish in 5 seconds."""
        read_end, write_end = os.pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # forking with threads, on purpose
            pid = os.fork()
        if pid == 0:
            try:
                out = ["deadlock"]

                def run():
                    try:
                        out[0] = work()
                    except BaseException as err:  # noqa: B036 - reported to the parent
                        out[0] = repr(err)

                runner = threading.Thread(target=run, daemon=True)
                runner.start()
                runner.join(5)
                os.write(write_end, json.dumps(out[0]).encode())
            finally:
                os._exit(0)
        os.close(write_end)
        with os.fdopen(read_end, "rb") as reader:
            answer = json.loads(reader.read())
        os.waitpid(pid, 0)
        return answer

    def test_a_child_keeps_to_memory_and_leaves_the_parents_queue_alone(self):
        poster = ScriptedPoster(network_down())
        client = make_client(poster, queue_dir=self.dir, session_start_event=False, clock_check=False)
        client.track("reading", {"n": 1})
        with self.assertRaises(MetricsisRetryableError):
            client.flush()  # on disk
        client.track("reading", {"n": 2})  # in memory
        client._ulid._last_ms = int(time.time() * 1000) + 3_600_000
        files = {name: open(os.path.join(self.dir, name), "rb").read() for name in os.listdir(self.dir)}

        def work():
            messages = []
            handler = logging.Handler()
            handler.emit = lambda record: messages.append(record.getMessage())
            logging.getLogger("metricsis").addHandler(handler)
            poster.calls.clear()
            poster.lock = threading.Lock()
            ids = [client.track("reading", {"n": 10}), client.track("reading", {"n": 11})]
            queued = client.stats()["queued"]
            client.flush()
            client.close()
            return {"ids": ids, "queued": queued, "sent": [e["payload"]["n"] for e in poster.events_sent()],
                    "warnings": [m for m in messages if "forked" in m]}

        with client._ulid._lock, client._clock._lock, client._lock, client._flush_lock, client._queue._lock, \
                client._buffer._lock, client._stats_lock:  # held by threads that the child does not have
            child = self.in_child(work)
        self.assertNotEqual(child, "deadlock")
        self.assertEqual((child["sent"], child["queued"]), ([10, 11], 0))
        self.assertEqual(len(child["warnings"]), 1)
        self.assertEqual(files, {name: open(os.path.join(self.dir, name), "rb").read()
                                 for name in os.listdir(self.dir)})
        # The parent still owns the directory, its events and its ids.
        with self.assertRaisesRegex(Exception, "another process"):
            real_client(ScriptedPoster(), queue_dir=self.dir)
        self.assertNotIn(client.track("reading", {"n": 3}), child["ids"])
        poster.calls.clear()
        client.flush()
        self.assertEqual([e["payload"]["n"] for e in poster.events_sent()], [1, 2, 3])
        client.close()

    def test_a_child_that_outlives_the_parents_client_does_not_hold_the_queue(self):
        client = real_client(ScriptedPoster(), queue_dir=self.dir)
        read_end, write_end = os.pipe()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:
            os.close(write_end)
            os.read(read_end, 1)  # until the parent is done
            os._exit(0)
        os.close(read_end)
        try:
            client.close()
            real_client(ScriptedPoster(), queue_dir=self.dir).close()
        finally:
            os.close(write_end)
            os.waitpid(pid, 0)


if __name__ == "__main__":
    sys.exit(unittest.main())
