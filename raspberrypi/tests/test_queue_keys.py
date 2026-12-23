"""The disk queue is the key's own: one key's queued events are
never replayed with another key, other keys' files are listed but untouched,
and adopt() hands a rotated key's events over only when asked."""

import json
import logging
import os
import shutil
import tempfile
import unittest

from support import KEY, FakeClock, ScriptedPoster, network_down

from metricsis.event import BufferedEvent
from metricsis.ulid import UlidFactory

from metricsis_pi import DeviceClient, DiskQueue, MetricsisConfigError, MetricsisRetryableError, key_mark
from metricsis_pi.diskqueue import (LEGACY_DATA_NAME, LEGACY_POS_NAME, data_name, decode_record, encode_record,
                                    pos_name)

_ULID = UlidFactory()

KEY_A = KEY
KEY_B = "mts_k_" + "fedcba9876543210" * 2
MARK_A = key_mark(KEY_A)
MARK_B = key_mark(KEY_B)


def event(n, payload=None):
    raw = json.dumps(payload if payload is not None else {"n": n}, separators=(",", ":")).encode()
    return BufferedEvent(_ULID.new(), "reading", "pi-1", 1_800_000_000.0 + n, raw)


def numbers(events):
    return [json.loads(e.payload_json)["n"] for e in events]


def drain(queue, size=1000):
    out = []
    while True:
        batch, offset = queue.peek(size, 1 << 30)
        if not batch:
            return out
        out.extend(batch)
        queue.commit(offset)


def read_bytes(path):
    with open(path, "rb") as handle:
        return handle.read()


class _TempDir(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="mts-qk-")
        self._open = []

    def tearDown(self):
        for queue in self._open:
            queue.close()
        shutil.rmtree(self.dir, True)

    def open(self, mark, **kwargs):
        queue = DiskQueue(self.dir, key_mark=mark, **kwargs)
        self._open.append(queue)
        return queue

    def path(self, name):
        return os.path.join(self.dir, name)

    def files_of(self, mark):
        return {name: read_bytes(self.path(name)) for name in (data_name(mark), pos_name(mark))
                if os.path.exists(self.path(name))}


class KeyMark(unittest.TestCase):
    def test_deterministic_hex_distinct_and_not_the_key(self):
        self.assertEqual(key_mark(KEY_A), key_mark(KEY_A))
        for mark in (MARK_A, MARK_B):
            self.assertEqual(len(mark), 32)
            self.assertTrue(all(c in "0123456789abcdef" for c in mark), mark)
        self.assertNotEqual(MARK_A, MARK_B)
        self.assertNotEqual(MARK_A[:16], MARK_B[:16])  # the file tag tells them apart too
        for key, mark in ((KEY_A, MARK_A), (KEY_B, MARK_B)):
            secret = key[len("mts_k_"):]
            self.assertNotIn(secret, mark)
            self.assertNotIn(secret[:16], mark)
            self.assertNotIn(secret[16:], mark)
            self.assertNotIn(mark[:16], secret)


class Constructor(_TempDir):
    def test_the_mark_is_required(self):
        with self.assertRaises(TypeError):
            DiskQueue(self.dir)  # noqa: the point is the missing keyword
        self.assertEqual(os.listdir(self.dir), [])

    def test_a_malformed_mark_is_refused(self):
        for bad in ("", "xyz", MARK_A.upper(), MARK_A[:31], MARK_A + "0", MARK_A[:16], KEY_A, None, 42):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    DiskQueue(self.dir, key_mark=bad)
        self.assertEqual(os.listdir(self.dir), [])


class TwoKeysOneDirectory(_TempDir):
    def test_another_keys_events_are_invisible_and_untouched(self):
        a = self.open(MARK_A)
        a.append([event(i) for i in range(3)])
        a.close()
        before = self.files_of(MARK_A)
        self.assertIn(data_name(MARK_A), before)
        a_data = self.path(data_name(MARK_A))
        a_size = len(before[data_name(MARK_A)])

        b = self.open(MARK_B)
        self.assertEqual(len(b), 0)
        self.assertEqual(b.peek(100, 1 << 30), ([], 0))
        self.assertEqual(b.foreign, [(a_data, a_size)])
        b.append([event(100), event(101)])
        self.assertEqual(numbers(drain(b)), [100, 101])
        b.close()
        self.assertEqual(self.files_of(MARK_A), before)

        again = self.open(MARK_A)
        self.assertEqual(numbers(drain(again)), [0, 1, 2])

    def test_delivered_or_empty_files_of_another_key_are_not_listed(self):
        a = self.open(MARK_A)
        a.append([event(i) for i in range(3)])
        drain(a)  # all delivered: an empty file
        a.close()
        self.assertTrue(os.path.exists(self.path(data_name(MARK_A))))
        b = self.open(MARK_B)
        self.assertEqual(b.foreign, [])
        b.close()

        # A non-empty file whose position says everything went out.
        other = "0123456789abcdef" * 2
        data = self.path(data_name(other))
        with open(data, "wb") as handle:
            handle.write(encode_record(event(7)) + encode_record(event(8)))
        os.chmod(data, 0o600)
        with open(self.path(pos_name(other)), "wb") as handle:
            handle.write(b"%d %d\n" % (os.stat(data).st_ino, os.path.getsize(data)))
        os.chmod(self.path(pos_name(other)), 0o600)
        b = self.open(MARK_B)
        self.assertEqual(b.foreign, [])
        b.close()

        # Control: the same file with its position halfway is listed.
        half = len(encode_record(event(7)))
        with open(self.path(pos_name(other)), "wb") as handle:
            handle.write(b"%d %d\n" % (os.stat(data).st_ino, half))
        b = self.open(MARK_B)
        self.assertEqual(b.foreign, [(data, os.path.getsize(data) - half)])


class LegacyFile(_TempDir):
    def write_legacy(self, count=3):
        path = self.path(LEGACY_DATA_NAME)
        with open(path, "wb") as handle:
            for i in range(count):
                handle.write(encode_record(event(i)))
        os.chmod(path, 0o600)
        return path

    def test_an_untagged_file_is_listed_not_replayed_and_left_alone(self):
        path = self.write_legacy()
        before = read_bytes(path)
        b = self.open(MARK_B)
        self.assertEqual(b.foreign, [(path, len(before))])
        self.assertEqual(len(b), 0)
        self.assertEqual(b.peek(100, 1 << 30), ([], 0))
        b.append([event(50)])
        self.assertEqual(numbers(drain(b)), [50])
        b.close()
        self.assertEqual(read_bytes(path), before)
        self.assertFalse(os.path.exists(self.path(LEGACY_POS_NAME)))

    def test_an_untagged_file_its_position_says_is_delivered_is_not_listed(self):
        path = self.write_legacy()
        pos = self.path(LEGACY_POS_NAME)
        with open(pos, "wb") as handle:
            handle.write(b"%d %d\n" % (os.stat(path).st_ino, os.path.getsize(path)))
        os.chmod(pos, 0o600)
        b = self.open(MARK_B)
        self.assertEqual(b.foreign, [])


class Adopt(_TempDir):
    def prepare_a(self, extra=b""):
        a = self.open(MARK_A)
        a.append([event(i) for i in range(5)])
        batch, offset = a.peek(2, 1 << 30)
        self.assertEqual(numbers(batch), [0, 1])
        a.commit(offset)  # 0 and 1 were delivered
        a.close()
        if extra:
            with open(self.path(data_name(MARK_A)), "ab") as handle:
                handle.write(extra)

    def test_adopt_moves_only_the_undelivered_after_its_own(self):
        self.prepare_a()
        b = self.open(MARK_B)
        b.append([event(100), event(101)])
        self.assertEqual([path for path, _ in b.foreign], [self.path(data_name(MARK_A))])
        self.assertEqual(b.adopt(MARK_A), 3)
        self.assertEqual(b.foreign, [])
        self.assertFalse(os.path.exists(self.path(data_name(MARK_A))))
        self.assertFalse(os.path.exists(self.path(pos_name(MARK_A))))
        self.assertEqual(len(b), 5)
        self.assertEqual(b.adopt(MARK_A), 0)  # nothing left to move
        self.assertEqual(numbers(drain(b)), [100, 101, 2, 3, 4])

    def test_adopting_its_own_mark_changes_nothing(self):
        b = self.open(MARK_B)
        b.append([event(100), event(101)])
        before = self.files_of(MARK_B)
        self.assertEqual(b.adopt(MARK_B), 0)
        self.assertEqual(self.files_of(MARK_B), before)
        self.assertEqual(numbers(drain(b)), [100, 101])

    def test_a_malformed_mark_is_refused(self):
        self.prepare_a()
        before = self.files_of(MARK_A)
        b = self.open(MARK_B)
        for bad in ("", MARK_A.upper(), MARK_A[:16], KEY_A, None):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    b.adopt(bad)
        self.assertEqual(self.files_of(MARK_A), before)
        self.assertEqual(len(b), 0)

    def test_torn_and_garbage_lines_are_skipped_and_counted(self):
        torn = encode_record(event(9))[:-7]
        self.prepare_a(extra=b"this is not an event\n" + torn)
        b = self.open(MARK_B)
        self.assertEqual(b.adopt(MARK_A), 3)
        self.assertEqual(b.corrupt_skipped, 2)  # the garbage line and the torn tail, which goes with the file
        events = drain(b)
        self.assertEqual(numbers(events), [2, 3, 4])
        raw = read_bytes(self.path(data_name(MARK_B))) if os.path.getsize(self.path(data_name(MARK_B))) else b""
        self.assertNotIn(b"this is not an event", raw)
        self.assertEqual(b.corrupt_skipped, 2)  # nothing bad was moved to be counted again

    def test_adopted_lines_all_decode(self):
        self.prepare_a(extra=b"garbage\n")
        b = self.open(MARK_B)
        b.adopt(MARK_A)
        b.close()
        with open(self.path(data_name(MARK_B)), "rb") as handle:
            lines = handle.read().splitlines()
        self.assertEqual(len(lines), 3)
        self.assertTrue(all(decode_record(line) is not None for line in lines))

    def test_adopt_respects_the_byte_cap(self):
        big = "x" * 900
        a = self.open(MARK_A)
        a.append([event(i, {"n": i, "pad": big}) for i in range(10)])
        a.close()
        b = self.open(MARK_B, max_bytes=4096)
        self.assertEqual(b.adopt(MARK_A), 10)
        self.assertGreater(b.dropped_overflow, 0)
        kept = numbers(drain(b))
        self.assertEqual(len(kept) + b.dropped_overflow, 10)
        self.assertEqual(kept, list(range(10 - len(kept), 10)))  # the newest stay, in order
        self.assertLess(len(kept), 10)


# ------------------------------------------------------------- DeviceClient

def client_for(key, poster, queue_dir, logger, **kwargs):
    clock = FakeClock()
    client = DeviceClient(key, endpoint="https://api.example.test", device_id="pi-1", close_timeout=1,
                          background=False, session_start_event=False, clock_check=False,
                          http_poster=poster, queue_dir=queue_dir, logger=logger, **kwargs)
    client._time = lambda: clock.wall
    client._monotonic = lambda: clock.mono
    client._random = lambda: 0.5
    return client


class ClientKeys(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="mts-qk-c-")
        self.log = logging.getLogger("pi-test-queue-keys")
        self.log.propagate = False
        if not self.log.handlers:
            self.log.addHandler(logging.NullHandler())

    def tearDown(self):
        shutil.rmtree(self.dir, True)

    def spill_with_a(self):
        failing = ScriptedPoster(*[network_down()] * 5)
        a = client_for(KEY_A, failing, self.dir, self.log)
        for i in range(3):
            a.track("reading", {"n": i, "who": "key-a"})
        with self.assertRaises(MetricsisRetryableError):
            a.flush()
        self.assertEqual(a.stats()["queued"], 3)
        a.close(timeout=0)
        return failing

    def test_another_key_never_sends_the_first_keys_events(self):
        failing = self.spill_with_a()
        a_ids = {e["event_id"] for e in failing.events_sent()}
        self.assertEqual(len(a_ids), 3)
        poster = ScriptedPoster()
        with self.assertLogs(self.log, level="WARNING") as logs:
            b = client_for(KEY_B, poster, self.dir, self.log)
        self.assertTrue(any("another API key" in line for line in logs.output), logs.output)
        self.assertEqual(sum("another API key" in line for line in logs.output), 1)
        self.assertEqual(b.stats()["queued"], 0)
        b.track("reading", {"n": 100, "who": "key-b"})
        b.flush()
        b.close()
        sent = poster.events_sent()
        self.assertEqual([e["payload"]["who"] for e in sent], ["key-b"])
        self.assertFalse(a_ids & {e["event_id"] for e in sent})
        self.assertTrue(all(call["headers"].get("X-API-Key") == KEY_B for call in poster.calls))
        # A's events are still waiting for A.
        resumed = ScriptedPoster()
        a = client_for(KEY_A, resumed, self.dir, self.log)
        a.flush()
        a.close()
        self.assertEqual({e["event_id"] for e in resumed.events_sent()}, a_ids)

    def test_previous_api_key_hands_the_events_over(self):
        failing = self.spill_with_a()
        a_ids = [e["event_id"] for e in json.loads(failing.calls[0]["body"])["events"]]
        poster = ScriptedPoster()
        b = client_for(KEY_B, poster, self.dir, self.log, previous_api_key=KEY_A)
        self.assertEqual(b.stats()["queued"], 3)
        b.flush()
        b.close()
        sent = poster.events_sent()
        self.assertEqual([e["event_id"] for e in sent], a_ids)
        self.assertEqual([e["payload"]["n"] for e in sent], [0, 1, 2])
        self.assertTrue(poster.calls)
        self.assertTrue(all(call["headers"].get("X-API-Key") == KEY_B for call in poster.calls))
        self.assertFalse(os.path.exists(os.path.join(self.dir, data_name(MARK_A))))

    def test_a_malformed_previous_api_key_is_refused(self):
        for bad in ("nope", KEY_A.upper(), 42):
            with self.subTest(bad=bad):
                with self.assertRaises(MetricsisConfigError):
                    client_for(KEY_B, ScriptedPoster(), self.dir, self.log, previous_api_key=bad)

    def write_legacy(self, *numbers_):
        path = os.path.join(self.dir, LEGACY_DATA_NAME)
        with open(path, "wb") as handle:
            for n in numbers_:
                handle.write(encode_record(event(n)))
        os.chmod(path, 0o600)
        return path

    def test_a_legacy_file_is_named_and_not_sent(self):
        path = self.write_legacy(1)
        poster = ScriptedPoster()
        with self.assertLogs(self.log, level="WARNING") as logs:
            b = client_for(KEY_B, poster, self.dir, self.log)
        b.flush()
        b.close()
        self.assertEqual(len(logs.output), 1, logs.output)
        self.assertIn("adopt_legacy_queue=True", logs.output[0])
        self.assertEqual(poster.events_sent(), [])
        self.assertTrue(os.path.exists(path))

    def test_adopt_legacy_queue_sends_it_after_the_clients_own(self):
        """The client's own queue already holds events (it created its file at
        an earlier start): adoption appends, it never replaces them."""
        own = client_for(KEY_B, ScriptedPoster(*[network_down()] * 3), self.dir, self.log)
        own.track("reading", {"n": 100})
        own.close()
        path = self.write_legacy(1, 2)
        poster = ScriptedPoster()
        b = client_for(KEY_B, poster, self.dir, self.log, adopt_legacy_queue=True)
        b.flush()
        b.close()
        self.assertEqual([e["payload"]["n"] for e in poster.events_sent()], [100, 1, 2])
        self.assertFalse(os.path.exists(path))


if __name__ == "__main__":
    unittest.main()
