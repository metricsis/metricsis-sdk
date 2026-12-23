"""The disk queue: order, restart, the byte cap, torn writes and a killed writer."""

import errno
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from support import HERE, SDK_DIR  # noqa: F401  (sets sys.path)

from metricsis.event import BufferedEvent
from metricsis.ulid import UlidFactory

from metricsis_pi import DiskQueue as _DiskQueue, QueueLockedError, QueueRefusedError, key_mark
from metricsis_pi.diskqueue import data_name, decode_record, encode_record, pos_name

# Every queue here is one key's; test_queue_keys.py covers several keys.
MARK = key_mark("mts_k_" + "0123456789abcdef" * 2)
DATA_NAME = data_name(MARK)
POS_NAME = pos_name(MARK)


def DiskQueue(directory, *args, **kwargs):  # noqa: N802 - stands in for the class
    return _DiskQueue(directory, *args, key_mark=MARK, **kwargs)

_ULID = UlidFactory()


def event(n, payload=None):
    raw = json.dumps(payload if payload is not None else {"n": n, "nested": {"x": [1, 2]}},
                     separators=(",", ":")).encode()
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


class RecordFormat(unittest.TestCase):
    def test_round_trip_keeps_everything(self):
        original = event(7, {"n": 7, "spindle": {"rpm": 1200, "load_pct": 40}, "text": "çağ x"})
        back = decode_record(encode_record(original)[:-1])
        self.assertEqual(back.event_id, original.event_id)
        self.assertEqual(back.event_type, "reading")
        self.assertEqual(back.device_id, "pi-1")
        self.assertEqual(back.time, original.time)
        self.assertEqual(json.loads(back.payload_json), json.loads(original.payload_json))

    def test_one_line_per_record(self):
        line = encode_record(event(1, {"n": 1, "s": "a\nb"}))
        self.assertEqual(line.count(b"\n"), 1)
        self.assertTrue(line.endswith(b"\n"))

    def test_every_prefix_of_a_record_is_refused(self):
        line = encode_record(event(3))[:-1]
        for cut in range(len(line)):
            self.assertIsNone(decode_record(line[:cut]), cut)

    def test_foreign_lines_are_refused(self):
        for line in (b"", b"null", b"[]", b'{"id":"x"}', b"\xff\xfe", b'{"id":"01ARZ3NDEKTSV4RRFFQ69G5FAV",'
                     b'"type":"t","device":"d","time":true,"payload":{}}'):
            self.assertIsNone(decode_record(line), line)

    BAD = (b'"type":"t","device":"d","time":1e17,"payload":{}}',
           b'"type":"t","device":"d","time":-1e17,"payload":{}}',
           b'"type":"t","device":"d","time":1e999,"payload":{}}',
           b'"type":"t","device":"d","time":NaN,"payload":{}}',
           b'"type":"t","device":"d","time":1' + b"0" * 400 + b',"payload":{}}',
           b'"type":"t","device":"d","time":1.8e9,"payload":{"a":NaN}}',
           b'"type":"t","device":"d","time":1.8e9,"payload":{"a":1e999}}',
           b'"type":"t","device":"d","time":1.8e9,"payload":{"a":"\\ud800"}}',
           b'"type":"t","device":"\\ud800","time":1.8e9,"payload":{}}',
           b'"type":"t\\"x","device":"d","time":1.8e9,"payload":{}}',
           b'"type":"t","device":"","time":1.8e9,"payload":{}}',
           b'"type":"t","device":"d","time":1.8e9,"payload":{"a":' + b"[" * 200000 + b"]" * 200000 + b"}}")

    def test_a_damaged_record_is_skipped_and_counted_never_raised(self):
        folder = tempfile.mkdtemp(prefix="mts-q-")
        self.addCleanup(shutil.rmtree, folder, True)
        with open(os.path.join(folder, DATA_NAME), "wb") as handle:
            for bad in self.BAD:
                handle.write(b'{"id":"01ARZ3NDEKTSV4RRFFQ69G5FAV",' + bad + b"\n")
            handle.write(encode_record(event(5)))
        os.chmod(os.path.join(folder, DATA_NAME), 0o600)
        queue = DiskQueue(folder)
        self.addCleanup(queue.close)
        self.assertEqual(numbers(drain(queue)), [5])
        self.assertEqual(queue.corrupt_skipped, len(self.BAD))

    def test_a_clock_that_starts_in_1970_is_not_damage(self):
        for moment in (0.0, 12.5, -300 * 86400.0):
            line = encode_record(BufferedEvent(_ULID.new(), "reading", "pi-1", moment, b"{}"))[:-1]
            self.assertEqual(decode_record(line).time, moment)


class QueueBehaviour(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="mts-q-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def open(self, **kwargs):
        queue = DiskQueue(self.dir, **kwargs)
        self.addCleanup(queue.close)
        return queue

    def test_fifo_across_batches(self):
        queue = self.open()
        queue.append([event(i) for i in range(3)])
        queue.append([event(i) for i in range(3, 5)])
        self.assertEqual(len(queue), 5)
        batch, offset = queue.peek(2, 1 << 30)
        self.assertEqual(numbers(batch), [0, 1])
        # Nothing leaves until commit.
        self.assertEqual(numbers(queue.peek(2, 1 << 30)[0]), [0, 1])
        queue.commit(offset)
        self.assertEqual(numbers(drain(queue)), [2, 3, 4])
        self.assertEqual(len(queue), 0)

    def test_peek_respects_the_byte_budget_but_always_returns_one(self):
        queue = self.open()
        queue.append([event(i) for i in range(4)])
        one = queue.peek(10, 1)[0]
        self.assertEqual(len(one), 1)
        size = one[0].size
        self.assertEqual(len(queue.peek(10, size * 2)[0]), 2)

    def test_survives_a_restart(self):
        queue = DiskQueue(self.dir)
        queue.append([event(i) for i in range(6)])
        batch, offset = queue.peek(2, 1 << 30)
        queue.commit(offset)
        queue.close()
        again = self.open()
        self.assertEqual(len(again), 4)
        self.assertEqual(numbers(drain(again)), [2, 3, 4, 5])

    def test_a_fully_drained_queue_starts_an_empty_file(self):
        queue = self.open()
        queue.append([event(i) for i in range(3)])
        drain(queue)
        self.assertEqual(os.path.getsize(os.path.join(self.dir, DATA_NAME)), 0)
        queue.append([event(9)])
        self.assertEqual(numbers(drain(queue)), [9])

    def test_compaction_keeps_the_undelivered_tail(self):
        queue = self.open()
        big = {"n": 0, "pad": "x" * 2000}
        queue.append([event(i, dict(big, n=i)) for i in range(1200)])
        delivered = []
        while len(delivered) < 700:
            batch, offset = queue.peek(100, 1 << 30)
            delivered.extend(batch)
            queue.commit(offset)
        size = os.path.getsize(os.path.join(self.dir, DATA_NAME))
        self.assertLess(size, 600 * 2100)  # the delivered prefix is gone from disk
        queue.close()
        again = self.open()
        self.assertEqual(numbers(drain(again)), list(range(700, 1200)))

    def test_a_position_naming_another_file_reads_as_the_start(self):
        # A crash after compaction's rename but before the new position: the
        # old position names the old inode and must not be applied to the new file.
        queue = DiskQueue(self.dir)
        queue.append([event(i) for i in range(4)])
        queue.close()
        with open(os.path.join(self.dir, POS_NAME), "w") as handle:
            handle.write("%d %d\n" % (12345678, 200))
        again = self.open()
        self.assertEqual(numbers(drain(again)), [0, 1, 2, 3])

    def test_the_byte_cap_drops_the_oldest(self):
        queue = self.open(max_bytes=4096)
        size = len(encode_record(event(0)))
        for i in range(200):
            queue.append([event(i)])
        kept = drain(queue)
        self.assertLessEqual(len(kept) * size, 4096 + size)
        self.assertEqual(numbers(kept), list(range(200 - len(kept), 200)))
        self.assertEqual(queue.dropped_overflow, 200 - len(kept))

    def test_an_event_larger_than_the_cap_is_left_out_alone(self):
        # Dropping the oldest until the rest fit went on
        # through the newest when that one alone was over the cap, and emptied
        # the queue. Whatever its place, only the large event is left out.
        big = {"n": 99, "pad": "x" * 6000}
        for place in ("last", "middle", "first"):
            with self.subTest(place=place):
                directory = tempfile.mkdtemp(prefix="mts-q-")
                self.addCleanup(shutil.rmtree, directory, True)
                queue = DiskQueue(directory, max_bytes=4096)
                self.addCleanup(queue.close)
                small = [event(0), event(1)]
                large = event(99, big)
                batch = {"last": small + [large], "middle": [small[0], large, small[1]],
                         "first": [large] + small}[place]
                self.assertEqual(queue.append(batch), 0)
                self.assertEqual(queue.dropped_oversize, 1)
                self.assertEqual(queue.dropped_overflow, 0)
                self.assertEqual(numbers(drain(queue)), [0, 1])

    def test_an_oversized_event_alone_writes_nothing_and_keeps_the_queue(self):
        queue = self.open(max_bytes=4096)
        queue.append([event(0), event(1)])
        self.assertEqual(queue.append([event(99, {"n": 99, "pad": "x" * 6000})]), 0)
        self.assertEqual(queue.dropped_oversize, 1)
        self.assertEqual(len(queue), 2)
        self.assertEqual(numbers(drain(queue)), [0, 1])
        fresh = tempfile.mkdtemp(prefix="mts-q-")
        self.addCleanup(shutil.rmtree, fresh, True)
        empty = DiskQueue(fresh, max_bytes=4096)
        self.addCleanup(empty.close)
        empty.append([event(99, {"n": 99, "pad": "x" * 6000})])
        self.assertEqual(os.path.getsize(os.path.join(fresh, DATA_NAME)), 0)

    def test_a_torn_last_line_is_skipped_and_counted(self):
        queue = DiskQueue(self.dir)
        queue.append([event(i) for i in range(3)])
        queue.close()
        with open(os.path.join(self.dir, DATA_NAME), "ab") as handle:
            handle.write(encode_record(event(3))[:40])  # power cut mid-write
        again = self.open()
        self.assertEqual(len(again), 3)
        again.append([event(4)])  # ends the torn line first
        self.assertEqual(numbers(drain(again)), [0, 1, 2, 4])
        self.assertEqual(again.corrupt_skipped, 1)
        self.assertEqual(len(again), 0)

    def test_garbage_in_the_middle_is_skipped(self):
        queue = DiskQueue(self.dir)
        queue.append([event(0)])
        queue.close()
        with open(os.path.join(self.dir, DATA_NAME), "ab") as handle:
            handle.write(b'{"not":"ours"}\n\x00\x00\x00\n')
        again = self.open()
        again.append([event(1)])
        self.assertEqual(numbers(drain(again)), [0, 1])
        self.assertEqual(again.corrupt_skipped, 2)
        self.assertEqual(len(again), 0)

    def test_every_cut_inside_the_last_batch_keeps_the_earlier_batches(self):
        """A power cut can stop the last append at any byte. Whatever the cut,
        every earlier batch is read back whole and in order."""
        queue = DiskQueue(self.dir)
        queue.append([event(i) for i in range(5)])
        queue.close()
        path = os.path.join(self.dir, DATA_NAME)
        with open(path, "rb") as handle:
            whole = handle.read()
        last = b"".join(encode_record(event(i)) for i in range(5, 8))
        for cut in range(0, len(last) + 1, 7):
            with tempfile.TemporaryDirectory(prefix="mts-cut-") as case:
                with open(os.path.join(case, DATA_NAME), "wb") as handle:
                    handle.write(whole + last[:cut])
                q = DiskQueue(case)
                got = numbers(drain(q))
                q.close()
            self.assertEqual(got[:5], [0, 1, 2, 3, 4], cut)
            self.assertEqual(got[5:], list(range(5, 5 + len(got) - 5)), cut)
            self.assertLessEqual(q.corrupt_skipped, 1, cut)

    def test_every_append_and_position_is_synced_to_disk(self):
        import metricsis_pi.diskqueue as module
        synced = []
        real = module.os.fsync
        module.os.fsync = lambda fd: (synced.append(fd), real(fd))
        try:
            queue = self.open()
            queue.append([event(0), event(1)])
            after_append = len(synced)
            batch, offset = queue.peek(1, 1 << 30)
            queue.commit(offset)
            after_commit = len(synced)
        finally:
            module.os.fsync = real
        self.assertGreaterEqual(after_append, 1)  # the data file, before append returns
        self.assertGreaterEqual(after_commit - after_append, 2)  # the position file and its directory

    def test_one_process_per_directory(self):
        self.open()
        with self.assertRaises(QueueLockedError):
            DiskQueue(self.dir)

    def test_the_directory_is_private(self):
        target = os.path.join(self.dir, "inner")
        DiskQueue(target).close()
        self.assertEqual(os.stat(target).st_mode & 0o777, 0o700)

    def test_an_existing_directory_is_never_changed(self):
        # Others may read it (0755): they see the names, and the files are 0600.
        target = os.path.join(self.dir, "shared")
        os.mkdir(target)
        os.chmod(target, 0o755)
        queue = DiskQueue(target)
        queue.append([event(1), event(2)])
        queue.commit(queue.peek(1, 1 << 30)[1])
        queue.close()
        self.assertEqual(os.stat(target).st_mode & 0o7777, 0o755)
        names = os.listdir(target)
        self.assertEqual(len(names), 3, names)
        for name in names:
            self.assertEqual(os.stat(os.path.join(target, name)).st_mode & 0o777, 0o600, name)

    def test_a_directory_others_can_write_is_refused_and_left_alone(self):
        for mode in (0o1777, 0o777, 0o775, 0o702):  # the first is /tmp's
            with self.subTest(oct(mode)):
                target = os.path.join(self.dir, "open-%o" % mode)
                os.mkdir(target)
                os.chmod(target, mode)
                with self.assertRaises(QueueRefusedError) as ctx:
                    DiskQueue(target)
                self.assertIn("written by other users", str(ctx.exception))
                self.assertEqual(os.stat(target).st_mode & 0o7777, mode)
                self.assertEqual(os.listdir(target), [])

    def test_an_append_that_fails_leaves_the_queue_as_it_was(self):
        queue = self.open()
        queue.append([event(1)])
        path = os.path.join(self.dir, DATA_NAME)
        before = os.path.getsize(path)
        real = os.fsync

        def full(fd):
            raise OSError(errno.ENOSPC, "No space left on device")

        os.fsync = full
        try:
            with self.assertRaises(OSError):
                queue.append([event(2), event(3)])
        finally:
            os.fsync = real
        self.assertEqual((os.path.getsize(path), len(queue)), (before, 1))
        queue.append([event(4)])
        self.assertEqual(numbers(drain(queue)), [1, 4])
        self.assertEqual(queue.corrupt_skipped, 0)

    def test_an_offset_taken_before_a_compaction_never_skips_later_events(self):
        queue = self.open(max_bytes=4096)
        queue.append([event(n) for n in range(10)])
        batch, offset = queue.peek(5, 1 << 30)
        first = numbers(batch)
        # Over the cap: the oldest go, and committing the last of them starts a new file.
        queue.commit(queue.peek(1000, 1 << 30)[1])
        queue.append([event(n) for n in range(100, 110)])
        queue.commit(offset)
        self.assertEqual(first, [0, 1, 2, 3, 4])
        self.assertEqual(numbers(drain(queue)), list(range(100, 110)))

    def test_the_files_are_private_whatever_the_umask(self):
        old = os.umask(0o022)
        try:
            queue = self.open()
            queue.append([event(1)])
            batch, offset = queue.peek(10, 1 << 30)
            queue.commit(offset)  # the data file is replaced and the position written
        finally:
            os.umask(old)
        for name in (DATA_NAME, POS_NAME, "queue.lock"):
            mode = os.stat(os.path.join(self.dir, name)).st_mode & 0o777
            self.assertEqual(mode, 0o600, name)

    @unittest.skipUnless(hasattr(os, "O_NOFOLLOW"), "no O_NOFOLLOW on this platform")
    def test_a_symlinked_data_file_is_refused(self):
        # Whoever plants a link in the directory would have the client append the
        # project's events to a file of their choosing, or replay theirs.
        elsewhere = os.path.join(self.dir, "elsewhere")
        with open(elsewhere, "wb"):
            pass
        target = os.path.join(self.dir, "q")
        os.mkdir(target, 0o700)
        os.symlink(elsewhere, os.path.join(target, DATA_NAME))
        with self.assertRaises(QueueRefusedError):
            DiskQueue(target)
        self.assertEqual(os.path.getsize(elsewhere), 0)

    def test_a_data_file_every_user_may_write_is_refused(self):
        target = os.path.join(self.dir, "q")
        os.mkdir(target, 0o700)
        path = os.path.join(target, DATA_NAME)
        with open(path, "wb") as handle:
            handle.write(encode_record(event(1)))
        os.chmod(path, 0o666)
        with self.assertRaises(QueueRefusedError):
            DiskQueue(target)

    def test_a_file_from_an_older_version_is_tightened_and_kept(self):
        # Earlier versions created the files with the umask: kept and replayed,
        # but no longer open to the group or to others.
        target = os.path.join(self.dir, "q")
        os.mkdir(target, 0o700)
        path = os.path.join(target, DATA_NAME)
        with open(path, "wb") as handle:
            handle.write(encode_record(event(7)))
        os.chmod(path, 0o664)  # umask 002, common where every user has their own group
        queue = DiskQueue(target)
        self.addCleanup(queue.close)
        self.assertEqual(numbers(drain(queue)), [7])
        self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)

    def test_a_queue_path_that_is_a_file_is_refused(self):
        target = os.path.join(self.dir, "file")
        with open(target, "wb"):
            pass
        with self.assertRaises((QueueRefusedError, OSError)):
            DiskQueue(target)


WRITER = r"""
import json, os, sys
sys.path[:0] = sys.argv[2].split(os.pathsep)
from metricsis.event import BufferedEvent
from metricsis.ulid import UlidFactory
from metricsis_pi import DiskQueue, key_mark
q = DiskQueue(sys.argv[1], key_mark=key_mark("mts_k_" + "0123456789abcdef" * 2))
u = UlidFactory()
n = 0
while True:
    batch = []
    for _ in range(10):
        batch.append(BufferedEvent(u.new(), "reading", "pi-1", 1.8e9 + n,
                                   json.dumps({"n": n, "pad": "y" * 300}).encode()))
        n += 1
    q.append(batch)
    print(n, flush=True)
"""


class KilledWriter(unittest.TestCase):
    def test_sigkill_during_appends_loses_nothing_that_was_acknowledged(self):
        """The writer prints a count after each fsync'd append. Killed at a
        random moment, the queue holds every acknowledged event, in order, and
        at most one batch more."""
        paths = os.pathsep.join(sys.path[:2])
        rng = random.Random(10)
        for round_ in range(5):
            directory = tempfile.mkdtemp(prefix="mts-kill-")
            self.addCleanup(shutil.rmtree, directory, True)
            proc = subprocess.Popen([sys.executable, "-I", "-c", WRITER, directory, paths],
                                    stdout=subprocess.PIPE, text=True)
            first = proc.stdout.readline()  # the writer is up and appending
            time.sleep(rng.random() * 0.5)
            proc.send_signal(signal.SIGKILL)
            out, _ = proc.communicate()
            out = first + out
            acknowledged = int(out.split()[-1]) if out.split() else 0
            queue = DiskQueue(directory)
            got = numbers(drain(queue))
            queue.close()
            self.assertGreater(acknowledged, 0, round_)
            self.assertEqual(got, list(range(len(got))), round_)
            self.assertGreaterEqual(len(got), acknowledged, round_)
            self.assertLessEqual(len(got), acknowledged + 10, round_)


if __name__ == "__main__":
    unittest.main()
