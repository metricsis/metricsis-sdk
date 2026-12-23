"""The durable disk queue: events that could not be sent, kept across restarts.

A Raspberry Pi in a packing lane loses its uplink for an hour, or its power for
a night. It must then deliver everything with the times the
events really happened. The queue is one append-only file of JSON lines plus a
small file holding how far it has been sent, both named for the API key whose
events they hold:

- ``events-<tag>.ndjson``: one event per line, appended a whole batch at a time
  and fsync'd before ``append`` returns, so a power cut loses at most the batch
  being written.
- ``events-<tag>.pos``: ``<inode> <offset>``, the first byte not yet delivered,
  replaced atomically (write, fsync, rename). It names the data file's inode
  because compaction swaps that file: a position left over from the previous
  file reads as "start from 0", which re-sends rather than skips.

A power cut in the middle of an append leaves a last line without its newline,
or with garbage in it. Reading skips such a line and counts it
(``corrupt_skipped``); the next append first ends it with a newline so it can
never run into the next record. Every record is a JSON object, and no prefix of
a JSON object is itself valid JSON, so a torn line is always recognised.

The queue holds at most ``max_bytes`` of undelivered events. Past that the
oldest are dropped and counted (``dropped_overflow``): for telemetry the newest
reading matters most, and a full SD card stops the whole device. An event whose
line alone is larger than ``max_bytes`` can never fit, so it is left out and
counted on its own (``dropped_oversize``) before the cap is applied: dropping
the oldest until the rest fit would otherwise have gone on through the newest
and emptied the queue for that one event (the Node SDK's
spill file does the same).

The tag ties the queue to its key. A queued event is replayed with
the key the client runs with, and the key decides the project, so a file named
for nothing replayed one key's events into another key's project when the
device was restarted with a different key. ``<tag>`` is the first 16 hex
characters of ``key_mark``, a domain-separated SHA-256 of the key: it tells keys
apart and cannot be turned back into one. Another key's files, and the untagged
``events.ndjson`` of SDK versions before this, are never read, changed or
removed; ``foreign`` lists those that still hold events, and ``adopt`` moves
another key's events in only when the caller names that key.

The SD card is the reason the queue is only written when sending fails
(``DeviceClient`` spills a batch after a failed attempt). Writing every event
as it is tracked would wear the card at sensor rate.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import stat
import threading
from typing import BinaryIO, List, Optional, Tuple

from metricsis.event import BufferedEvent, EventValidationError, check_identity, is_event_id

try:
    import fcntl
except ImportError:  # pragma: no cover - not a Raspberry Pi; the lock is advisory anyway
    fcntl = None  # type: ignore[assignment]

# The names the first SDK versions used for every key. Never read now.
LEGACY_DATA_NAME = "events.ndjson"
LEGACY_POS_NAME = "events.pos"
LOCK_NAME = "queue.lock"
_KEY_MARK_DOMAIN = b"metricsis-pi-queue\x00"
_MARK_RE = re.compile(r"[0-9a-f]{32}")
_TAGGED_DATA_RE = re.compile(r"events-([0-9a-f]{16})\.ndjson")

DEFAULT_MAX_BYTES = 50 * 1024 * 1024
# Compaction rewrites the undelivered tail into a new file. It runs when the
# delivered prefix is at least this large and at least half the file, so the
# rewrite costs at most as much as what was already written.
_COMPACT_MIN_BYTES = 1024 * 1024
_READ_CHUNK = 64 * 1024
# The times a queued event may carry: any device clock's (one that starts in 1970,
# with an event time up to a year before it) and at most the year 2200, the bound of
# the clock check. Outside them is not a time the client wrote, and one far enough
# outside cannot be formatted at all.
_MIN_TIME = -2.0 * 366 * 86400
_MAX_TIME = 7_258_118_400.0


# Whoever can write the queue's files can put events into the project (they are
# replayed with the device's key), and whoever can read them sees every event.
# So the files are 0600 whatever the umask, no symbolic link is followed, and a
# file that belongs to another user or that every user may write is refused, not
# replayed. A directory the queue creates is 0700. One that was there already is
# never changed (it may be shared with other programs, or be /tmp): it is refused
# when another user can write it, since they could swap the files, and used as it
# is when they can only read it, which shows them the names and nothing else. The SDK for Node does the same with its spill file (node
# persistence.ts). A group-writable file of this user's is tightened rather
# than refused: versions before this check created the files with the umask,
# and 002 is a common one, so refusing them would strand a queue on upgrade.
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_NONBLOCK = getattr(os, "O_NONBLOCK", 0)


def _owner() -> Optional[int]:
    geteuid = getattr(os, "geteuid", None)
    return geteuid() if geteuid is not None else None


def _make_private_dir(directory: str) -> None:
    os.makedirs(os.path.dirname(directory), exist_ok=True)
    try:
        os.mkdir(directory, 0o700)
    except FileExistsError:
        pass  # checked below, and left as it is
    info = os.stat(directory)
    if not stat.S_ISDIR(info.st_mode):
        raise QueueRefusedError("the queue directory %s is not a directory" % directory)
    owner = _owner()
    if owner is not None and info.st_uid != owner:
        raise QueueRefusedError("the queue directory %s belongs to another user" % directory)
    if owner is not None and info.st_mode & 0o022:
        # The sticky bit of /tmp is no help: it stops others from removing the
        # files, not from putting theirs there first.
        raise QueueRefusedError(
            "the queue directory %s can be written by other users (mode %04o). Give the queue a "
            "directory of its own, or take the permission away with chmod go-w"
            % (directory, stat.S_IMODE(info.st_mode)))


def _open_private(path: str, flags: int) -> BinaryIO:
    """``path`` opened unbuffered in binary mode, created 0600 if it is new.
    Unbuffered, so that bytes a full disk refused are not kept in the file object
    and written later, in the middle of something else."""
    try:
        fd = os.open(path, flags | _NOFOLLOW | _CLOEXEC, 0o600)
    except OSError as err:
        if err.errno == errno.ELOOP:
            raise QueueRefusedError("%s is a symbolic link" % path) from None
        raise
    try:
        info = os.fstat(fd)
        owner = _owner()
        if not stat.S_ISREG(info.st_mode):
            raise QueueRefusedError("%s is not a regular file" % path)
        if owner is not None and (info.st_uid != owner or info.st_mode & 0o002):
            raise QueueRefusedError("%s belongs to another user or every user may write it" % path)
        if owner is not None and info.st_mode & 0o077:
            os.fchmod(fd, 0o600)
    except BaseException:
        os.close(fd)
        raise
    if flags & os.O_WRONLY:
        mode = "wb"
    elif flags & os.O_RDWR:
        mode = "ab+" if flags & os.O_APPEND else "rb+"
    else:
        mode = "rb"
    return os.fdopen(fd, mode, buffering=0)  # type: ignore[return-value]


def _write_all(handle: BinaryIO, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[handle.write(view):]


def _read_all(handle: BinaryIO, start: int, size: int) -> bytes:
    """``size`` bytes from ``start``, or fewer at the end of the file."""
    handle.seek(start)
    parts = []
    while size > 0:
        block = handle.read(size)
        if not block:
            break
        parts.append(block)
        size -= len(block)
    return b"".join(parts)


def key_mark(api_key: str) -> str:
    """The key's mark: 32 hex characters that tell keys apart and cannot be
    turned back into the key. The queue holds the mark, never the key."""
    return hashlib.sha256(_KEY_MARK_DOMAIN + api_key.encode("utf-8")).hexdigest()[:32]


def data_name(mark: str) -> str:
    return "events-%s.ndjson" % mark[:16]


def pos_name(mark: str) -> str:
    return "events-%s.pos" % mark[:16]


def _lines(handle: BinaryIO, start: int, size: int):  # type: ignore[no-untyped-def]
    """(line, offset after it) for each complete line of ``handle`` from
    ``start`` up to ``size``. A last line without a newline is not one."""
    handle.seek(start)
    position = start
    pending = b""
    while position + len(pending) < size:
        block = handle.read(min(_READ_CHUNK, size - position - len(pending)))
        if not block:
            break
        pending += block
        while True:
            cut = pending.find(b"\n")
            if cut < 0:
                break
            line, pending = pending[:cut], pending[cut + 1:]
            position += cut + 1
            yield line, position


def _read_pos(pos_path: str, data: BinaryIO) -> int:
    """The offset a position file holds for ``data``, or 0 when it names
    another inode (a compaction swapped the file) or cannot be read."""
    try:
        with _open_private(pos_path, os.O_RDONLY) as handle:
            parts = handle.read().decode("ascii").split()
    except FileNotFoundError:
        return 0
    except (OSError, UnicodeDecodeError):
        # A position that cannot be read re-sends from the start; one that
        # is a link or another user's is refused like the data file.
        return 0
    if len(parts) != 2 or not all(part.isdigit() for part in parts):
        return 0
    if int(parts[0]) != os.fstat(data.fileno()).st_ino:
        return 0
    return int(parts[1])


def _read_only(path: str) -> Optional[Tuple[int, int, bytes]]:
    """(inode, size, the first 64 bytes) of a regular file, read without
    following a link, blocking on a FIFO or changing its mode: for files that
    are another key's, which this client must leave exactly as they are."""
    try:
        fd = os.open(path, os.O_RDONLY | _NOFOLLOW | _NONBLOCK | _CLOEXEC)
    except OSError:
        return None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return None
        return info.st_ino, info.st_size, os.read(fd, 64)
    except OSError:
        return None
    finally:
        os.close(fd)


def _foreign_pending(data_path: str, pos_path: str) -> int:
    """Bytes another key's queue has not delivered (its whole size when the
    position does not name it); 0 when there is no such regular file."""
    data = _read_only(data_path)
    if data is None:
        return 0
    inode, size, _head = data
    pos = _read_only(pos_path)
    if pos is not None:
        parts = pos[2].decode("ascii", "replace").split()
        if (len(parts) == 2 and all(part.isdigit() for part in parts)
                and int(parts[0]) == inode and int(parts[1]) <= size):
            return size - int(parts[1])
    return size


class QueueLockedError(RuntimeError):
    """Another process already uses this queue directory."""


class QueueRefusedError(RuntimeError):
    """The queue directory or one of its files is not safe to use: a link,
    another user's, or writable by others."""


def encode_record(event: BufferedEvent) -> bytes:
    """One event as one line. The payload is embedded as the bytes the client
    encoded, so nothing about its structure changes on the way through disk."""
    return b"".join((
        b'{"id":"', event.event_id.encode("ascii"),
        b'","type":"', event.event_type.encode("ascii"),
        b'","device":', event.device_json,
        b',"time":', repr(float(event.time)).encode("ascii"),
        b',"payload":', event.payload_json,
        b"}\n",
    ))


def decode_record(line: bytes) -> Optional[BufferedEvent]:
    """The event a line holds, or None for a line that is torn, damaged or not
    ours. Never raises: one bad line must not stop the good ones behind it."""
    try:
        return _decode(line)
    except (ValueError, OverflowError, OSError, RecursionError, EventValidationError):
        return None


def _no_constant(name: str) -> object:
    raise ValueError("%s is not JSON" % name)


def _decode(line: bytes) -> Optional[BufferedEvent]:
    record = json.loads(line, parse_constant=_no_constant)
    if not isinstance(record, dict):
        return None
    event_id, event_type = record.get("id"), record.get("type")
    device, moment, payload = record.get("device"), record.get("time"), record.get("payload")
    if not (isinstance(event_id, str) and is_event_id(event_id) and isinstance(event_type, str)
            and isinstance(device, str) and isinstance(moment, (int, float)) and not isinstance(moment, bool)
            and isinstance(payload, dict)):
        return None
    check_identity(event_type, device)
    if not _MIN_TIME <= moment <= _MAX_TIME:
        return None
    # A number too large for a float (1e999) is read as infinity: not JSON either.
    raw = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    return BufferedEvent(event_id, event_type, device, float(moment), raw)


class DiskQueue:
    """A FIFO of events on disk. Thread-safe; one process per directory."""

    def __init__(self, directory: str, max_bytes: int = DEFAULT_MAX_BYTES, *, key_mark: str) -> None:
        if max_bytes < 4096:
            raise ValueError("max_bytes must be at least 4096")
        if not isinstance(key_mark, str) or _MARK_RE.fullmatch(key_mark) is None:
            raise ValueError("key_mark must be the 32 hex characters key_mark() returns")
        self._mark = key_mark
        self._dir = os.path.abspath(directory)
        self._max = int(max_bytes)
        self._lock = threading.Lock()
        _make_private_dir(self._dir)
        self._lock_file = _open_private(os.path.join(self._dir, LOCK_NAME), os.O_RDWR | os.O_CREAT)
        if fcntl is not None:
            try:
                fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as err:
                self._lock_file.close()
                if err.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                    raise QueueLockedError("another process is using the queue directory %s" % self._dir) from None
                raise
        self._data_path = os.path.join(self._dir, data_name(key_mark))
        self._pos_path = os.path.join(self._dir, pos_name(key_mark))
        try:
            self._data = _open_private(self._data_path, os.O_RDWR | os.O_CREAT | os.O_APPEND)
        except BaseException:
            self._lock_file.close()
            raise
        self._closed = False
        self.dropped_overflow = 0
        # Events never written because their line alone is over the cap.
        self.dropped_oversize = 0
        self.corrupt_skipped = 0
        # Bytes that compactions took from the front of the file. The offsets of
        # peek and commit count them, so one taken before a compaction (an append
        # over the cap can trigger it) never points into the wrong events.
        self._base = 0
        try:
            self._pos = _read_pos(self._pos_path, self._data)
            self._size = os.fstat(self._data.fileno()).st_size
            if self._pos > self._size:
                self._pos = 0
            # Complete lines waiting (a torn tail is not one), counted once at
            # start and then kept by append and commit.
            self._count = self._count_records()
            # Files of other keys (and of versions before the tag) that still
            # hold events: (path, bytes not yet delivered). Read once, at
            # start, for the client to say so; nothing here sends or touches them.
            self.foreign: List[Tuple[str, int]] = self._scan_foreign()
        except BaseException:
            # The caller gets no queue to close, so the lock must not outlive this.
            self._data.close()
            self._lock_file.close()
            raise

    # ---------------------------------------------------------------- public

    def __len__(self) -> int:
        with self._lock:
            return self._count

    @property
    def pending_bytes(self) -> int:
        with self._lock:
            return self._size - self._pos

    def append(self, events: List[BufferedEvent]) -> int:
        """Writes the events as one batch and fsyncs. Returns how many old
        events the byte cap pushed out. An event larger than the cap on its own
        is not written and is counted in ``dropped_oversize`` instead."""
        if not events:
            return 0
        lines = [encode_record(event) for event in events]
        with self._lock:
            self._check_open()
            kept = self._fitting_locked(lines)
            if not kept:
                return 0
            return self._append_locked(b"".join(kept), len(kept))

    def adopt(self, other_mark: str) -> int:
        """Moves the undelivered events of the key whose mark is ``other_mark``
        into this queue, after this queue's own, and removes that key's files.
        Returns how many events moved. Only for a caller who knows both keys
        belong to the same project (a rotated key): the queue cannot tell.

        The events are on disk here (fsync'd) before the other files go, so a
        crash in between re-sends them on the next adoption; the platform drops
        an event id it already has (24 hours by default), so it duplicates at
        worst and never loses them. The byte cap applies to the sum: past it the
        oldest are dropped and counted in ``dropped_overflow`` as usual."""
        if not isinstance(other_mark, str) or _MARK_RE.fullmatch(other_mark) is None:
            raise ValueError("other_mark must be the 32 hex characters key_mark() returns")
        with self._lock:
            self._check_open()
            if other_mark[:16] == self._mark[:16]:
                return 0
            return self._adopt_locked(os.path.join(self._dir, data_name(other_mark)),
                                      os.path.join(self._dir, pos_name(other_mark)))

    def adopt_legacy(self) -> int:
        """``adopt`` for the untagged ``events.ndjson`` of SDK versions before
        the tag, whose key nobody recorded: only for a caller who knows the
        device wrote it with this queue's key."""
        with self._lock:
            self._check_open()
            return self._adopt_locked(os.path.join(self._dir, LEGACY_DATA_NAME),
                                      os.path.join(self._dir, LEGACY_POS_NAME))

    def peek(self, max_events: int, max_bytes: int) -> Tuple[List[BufferedEvent], int]:
        """The oldest events, at most ``max_events`` and about ``max_bytes`` of
        serialized size, and the offset to pass to ``commit`` once they are
        delivered. Nothing is removed until then."""
        with self._lock:
            self._check_open()
            events: List[BufferedEvent] = []
            offset = self._pos
            used = 0
            skipped_before = self.corrupt_skipped
            for line, end in self._lines_locked(self._pos):
                event = decode_record(line)
                if event is None:
                    self.corrupt_skipped += 1
                    offset = end
                    continue
                if events and (len(events) >= max_events or used + event.size > max_bytes):
                    break
                events.append(event)
                used += event.size
                offset = end
                if len(events) >= max_events:
                    break
            if self.corrupt_skipped != skipped_before and not events:
                # Only bad lines before the end: step past them now, so they
                # are counted once and never read again.
                self._commit_locked(offset)
            return events, self._base + offset

    def commit(self, offset: int) -> None:
        """Marks everything before ``offset`` (from ``peek``) as delivered. What
        the byte cap dropped past it meanwhile stays dropped."""
        with self._lock:
            self._check_open()
            self._commit_locked(max(offset - self._base, self._pos))

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._data.close()
            if fcntl is not None:
                # Said, not left to the close: a child forked a moment ago may
                # still have the same lock open.
                try:
                    fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
            self._lock_file.close()

    def abandon_after_fork(self) -> None:
        """In a forked child: lets go of the parent's queue without touching it.
        The descriptors are closed, never unlocked, because the lock is one lock
        for both processes and unlocking it here would take it from the parent."""
        self._lock = threading.Lock()
        self._closed = True
        for handle in (self._data, self._lock_file):
            try:
                handle.close()
            except OSError:
                pass

    # ---------------------------------------------------------------- inside

    def _adopt_locked(self, other_data: str, other_pos: str) -> int:
        try:
            # Non-blocking: a FIFO under that name must not hang the start.
            source = _open_private(other_data, os.O_RDONLY | _NONBLOCK)
        except FileNotFoundError:
            return 0
        moved = 0
        with source:
            start = _read_pos(other_pos, source)
            size = os.fstat(source.fileno()).st_size
            if start > size:
                start = 0
            batch: List[bytes] = []
            batch_bytes = 0
            last_end = start
            for line, last_end in _lines(source, start, size):
                if decode_record(line) is None:
                    self.corrupt_skipped += 1
                    continue
                if len(line) + 1 > self._max:
                    # Written under a larger cap: it can never fit in this one.
                    self.dropped_oversize += 1
                    continue
                batch.append(line + b"\n")
                batch_bytes += len(line) + 1
                if batch_bytes >= _READ_CHUNK * 16:
                    self._append_locked(b"".join(batch), len(batch))
                    moved += len(batch)
                    batch, batch_bytes = [], 0
            if batch:
                self._append_locked(b"".join(batch), len(batch))
                moved += len(batch)
            if last_end < size:
                # A last line a power cut left without its newline goes
                # with the file: say so, rather than lose it unseen.
                self.corrupt_skipped += 1
        # Our file may be new this run: its directory entry is made durable
        # before the old one goes. Then the data file first: a position
        # left without its file is harmless, a file left without its
        # position re-sends from 0.
        self._fsync_dir()
        os.unlink(other_data)
        try:
            os.unlink(other_pos)
        except FileNotFoundError:
            pass
        self._fsync_dir()
        self.foreign = [entry for entry in self.foreign if entry[0] != other_data]
        return moved

    def _append_locked(self, chunk: bytes, records: int) -> int:
        """Appends whole lines (``records`` of them) and fsyncs; returns how many
        old events the byte cap pushed out. All or nothing: when the write or the
        fsync fails (a full card), the file is put back as it was and the error
        raised, so the caller still has the events and the queue still works."""
        torn = self._size > 0 and not self._ends_with_newline()
        if torn:
            # A torn last line from a power cut: end it, so it stays one bad
            # line that reading skips, instead of running into this batch.
            chunk = b"\n" + chunk
        try:
            _write_all(self._data, chunk)  # O_APPEND: always at the end
            os.fsync(self._data.fileno())
        except BaseException:
            self._undo_append_locked()
            raise
        self._size += len(chunk)
        self._count += records + (1 if torn else 0)
        return self._enforce_cap_locked()

    def _undo_append_locked(self) -> None:
        try:
            os.ftruncate(self._data.fileno(), self._size)
        except OSError:
            pass
        actual = os.fstat(self._data.fileno()).st_size
        if actual != self._size:
            # The file could not be cut back: go on from what it really holds.
            # A half line at its end is torn, which the next append ends.
            self._size = actual
            self._count = self._count_records()

    def _fitting_locked(self, lines: List[bytes]) -> List[bytes]:
        """The lines that fit under the cap on their own; the others are counted
        in ``dropped_oversize``. Without this, the cap's loop below would drop
        every older event and then the oversized one too."""
        kept = [line for line in lines if len(line) <= self._max]
        self.dropped_oversize += len(lines) - len(kept)
        return kept

    def _check_open(self) -> None:
        if self._closed:
            raise ValueError("the disk queue is closed")

    def _ends_with_newline(self) -> bool:
        self._data.seek(self._size - 1)
        return self._data.read(1) == b"\n"

    def _lines_locked(self, start: int):  # type: ignore[no-untyped-def]
        """(line, offset after it) for each complete line from ``start``. A last
        line without a newline is torn (or still being written by nobody, since
        this process holds the lock) and is left alone."""
        return _lines(self._data, start, self._size)

    def _scan_foreign(self) -> List[Tuple[str, int]]:
        found: List[Tuple[str, int]] = []
        for name in sorted(os.listdir(self._dir)):
            if name == LEGACY_DATA_NAME:
                pos_path = os.path.join(self._dir, LEGACY_POS_NAME)
            else:
                match = _TAGGED_DATA_RE.fullmatch(name)
                if match is None or match.group(1) == self._mark[:16]:
                    continue
                pos_path = os.path.join(self._dir, "events-%s.pos" % match.group(1))
            pending = _foreign_pending(os.path.join(self._dir, name), pos_path)
            if pending > 0:
                found.append((os.path.join(self._dir, name), pending))
        return found

    def _count_records(self) -> int:
        count = 0
        for _line, _end in self._lines_locked(self._pos):
            count += 1
        return count

    def _commit_locked(self, offset: int) -> None:
        if offset < self._pos or offset > self._size:
            raise ValueError("commit offset out of range")
        # The count is the complete lines between the position and the end, so
        # what leaves is the newlines in the range, bad lines included.
        passed = _read_all(self._data, self._pos, offset - self._pos)
        self._count = max(0, self._count - passed.count(b"\n"))
        self._pos = offset
        if self._pos == self._size:
            # Everything delivered: start a fresh, empty file.
            self._replace_locked(b"")
        elif self._pos >= _COMPACT_MIN_BYTES and self._pos * 2 >= self._size:
            self._replace_locked(_read_all(self._data, self._pos, self._size - self._pos))
        else:
            self._write_pos_locked()

    def _replace_locked(self, content: bytes) -> None:
        """Swaps in a data file holding ``content``. The new file is complete on
        disk before the rename; the position written after it names the new
        inode, and a crash between the two leaves a position naming the old
        inode, which reads as 0 of the new file: nothing undelivered is lost."""
        temp = self._data_path + ".tmp"
        # The handle that wrote the new file goes on as the queue's own, so there
        # is no step after the rename that could fail and leave the old one in use.
        fresh = _open_private(temp, os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
        try:
            _write_all(fresh, content)
            os.fsync(fresh.fileno())
            os.replace(temp, self._data_path)
        except BaseException:
            fresh.close()
            raise
        self._fsync_dir()
        self._data.close()
        self._data = fresh
        self._base += self._pos
        self._size = len(content)
        self._pos = 0
        self._write_pos_locked()

    def _write_pos_locked(self) -> None:
        inode = os.fstat(self._data.fileno()).st_ino
        temp = self._pos_path + ".tmp"
        with _open_private(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC) as handle:
            _write_all(handle, b"%d %d\n" % (inode, self._pos))
            os.fsync(handle.fileno())
        os.replace(temp, self._pos_path)
        self._fsync_dir()

    def _enforce_cap_locked(self) -> int:
        if self._size - self._pos <= self._max:
            return 0
        dropped = 0
        offset = self._pos
        for _line, end in self._lines_locked(self._pos):
            offset = end
            dropped += 1
            if self._size - offset <= self._max:
                break
        self.dropped_overflow += dropped
        try:
            self._commit_locked(offset)
        except OSError:
            # The new events are safe on disk and the position has moved in
            # memory; the next commit writes it.
            pass
        return dropped

    def _fsync_dir(self) -> None:
        try:
            fd = os.open(self._dir, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)
