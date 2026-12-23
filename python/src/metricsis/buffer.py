"""The bounded in-memory buffer.

Overflow policy is drop-oldest with a counter: for telemetry the newest reading
supersedes the oldest, and a loss is counted, never silent.
"""

from __future__ import annotations

import threading
from collections import deque
from typing import Deque, List

from .event import BufferedEvent


class Buffer:
    def __init__(self, max_events: int, max_bytes: int) -> None:
        self._max_events = max_events
        self._max_bytes = max_bytes
        self._items: Deque[BufferedEvent] = deque()
        self._bytes = 0
        self._lock = threading.Lock()

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)

    @property
    def size_bytes(self) -> int:
        with self._lock:
            return self._bytes

    def reset_lock(self) -> None:
        """Replaces the lock in a forked child, where the parent's lock may have
        been held by a thread that does not exist there."""
        self._lock = threading.Lock()

    def clear(self) -> None:
        with self._lock:
            self._items.clear()
            self._bytes = 0

    def append(self, event: BufferedEvent) -> int:
        """Adds an event at the tail; returns how many old events were dropped."""
        with self._lock:
            self._items.append(event)
            self._bytes += event.size
            return self._trim()

    def push_front(self, events: List[BufferedEvent]) -> int:
        """Returns events to the head, keeping their order. Returns how many
        events the cap pushed out (the oldest, which are these or older)."""
        if not events:
            return 0
        with self._lock:
            self._items.extendleft(reversed(events))
            self._bytes += sum(e.size for e in events)
            return self._trim()

    def take(self, max_events: int, max_bytes: int) -> List[BufferedEvent]:
        """Removes up to ``max_events`` events from the head whose serialized
        size fits ``max_bytes`` (always at least one, so an oversized event is
        decided by the server instead of blocking the queue)."""
        out: List[BufferedEvent] = []
        total = 0
        with self._lock:
            while self._items and len(out) < max_events:
                head = self._items[0]
                # Each event costs its own size plus one separating comma; the
                # envelope is covered by the guard band below the server's limit.
                if out and total + head.size + 1 > max_bytes:
                    break
                self._items.popleft()
                self._bytes -= head.size
                total += head.size + 1
                out.append(head)
        return out

    def _trim(self) -> int:
        dropped = 0
        while self._items and (len(self._items) > self._max_events or self._bytes > self._max_bytes):
            old = self._items.popleft()
            self._bytes -= old.size
            dropped += 1
        return dropped
