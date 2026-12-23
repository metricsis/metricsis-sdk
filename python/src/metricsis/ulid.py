"""ULID minting for the client's own event ids.

The id is minted when the event is created and sent unchanged on every retry,
which is what lets the server answer a repeat as a duplicate instead of storing
the event twice (API reference section 8).
"""

from __future__ import annotations

import secrets
import threading
import time
from typing import Optional

_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_MAX_TIME_MS = (1 << 48) - 1
_MAX_RANDOM = (1 << 80) - 1


def encode(time_ms: int, randomness: int) -> str:
    """Encodes a 48-bit millisecond time and 80 random bits as 26 characters."""
    if not 0 <= time_ms <= _MAX_TIME_MS:
        raise ValueError("ULID time out of range")
    if not 0 <= randomness <= _MAX_RANDOM:
        raise ValueError("ULID randomness out of range")
    value = (time_ms << 80) | randomness
    chars = []
    for _ in range(26):
        chars.append(_ALPHABET[value & 31])
        value >>= 5
    return "".join(reversed(chars))


class UlidFactory:
    """Monotonic within a process: two ids minted in the same millisecond still
    sort in the order they were minted."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._last_ms = -1
        self._last_random = 0

    def new(self, now_ms: Optional[int] = None) -> str:
        ms = int(time.time() * 1000) if now_ms is None else now_ms
        with self._lock:
            if ms <= self._last_ms:
                # Same millisecond (or the clock stepped back): count up from the
                # last random part so the order holds.
                ms = self._last_ms
                self._last_random += 1
                if self._last_random > _MAX_RANDOM:
                    ms += 1
                    self._last_random = int.from_bytes(secrets.token_bytes(10), "big")
            else:
                self._last_random = int.from_bytes(secrets.token_bytes(10), "big")
            self._last_ms = ms
            return encode(ms, self._last_random)
