"""The API key, held so that it is never printed by accident."""

from __future__ import annotations


class _Secret:
    """Holds the API key so that a repr, a traceback with locals or an error
    tracker's variable dump shows ``***`` instead of the key. The client and
    both transports keep the key only in one of these."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return "***"

    __str__ = __repr__
