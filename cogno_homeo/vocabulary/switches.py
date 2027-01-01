"""The words that turn a setting on and off."""

from __future__ import annotations

from typing import TypeVar, Union

__all__ = ["OFF", "ON", "read_switch"]

#: The words that say yes to a setting.
ON: "frozenset[str]" = frozenset({"1", "true", "yes", "on"})

#: The words that say no to one.
OFF: "frozenset[str]" = frozenset({"0", "false", "no", "off"})

_Default = TypeVar("_Default")


def read_switch(value: object, default: _Default) -> "Union[bool, _Default]":
    """``True`` for a word of :data:`ON` and ``False`` for one of :data:`OFF`, in any case and with spaces
    around it. A bool is itself. Anything else is ``default``, exactly as it was given: an unknown word, an
    empty one, ``None``, and also a number, because the ``1`` that is a switch is the WORD.

    ``default`` has none of its own: a setting that nobody can read is born on for one reader, off for
    another, and for a third (``None``) it is a question to ask."""
    if value is True or value is False:
        return value
    try:
        word = str.strip(value).lower()  # type: ignore[arg-type]
    except Exception:  # not a text
        return default
    return True if word in ON else False if word in OFF else default
