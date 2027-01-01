"""The family of a language code: ``pt`` of ``pt-BR``.

Which languages a reader speaks, and which one it falls back to, are the reader's: there is no list here
and no default.
"""

from __future__ import annotations

import re
from typing import Optional

__all__ = ["language_family"]

_FAMILY = re.compile(r"[a-z]*")


def language_family(code: "Optional[str]") -> str:
    """The letters, in lower case, before the first character that is none: ``pt-BR``, ``pt_BR`` and
    `` PT `` are ``pt``, and ``spa`` is ``spa``. ``""`` when there are none, which is also what ``None``, a
    number and a code in another alphabet answer: a language code is written with the letters a to z."""
    try:
        found = _FAMILY.match(str.strip(code or "").lower())
    except Exception:  # not a text, or a value that refuses even to be asked
        return ""
    return found.group() if found else ""
