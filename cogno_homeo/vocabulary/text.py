"""One accent-and-case fold, for comparing two texts.

Two spellings of the same word («José», «JOSE», «jose») fold to the same string. The result is for
COMPARING: it is never shown and never the text itself. A key that is already stored somewhere keeps the
fold it was stored with, whichever that was: this one would miss it.
"""

from __future__ import annotations

import unicodedata
from typing import Optional

__all__ = ["fold"]


def fold(value: "Optional[str]") -> str:
    """``value`` without its accents and without its case. ``None``, and whatever is no text, is ``""``.

    The order is NFKD, then the combining marks dropped, then ``casefold``. Decomposing FIRST is what makes
    the fold idempotent: a compatibility letter such as «𝐀» decomposes to an upper-case one, so a change of
    case made before it would be undone. A letter that does not decompose («ł», «И») is kept."""
    try:
        folded = unicodedata.normalize("NFKD", value or "")
    except Exception:  # not a text, or a value that refuses even to be asked
        return ""
    return "".join(ch for ch in folded if not unicodedata.combining(ch)).casefold()
