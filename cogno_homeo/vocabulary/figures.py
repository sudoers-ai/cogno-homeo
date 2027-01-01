"""Is a value somebody else gave a number at all?"""

from __future__ import annotations

import math
from typing import Optional

__all__ = ["finite", "is_finite"]


def finite(value: object) -> "Optional[float]":
    """``value`` as a finite float, or ``None``: a bool, a text, NaN, an infinity and a whole number no
    float can hold are not one. Neither is a ``Decimal`` or a ``Fraction``: convert those yourself.

    ``None`` is «this is not a number», never zero and never «no limit»."""
    try:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        number = float(value)
    except Exception:  # a whole number too large for a float, or a value that refuses to be asked
        return None
    return number if math.isfinite(number) else None


def is_finite(value: object) -> bool:
    """Would :func:`finite` give a number for ``value``?"""
    return finite(value) is not None
