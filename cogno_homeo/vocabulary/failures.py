"""The HTTP status an exception carries, and nothing else of it.

An exception of an HTTP client or of a provider's SDK may quote the request it is about: its address, a
header, a credential. So its TEXT is never read here, not even to look for a number in it.
"""

from __future__ import annotations

from typing import Any, Callable, Optional

__all__ = ["http_status"]

#: Where a status stands, in the order they are asked: on the error, on its response, and in the ``dict``
#: an AWS SDK puts where the others put a response.
_PLACES: "tuple[Callable[[Any], object], ...]" = (
    lambda error: error.status_code,
    lambda error: error.response.status_code,
    lambda error: error.response["ResponseMetadata"]["HTTPStatusCode"],
)


def http_status(error: object) -> "Optional[int]":
    """The status of the answer behind ``error``, or ``None`` when there was none (a timeout, a connection
    that never opened, an exception about something else).

    Only a whole number is a status. A text, a bool or an attribute that raises is not one, and the next
    place is asked."""
    for place in _PLACES:
        try:
            status = place(error)
            if isinstance(status, int) and not isinstance(status, bool):
                return int(status)
        except Exception:  # that place is not there, or refuses to be read
            continue
    return None
