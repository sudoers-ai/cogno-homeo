"""An event loop whose clock the tests own: waiting costs nothing and takes exactly as long as
it says.

The loop asks its selector to sleep until the next timer; this selector moves the clock there
instead. A schedule in seconds or hours runs in no time and always the same way, and "nothing
will ever happen again" is an error rather than a test that hangs.

Time does not tell two moments of the same instant apart. The loop's TURNS do: ``at_turn`` calls
something between two of them, the finest place another callback can put a cancellation."""

from __future__ import annotations

import asyncio
import selectors
from typing import Any, Callable, Coroutine


class _Selector(selectors.DefaultSelector):
    def __init__(self, limit_s: float) -> None:
        super().__init__()
        self.now = 0.0
        self.limit_s = limit_s
        self.turn = 0
        self.at: dict[int, Callable[[], object]] = {}

    def select(self, timeout: Any = None) -> Any:
        self.turn += 1
        ready = super().select(0)
        if self.turn in self.at:
            self.at.pop(self.turn)()
            return ready                             # it may have made something ready: no waiting
        if ready or (timeout is not None and timeout <= 0):
            return ready
        if timeout is None:
            raise AssertionError(f"t={self.now}: everybody waits and no timer is left")
        self.now = round(self.now + timeout, 9)      # 60.0 and not 59.99999999999474
        if self.now > self.limit_s:
            raise AssertionError(f"still running at t={self.now}")
        return ready


class VirtualLoop(asyncio.SelectorEventLoop):
    """``errors`` is what asyncio would have logged by itself, as it hands it to a loop's
    exception handler."""

    def __init__(self, limit_s: float) -> None:
        self._virtual = _Selector(limit_s)
        super().__init__(self._virtual)
        self.errors: list[dict[str, Any]] = []
        self.set_exception_handler(lambda _loop, context: self.errors.append(context))

    def time(self) -> float:
        return self._virtual.now

    @property
    def turn(self) -> int:
        """How many times the loop went round, this one included."""
        return self._virtual.turn

    def at_turn(self, turn: int, call: Callable[[], object]) -> None:
        """``call()`` as turn number ``turn`` starts, before anything that turn runs."""
        self._virtual.at[turn] = call


def run_virtual(main: Coroutine[Any, Any, Any], *, limit_s: float = 20_000.0) -> Any:
    """``asyncio.run`` on a :class:`VirtualLoop` that starts at 0."""
    loop = VirtualLoop(limit_s)
    try:
        return loop.run_until_complete(main)
    finally:
        left = asyncio.all_tasks(loop)
        for task in left:
            task.cancel()
        if left:
            loop.run_until_complete(asyncio.wait(left, timeout=60.0))
        loop.close()
