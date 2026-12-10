"""When did each background loop last WORK — the fact a health check could not state.

A background loop of a long-running process can stop in three ways that a naive health check
sees none of:

* it DIED (the task ended; a task spawner may write one ``worker_died`` log line and nothing
  reads it);
* it FAILS on every tick (a sweep that failed on every tick for days — one WARNING per tick, the
  health check answering "schema ok" the whole time; or a loop whose tick sat inside
  ``contextlib.suppress(Exception)`` and had no line at all);
* it is SILENT (a tick that hangs neither fails nor ends).

This module is the registry those three are read from. It is a NOTEBOOK, not a supervisor: it
restarts nothing and decides nothing. Its readers are an availability monitor (which turns a bad
state into an incident) and a health endpoint (which shows the state, never the error).

**Process-local**: the loops it describes run in this process. A standalone worker in another
process is not in this notebook — its own heartbeat is its record.

**"Insufficient" is a state** (:data:`INSUFFICIENT`): a loop that has not finished one tick yet,
or one whose ticks nobody reports, has NO data — it is never called ``ok`` and never called bad.
Only a loop that was seen working can be seen to stop.
"""

from __future__ import annotations

import contextlib
import logging
import re
import time
from dataclasses import dataclass
from typing import Callable, Iterator, Optional

log = logging.getLogger(__name__)

OK = "ok"
#: :data:`FAILURES_BEFORE_FAILING` consecutive ticks raised.
FAILING = "failing"
#: No tick finished well for longer than the loop's interval allows (:func:`silent_after_s`).
SILENT = "silent"
#: The task ended on its own (a ``worker_died`` log line). Only a new process brings it back.
DIED = "died"
#: No data: never ticked, or its ticks are not reported. Never an alert.
INSUFFICIENT = "insufficient"
STATES: tuple[str, ...] = (OK, FAILING, SILENT, DIED, INSUFFICIENT)
#: The states that mean the loop is NOT doing its work.
BAD: tuple[str, ...] = (FAILING, SILENT, DIED)

#: Three consecutive failed ticks — one failed tick is a deploy or a blip, three in a row is a
#: loop that stopped working.
FAILURES_BEFORE_FAILING = 3
#: A loop is silent after this many of its own intervals without a tick that finished well…
SILENT_FACTOR = 3.0
#: …and never before this many seconds: a short-interval loop (e.g. 60 s) may legitimately spend
#: minutes inside one tick, and "three intervals" of it would call a busy tick a dead loop.
SILENT_FLOOR_S = 900.0

_NAME = re.compile(r"[^a-z0-9_]+")
_ERROR = re.compile(r"[^A-Za-z0-9_]+")


def silent_after_s(every_s: float) -> float:
    """How long without a good tick before a loop of this interval is :data:`SILENT`."""
    return max(SILENT_FACTOR * float(every_s), SILENT_FLOOR_S)


def clean_name(name: str) -> str:
    """A loop name as it may be shown: ``[a-z0-9_]`` only, bounded. The names are the
    spawn literals; this is the guard for whatever else arrives."""
    return _NAME.sub("_", str(name or "").strip().lower())[:40] or "unnamed"


def error_name(error: object) -> str:
    """The TYPE of an error, never its message: a driver error can carry a tenant, a document
    or SQL values, and this notebook is read by a health endpoint's neighbours and by an alert."""
    if error is None or error == "":
        return ""
    if isinstance(error, BaseException):
        return type(error).__name__
    return _ERROR.sub("_", str(error).strip())[:60]


@dataclass
class _Loop:
    declared_at: float
    every_s: Optional[float] = None
    last_ok: Optional[float] = None
    failures: int = 0
    error: str = ""
    died: str = ""


class LoopBeats:
    """The notebook. ``now`` is MONOTONIC by default: an age measured on the wall clock would
    call every loop silent the moment the clock stepped forward, and none ever after it stepped
    back."""

    def __init__(self, *, now: "Optional[Callable[[], float]]" = None) -> None:
        self._now = now or time.monotonic
        self._loops: "dict[str, _Loop]" = {}

    def _get(self, name: str) -> _Loop:
        key = clean_name(name)
        loop = self._loops.get(key)
        if loop is None:
            loop = self._loops[key] = _Loop(declared_at=self._now())
        return loop

    def declare(self, name: str, *, every_s: "Optional[float]" = None) -> None:
        """A loop STARTED in this process. A second declaration is a new start: the death of
        the previous run is forgotten, and the silence clock starts again."""
        loop = self._get(name)
        loop.declared_at = self._now()
        loop.died = ""
        if every_s is not None and float(every_s) > 0:
            loop.every_s = float(every_s)

    def ok(self, name: str) -> None:
        """One tick finished well."""
        loop = self._get(name)
        loop.last_ok, loop.failures, loop.error = self._now(), 0, ""

    def failed(self, name: str, error: object = "") -> int:
        """One tick raised. Returns the consecutive count."""
        loop = self._get(name)
        loop.failures += 1
        loop.error = error_name(error)
        return loop.failures

    def died(self, name: str, *, outcome: str = "raised", error: object = "") -> None:
        """The loop's task ended on its own."""
        loop = self._get(name)
        loop.died = "returned" if outcome == "returned" else "raised"
        loop.error = error_name(error)

    def reporter(self, name: str) -> "Callable[[Optional[BaseException]], None]":
        """``on_tick(error)`` for a loop that lives in another module: ``None`` = the tick
        finished well. It never raises — a notebook must not be why a loop stopped."""
        def on_tick(error: "Optional[BaseException]" = None) -> None:
            try:
                if error is None:
                    self.ok(name)
                else:
                    self.failed(name, error)
            except Exception:  # noqa: BLE001 — see the docstring
                pass
        return on_tick

    @contextlib.contextmanager
    def tick(self, name: str) -> "Iterator[None]":
        """One tick of a lifespan loop: ``with BEATS.tick("sweep"): await sweep.tick()``.

        A loop that wraps its tick in ``contextlib.suppress(Exception)`` outlives a failed tick,
        and that stays. What changes is that the failure is now WRITTEN
        (``event=loop_tick_failed``, the type only; WARNING, ERROR from the third in a row) and
        counted. A cancellation is not an ``Exception``: it passes through, unrecorded.
        """
        try:
            yield
        except Exception as exc:  # noqa: BLE001 — the loop outlives any single failed tick
            count = self.failed(name, exc)
            log.log(logging.ERROR if count >= FAILURES_BEFORE_FAILING else logging.WARNING,
                    "event=loop_tick_failed loop=%s consecutive=%d threshold=%d error=%s",
                    clean_name(name), count, FAILURES_BEFORE_FAILING, type(exc).__name__)
        else:
            self.ok(name)

    def state_of(self, name: str, *, now: "Optional[float]" = None) -> str:
        loop = self._loops.get(clean_name(name))
        if loop is None:
            return INSUFFICIENT
        return self._state(loop, self._now() if now is None else now)

    @staticmethod
    def _state(loop: _Loop, at: float) -> str:
        if loop.died:
            return DIED
        if loop.failures >= FAILURES_BEFORE_FAILING:
            return FAILING
        if loop.every_s is not None:
            since = loop.last_ok if loop.last_ok is not None else loop.declared_at
            if at - since > silent_after_s(loop.every_s):
                return SILENT
        return OK if loop.last_ok is not None else INSUFFICIENT

    def snapshot(self, *, now: "Optional[float]" = None) -> "dict[str, dict]":
        """``{loop: {state, age_s, failures, error, every_s}}`` — ``age_s`` is the age of the
        last tick that finished well (``None`` = none yet)."""
        at = self._now() if now is None else now
        out: "dict[str, dict]" = {}
        for name in sorted(self._loops):
            loop = self._loops[name]
            out[name] = {
                "state": self._state(loop, at),
                "age_s": None if loop.last_ok is None else round(max(0.0, at - loop.last_ok), 1),
                "failures": loop.failures, "error": loop.error, "died": loop.died,
                "every_s": loop.every_s}
        return out

    def states(self, *, now: "Optional[float]" = None) -> "dict[str, str]":
        """``{loop: state}`` — what a health endpoint shows: a closed alphabet, never an error."""
        return {name: row["state"] for name, row in self.snapshot(now=now).items()}

    def reset(self) -> None:
        self._loops.clear()


#: The process's notebook. A task spawner writes the starts and the deaths, the lifespan's loops
#: write their ticks, a health endpoint and the availability monitor read.
BEATS = LoopBeats()

__all__ = ["BAD", "BEATS", "DIED", "FAILING", "FAILURES_BEFORE_FAILING", "INSUFFICIENT",
           "LoopBeats", "OK", "SILENT", "SILENT_FACTOR", "SILENT_FLOOR_S", "STATES",
           "clean_name", "error_name", "silent_after_s"]
