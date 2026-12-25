"""
cogno_homeo.breaker — a per-key circuit breaker.

Stops hammering a candidate that is failing. State is a small machine per opaque
key (the caller decides what the key means — a provider name, ``provider:tenant``,
whatever): ``CLOSED`` (normal) → after ``fail_threshold`` consecutive failures →
``OPEN`` (skip the key for ``cooldown_s``) → ``HALF_OPEN`` (let ONE trial through and
skip the key for everyone else until it reports) → ``CLOSED`` on success / back to
``OPEN`` on failure, for a whole new cooldown.

Asking and being admitted are two calls. :meth:`CircuitBreaker.is_open` only reads;
:meth:`CircuitBreaker.admit` lets a call through and is the one way to become the
trial. Whoever was admitted reports with ``record_success`` / ``record_failure``, or
hands its place back with ``withdraw`` when it will do neither. A trial that does none
of them is given up after ``trial_timeout_s``.

State lives behind the ``StateStore`` port: the default ``InMemoryStateStore`` is
per-process; a host wanting state shared across workers injects its own (e.g. a
Redis-backed store). The breaker itself is pure — no I/O, no clock except an
injectable ``now`` (so tests can advance time deterministically). ``admit`` reads and
writes the store in one synchronous step: exact between coroutines of one loop. It
takes no lock, and the port has no test-and-set, so threads or workers over one store
that ask in the same instant may each let a trial through.
"""

from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Optional, Protocol, runtime_checkable

# DEBUG-only: the breaker's operational signal is consumed via the MetricsSink in
# core.py; this just traces state transitions during development.
logger = logging.getLogger(__name__)


class BreakerStatus(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class BreakerState:
    """Serializable breaker state for one key.

    ``opened_at`` is when the current ``OPEN`` began or, in ``HALF_OPEN``, when the
    trial in flight was let through — by the breaker's ``now`` in both cases. In
    ``HALF_OPEN``, ``None`` means that no trial is in flight."""

    status: BreakerStatus = BreakerStatus.CLOSED
    failures: int = 0
    opened_at: Optional[float] = None


@runtime_checkable
class StateStore(Protocol):
    """Where breaker state is kept. The default is in-memory; a host injects a
    distributed store (e.g. Redis) to share provider health across workers."""

    def get(self, key: str) -> BreakerState: ...
    def set(self, key: str, state: BreakerState) -> None: ...


@dataclass
class InMemoryStateStore:
    """Per-process breaker state. Zero-dependency default."""

    _states: dict[str, BreakerState] = field(default_factory=dict)

    def get(self, key: str) -> BreakerState:
        return self._states.get(key) or BreakerState()

    def set(self, key: str, state: BreakerState) -> None:
        self._states[key] = state


class CircuitBreaker:
    """Per-key open/closed/half-open breaker over a ``StateStore``.

    ``trial_timeout_s`` is how long a half-open trial that has not reported keeps every
    other caller out. It must EXCEED the wrapped call's own timeout: a trial still
    running past it is taken for lost, and a second one starts beside it.

    ``attempt_timeout_s`` is that timeout — the longest ONE attempt may take — when the
    host knows it. With it ``trial_timeout_s`` defaults to ``cooldown_s`` or twice the
    call's timeout, whichever is longer, and an explicit value that does not exceed the
    call's timeout is refused. Without it the default is ``cooldown_s`` (so a cooldown
    of 0 keeps nobody out), which is too short for a call that may take longer."""

    def __init__(
        self,
        *,
        fail_threshold: int = 5,
        cooldown_s: float = 30.0,
        trial_timeout_s: Optional[float] = None,
        attempt_timeout_s: Optional[float] = None,
        store: Optional[StateStore] = None,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        if fail_threshold < 1:
            raise ValueError("fail_threshold must be >= 1")
        if trial_timeout_s is not None and not 0 < trial_timeout_s < math.inf:
            raise ValueError("trial_timeout_s must be a positive, finite number of seconds")
        if attempt_timeout_s is not None and not 0 < attempt_timeout_s < math.inf:
            raise ValueError("attempt_timeout_s must be a positive, finite number of seconds")
        if trial_timeout_s is None:
            trial_timeout_s = max(cooldown_s, 2 * (attempt_timeout_s or 0))
        elif attempt_timeout_s is not None and trial_timeout_s <= attempt_timeout_s:
            raise ValueError("trial_timeout_s must exceed attempt_timeout_s")
        self.fail_threshold = fail_threshold
        self.cooldown_s = cooldown_s
        self.trial_timeout_s = trial_timeout_s
        self.store: StateStore = store or InMemoryStateStore()
        self._now = now

    def _refuses(self, st: BreakerState, now: float) -> bool:
        """Whether a key in state ``st`` lets nobody through at ``now``."""
        if st.status == BreakerStatus.CLOSED:
            return False
        if st.status == BreakerStatus.HALF_OPEN and st.opened_at is None:
            return False                             # the last trial handed its place back
        limit = self.cooldown_s if st.status == BreakerStatus.OPEN else self.trial_timeout_s
        # A negative elapsed time is a clock that went back: nothing says how long is left,
        # so it counts as passed instead of refusing for as long as the clock went back.
        return 0 <= now - (st.opened_at or 0.0) < limit

    def is_open(self, key: str) -> bool:
        """True if a call for ``key`` would be refused right now. A pure READ: it changes
        no state and takes no trial, so a status page may ask as often as it likes.
        ``False`` is not a permission either — :meth:`admit` gives that."""
        return self._refuses(self.store.get(key), self._now())

    def admit(self, key: str) -> bool:
        """Let ONE call through, or refuse it. ``True`` obliges the caller to report with
        :meth:`record_success` or :meth:`record_failure`, or to :meth:`withdraw`.

        On an ``OPEN`` key past its cooldown the first caller admitted becomes the trial,
        and everyone else is refused until it reports, withdraws, or ``trial_timeout_s``
        passes. A caller that holds the trial is refused too if it asks again: one
        admission per call, never one inside another for the same key."""
        st, now = self.store.get(key), self._now()
        if self._refuses(st, now):
            return False
        if st.status != BreakerStatus.CLOSED:
            prev, st.status, st.opened_at = st.status, BreakerStatus.HALF_OPEN, now
            self.store.set(key, st)
            logger.debug("event=breaker_transition key=%s from=%s to=half_open", key, prev.value)
        return True

    def withdraw(self, key: str) -> None:
        """An admitted call that will never report (its caller was cancelled, say) hands
        its place back: the next caller may be the trial at once. It says nothing about
        the key's health and is a no-op unless a trial is in flight.

        The limit: state is kept by key, so nothing tells whose place is handed back. A call
        that outlived its own admission — let through while the key was still closed, or as a
        trial given up after ``trial_timeout_s`` — and withdraws while ANOTHER call is the
        trial frees that one's place, and a second trial starts beside it. Each such withdrawal
        lets in one call at most. The late report of such a call counts for the key in the same
        way: a success closes it, a failure reopens it for a whole new cooldown."""
        st = self.store.get(key)
        if st.status == BreakerStatus.HALF_OPEN:
            st.opened_at = None
            self.store.set(key, st)

    def record_success(self, key: str) -> None:
        """A successful call closes the breaker and resets the failure count."""
        prev = self.store.get(key)
        self.store.set(key, BreakerState())
        if prev.status != BreakerStatus.CLOSED:
            logger.debug("event=breaker_transition key=%s from=%s to=closed", key, prev.status.value)

    def record_failure(self, key: str) -> None:
        """A failed call. A failed half-open trial reopens immediately; otherwise
        the breaker opens once ``fail_threshold`` consecutive failures are hit."""
        st = self.store.get(key)
        if st.status == BreakerStatus.HALF_OPEN:
            st.status = BreakerStatus.OPEN
            st.opened_at = self._now()
            st.failures += 1
            logger.debug("event=breaker_transition key=%s from=half_open to=open", key)
        else:
            was_open = st.status == BreakerStatus.OPEN
            st.failures += 1
            if st.failures >= self.fail_threshold:
                st.status = BreakerStatus.OPEN
                st.opened_at = self._now()
                if not was_open:
                    logger.debug(
                        "event=breaker_transition key=%s from=closed to=open fails=%d",
                        key, st.failures,
                    )
        self.store.set(key, st)
