"""
cogno_homeo.breaker — a per-key circuit breaker.

Stops hammering a candidate that is failing. State is a small machine per opaque
key (the caller decides what the key means — a provider name, ``provider:tenant``,
whatever): ``CLOSED`` (normal) → after ``fail_threshold`` consecutive failures →
``OPEN`` (skip the key for ``cooldown_s``) → ``HALF_OPEN`` (let ONE trial through and
skip the key for everyone else until it reports) → ``CLOSED`` on success / back to
``OPEN`` on failure, for a whole new cooldown. A trial that never reports — its caller
was cancelled, or timed out around the call — is given up after ``trial_timeout_s``
and the next caller becomes the trial.

State lives behind the ``StateStore`` port: the default ``InMemoryStateStore`` is
per-process; a host wanting state shared across workers injects its own (e.g. a
Redis-backed store). The breaker itself is pure — no I/O, no clock except an
injectable ``now`` (so tests can advance time deterministically). Deciding who the
trial is reads and writes the store in one synchronous step: exact between coroutines
of one loop. It takes no lock, and the port has no test-and-set, so threads or workers
over one store that ask in the same instant may each let a trial through.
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
    trial in flight was let through — by the breaker's ``now`` in both cases."""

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
    other caller out (``cooldown_s`` by default, so a cooldown of 0 keeps nobody out).
    Set it above the longest a call may take: a trial still running past it is taken for
    lost, and a second one starts."""

    def __init__(
        self,
        *,
        fail_threshold: int = 5,
        cooldown_s: float = 30.0,
        trial_timeout_s: Optional[float] = None,
        store: Optional[StateStore] = None,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        if fail_threshold < 1:
            raise ValueError("fail_threshold must be >= 1")
        if trial_timeout_s is not None and not 0 < trial_timeout_s < math.inf:
            raise ValueError("trial_timeout_s must be a positive, finite number of seconds")
        self.fail_threshold = fail_threshold
        self.cooldown_s = cooldown_s
        self.trial_timeout_s = cooldown_s if trial_timeout_s is None else trial_timeout_s
        self.store: StateStore = store or InMemoryStateStore()
        self._now = now

    def is_open(self, key: str) -> bool:
        """True if the key should be skipped right now.

        This is the GATE, not a query. On an ``OPEN`` key past its cooldown the answer is
        ``False`` for ONE caller, who becomes the trial and is expected to report with
        :meth:`record_success` or :meth:`record_failure`; everyone else gets ``True``
        until it does, or until ``trial_timeout_s`` passes and the next caller takes its
        place. To look without taking the trial, read ``store.get(key).status``."""
        st = self.store.get(key)
        if st.status == BreakerStatus.CLOSED:
            return False
        opened = st.status == BreakerStatus.OPEN
        now = self._now()
        if now - (st.opened_at or 0.0) >= (self.cooldown_s if opened else self.trial_timeout_s):
            st.status = BreakerStatus.HALF_OPEN
            st.opened_at = now
            self.store.set(key, st)
            logger.debug("event=breaker_transition key=%s from=%s to=half_open",
                         key, "open" if opened else "half_open")
            return False
        return True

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
