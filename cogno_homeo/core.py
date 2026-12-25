"""
cogno_homeo.core — the signature-agnostic resilient executor.

``resilient_call`` turns a "try each candidate in order" loop into one that also
respects a circuit breaker, retries with backoff, and records metrics — without
knowing *what* a candidate is or *what* it returns. The caller supplies:

- ``candidates`` — the ordered list to try (already filtered: e.g. only the
  backends that support a capability),
- ``attempt`` — an async callable that performs ONE try against ONE candidate
  (``lambda b: b.generate(system, prompt)`` for text, ``lambda t: t.transcribe(
  audio, name)`` for audio),
- optionally ``key`` (how to derive the breaker/metrics key from a candidate),
  ``is_success`` (treat an otherwise-exceptionless result as a failure — e.g.
  an empty TTS payload), and the ``breaker``/``policy``/``metrics`` knobs.

First acceptable result wins. If every candidate fails, the last exception
propagates (so callers keep the original error type); if no candidate was even
eligible (empty list / all breaker-open), ``NoCandidateAvailable`` is raised.

Each candidate is ADMITTED by the breaker once (``CircuitBreaker.admit``), so an
``attempt`` must not call ``resilient_call`` again with the same breaker and key: the
inner call would be refused by the trial the outer one holds.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import Awaitable, Callable, Optional, Sequence, TypeVar

from cogno_homeo.breaker import CircuitBreaker
from cogno_homeo.metrics import AttemptRecord, MetricsSink, NullMetricsSink
from cogno_homeo.retry import RetryPolicy

# Operational state (breaker transitions, failover, retries) is reported through
# the structured MetricsSink seam — logging here is DEBUG-only human tracing.
logger = logging.getLogger(__name__)

T = TypeVar("T")
R = TypeVar("R")


class NoCandidateAvailable(RuntimeError):
    """No candidate could be tried (empty chain, or all skipped by the breaker)."""


def _default_key(candidate: object) -> str:
    return str(getattr(candidate, "model", None) or candidate.__class__.__name__)


async def resilient_call(
    candidates: Sequence[T],
    attempt: Callable[[T], Awaitable[R]],
    *,
    key: Callable[[T], str] = _default_key,
    is_success: Callable[[R], bool] = lambda _r: True,
    breaker: Optional[CircuitBreaker] = None,
    policy: Optional[RetryPolicy] = None,
    metrics: Optional[MetricsSink] = None,
) -> R:
    policy = policy or RetryPolicy()
    sink: MetricsSink = metrics or NullMetricsSink()

    last_exc: Optional[BaseException] = None
    tried_any = False

    for candidate in candidates:
        k = key(candidate)
        if breaker is not None and not breaker.admit(k):
            logger.debug("event=skip_breaker_open key=%s", k)
            continue
        tried_any = True

        try:
            for retry_index in range(policy.total_attempts):
                if retry_index > 0:
                    await asyncio.sleep(policy.backoff_seconds(retry_index - 1))

                t0 = time.perf_counter()
                try:
                    result = await attempt(candidate)
                except Exception as exc:  # noqa: BLE001 — failover is the whole point
                    last_exc = exc
                    _record(sink, k, False, t0, retry_index, str(exc))
                    if breaker is not None:
                        breaker.record_failure(k)
                    logger.debug(
                        "event=attempt key=%s ok=false retry_index=%d latency_ms=%.1f error=%s",
                        k, retry_index, (time.perf_counter() - t0) * 1000.0, type(exc).__name__,
                    )
                    continue

                if not is_success(result):
                    # An exceptionless-but-unacceptable result (e.g. empty payload):
                    # don't retry the same candidate — move on to the next one.
                    _record(sink, k, False, t0, retry_index, "rejected_by_is_success")
                    if breaker is not None:
                        breaker.record_failure(k)
                    logger.debug(
                        "event=attempt key=%s ok=false retry_index=%d latency_ms=%.1f "
                        "error=rejected_by_is_success", k, retry_index, (time.perf_counter() - t0) * 1000.0,
                    )
                    break

                _record(sink, k, True, t0, retry_index, None)
                if breaker is not None:
                    breaker.record_success(k)
                logger.debug(
                    "event=attempt key=%s ok=true retry_index=%d latency_ms=%.1f",
                    k, retry_index, (time.perf_counter() - t0) * 1000.0,
                )
                return result
        except BaseException:
            # Nothing above reported: the caller was cancelled, or one of its own callbacks
            # raised. If this was the trial, somebody else may be it now. A store that fails
            # here must not take the place of what is being raised, least of all a cancellation.
            #
            # The breaker knows a key and not a call, so this call may hand back a place that is
            # not its own (see `CircuitBreaker.withdraw`): one more trial, beside the one running.
            if breaker is not None:
                with contextlib.suppress(Exception):
                    breaker.withdraw(k)
            raise

    if not tried_any:
        raise NoCandidateAvailable(
            "no candidate was eligible (empty chain or all breaker-open)"
        )
    if last_exc is not None:
        raise last_exc
    # Every tried candidate returned an exceptionless-but-unacceptable result.
    raise NoCandidateAvailable("all candidates returned unacceptable results")


def _record(
    sink: MetricsSink, provider: str, ok: bool, t0: float, retry_index: int, error: Optional[str]
) -> None:
    sink.record(
        AttemptRecord(
            provider=provider,
            ok=ok,
            elapsed_ms=(time.perf_counter() - t0) * 1000.0,
            error=error,
            retries=retry_index,
        )
    )
