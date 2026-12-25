"""
Concurrency tests for the breaker under ``resilient_call``.

asyncio is single-threaded and cooperative, so "races" here mean **coroutine
interleaving at ``await`` points** — the real shape of many concurrent
``resilient_call`` invocations sharing one breaker + store. Each ``attempt`` yields
(``await asyncio.sleep(0)``) so the coroutines interleave between the breaker's
``is_open`` check and its ``record_*`` update; the tests assert the state machine
stays consistent (no lost/duplicated transitions, no corrupted counters), and that a
half-open key reaches its candidate through ONE call at a time.
"""

import asyncio

import pytest

from cogno_homeo import (
    BreakerStatus,
    CircuitBreaker,
    InMemoryStateStore,
    NoCandidateAvailable,
    resilient_call,
)

_KEY = lambda c: c  # noqa: E731 — the candidate string is itself the breaker key


async def _gather_calls(n, candidates, attempt, breaker):
    async def call():
        try:
            return await resilient_call(candidates, attempt, breaker=breaker, key=_KEY)
        except Exception as exc:  # noqa: BLE001 — collect the outcome type
            return type(exc).__name__

    return await asyncio.gather(*[call() for _ in range(n)])


async def test_concurrent_failures_open_breaker_consistently():
    breaker = CircuitBreaker(fail_threshold=5, store=InMemoryStateStore())

    async def attempt(c):
        await asyncio.sleep(0)  # interleave between is_open and record_failure
        raise RuntimeError("boom")

    results = await _gather_calls(30, ["X"], attempt, breaker)

    # every call ended in an expected way (real failure, or skipped once open)
    assert set(results) <= {"RuntimeError", "NoCandidateAvailable"}
    st = breaker.store.get("X")
    assert st.status is BreakerStatus.OPEN
    assert st.failures >= 5            # counter is coherent, not corrupted


async def test_concurrent_successes_keep_breaker_closed():
    breaker = CircuitBreaker(fail_threshold=3, store=InMemoryStateStore())

    async def attempt(c):
        await asyncio.sleep(0)
        return "ok"

    results = await _gather_calls(25, ["K"], attempt, breaker)

    assert all(r == "ok" for r in results)
    st = breaker.store.get("K")
    assert st.status is BreakerStatus.CLOSED and st.failures == 0


async def test_concurrent_independent_keys_do_not_interfere():
    breaker = CircuitBreaker(fail_threshold=3, store=InMemoryStateStore())

    async def attempt(c):
        await asyncio.sleep(0)
        if c.startswith("bad"):
            raise RuntimeError("down")
        return "ok"

    async def call(c):
        try:
            return await resilient_call([c], attempt, breaker=breaker, key=_KEY)
        except Exception:  # noqa: BLE001
            return None

    keys = ["bad1", "good1", "bad2", "good2"] * 12
    await asyncio.gather(*[call(k) for k in keys])

    for good in ("good1", "good2"):
        assert breaker.store.get(good).status is BreakerStatus.CLOSED
        assert breaker.store.get(good).failures == 0
    for bad in ("bad1", "bad2"):
        assert breaker.store.get(bad).status is BreakerStatus.OPEN


async def test_concurrent_failover_to_second_candidate():
    breaker = CircuitBreaker(fail_threshold=3, store=InMemoryStateStore())

    async def attempt(c):
        await asyncio.sleep(0)
        if c == "bad":
            raise RuntimeError("down")
        return f"ok:{c}"

    results = await _gather_calls(20, ["bad", "good"], attempt, breaker)

    # whether 'bad' is open or just failing, every call still reaches 'good'
    assert all(r == "ok:good" for r in results)
    assert breaker.store.get("good").status is BreakerStatus.CLOSED
    assert breaker.store.get("bad").failures >= 1


def _past_cooldown(clock):
    """A breaker whose key ``K`` tripped at t=0 and is past its 10 s cooldown at t=20."""
    breaker = CircuitBreaker(
        fail_threshold=2, cooldown_s=10.0,
        store=InMemoryStateStore(), now=lambda: clock["t"],
    )
    breaker.record_failure("K")
    breaker.record_failure("K")
    assert breaker.is_open("K") is True
    clock["t"] = 20.0
    return breaker


async def test_half_open_recovers_under_concurrency():
    breaker = _past_cooldown({"t": 0.0})
    attempts = []

    async def attempt(c):
        attempts.append(c)
        await asyncio.sleep(0)
        return "ok"

    results = await _gather_calls(10, ["K"], attempt, breaker)

    assert attempts == ["K"], "more than one call reached a half-open candidate"
    assert sorted(results) == ["NoCandidateAvailable"] * 9 + ["ok"]
    st = breaker.store.get("K")
    assert st.status is BreakerStatus.CLOSED   # the one probe closed it
    assert st.failures == 0
    assert await _gather_calls(3, ["K"], attempt, breaker) == ["ok"] * 3


class _Gate:
    """An ``attempt`` that stays in flight until the test ends it, and counts itself."""

    def __init__(self, *, error=None):
        self.started = 0
        self.entered = asyncio.Event()
        self.let_go = asyncio.Event()
        self.error = error

    async def __call__(self, _candidate):
        self.started += 1
        self.entered.set()
        await self.let_go.wait()
        if self.error is not None:
            raise self.error
        return "ok"


async def _call(attempt, breaker):
    return await resilient_call(["K"], attempt, breaker=breaker, key=_KEY)


@pytest.mark.parametrize("error, after", [
    (None, BreakerStatus.CLOSED),
    (RuntimeError("still down"), BreakerStatus.OPEN),
], ids=["success", "failure"])
async def test_five_callers_in_half_open_are_ONE_trial_and_four_refusals(error, after):
    breaker = _past_cooldown({"t": 0.0})
    gate = _Gate(error=error)
    calls = [asyncio.ensure_future(_call(gate, breaker)) for _ in range(5)]
    await asyncio.wait_for(gate.entered.wait(), timeout=1.0)
    refused = await asyncio.wait_for(
        asyncio.gather(*calls[1:], return_exceptions=True), timeout=1.0)
    assert [type(r) for r in refused] == [NoCandidateAvailable] * 4
    assert gate.started == 1 and not calls[0].done(), "the trial is still in flight"
    gate.let_go.set()
    [outcome] = await asyncio.gather(calls[0], return_exceptions=True)
    assert outcome == ("ok" if error is None else error)
    assert breaker.store.get("K").status is after


async def test_a_trial_that_is_CANCELLED_never_reports_and_does_not_hold_the_key_forever():
    clock = {"t": 0.0}
    breaker = _past_cooldown(clock)
    lost = _Gate()
    trial = asyncio.ensure_future(_call(lost, breaker))
    await asyncio.wait_for(lost.entered.wait(), timeout=1.0)
    trial.cancel()
    await asyncio.gather(trial, return_exceptions=True)
    assert trial.cancelled()

    healthy = _Gate()
    healthy.let_go.set()
    clock["t"] = 29.9
    with pytest.raises(NoCandidateAvailable):
        await _call(healthy, breaker)
    clock["t"] = 30.0
    assert await _call(healthy, breaker) == "ok"
    assert healthy.started == 1
    assert breaker.store.get("K").status is BreakerStatus.CLOSED
