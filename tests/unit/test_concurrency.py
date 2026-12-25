"""
Concurrency tests for the breaker under ``resilient_call``.

asyncio is single-threaded and cooperative, so "races" here mean **coroutine
interleaving at ``await`` points** — the real shape of many concurrent
``resilient_call`` invocations sharing one breaker + store. Each ``attempt`` yields
(``await asyncio.sleep(0)``) so the coroutines interleave between the breaker's
``admit`` and its ``record_*`` update; the tests assert the state machine
stays consistent (no lost/duplicated transitions, no corrupted counters), and that a
half-open key reaches its candidate through ONE call at a time — whichever way that call
ends.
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
        await asyncio.sleep(0)  # interleave between admit and record_failure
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


def _healthy():
    gate = _Gate()
    gate.let_go.set()
    return gate


async def test_a_trial_that_is_CANCELLED_hands_its_place_to_the_next_caller_at_once():
    clock = {"t": 0.0}
    breaker = _past_cooldown(clock)
    lost, healthy = _Gate(), _healthy()
    trial = asyncio.ensure_future(_call(lost, breaker))
    await asyncio.wait_for(lost.entered.wait(), timeout=1.0)
    with pytest.raises(NoCandidateAvailable):
        await _call(healthy, breaker)              # the control: the trial does hold the key
    trial.cancel()
    await asyncio.gather(trial, return_exceptions=True)
    assert trial.cancelled(), "the cancellation did not come out"
    assert breaker.store.get("K").failures == 2, "a caller that left is not a failure of the key"
    assert await _call(healthy, breaker) == "ok", "refused with nobody trying"
    assert healthy.started == 1
    assert breaker.store.get("K").status is BreakerStatus.CLOSED


async def test_a_store_that_is_DOWN_does_not_swallow_the_callers_cancellation():
    class Store(InMemoryStateStore):
        down = False

        def get(self, key):
            if self.down:
                raise ConnectionError("the store is gone")
            return super().get(key)

    store, gate = Store(), _Gate()
    call = asyncio.ensure_future(_call(gate, CircuitBreaker(store=store)))
    await asyncio.wait_for(gate.entered.wait(), timeout=1.0)
    store.down = True
    call.cancel()
    await asyncio.wait({call})
    assert call.cancelled(), "the store's error came out instead"


async def test_a_CALLBACK_that_raises_in_a_trial_does_not_hold_the_key():
    """The candidate answered; what raised was the caller's own predicate or sink."""
    def broken_rule(_result):
        raise LookupError("the caller's own")

    class BrokenSink:
        def record(self, _attempt):
            raise LookupError("the caller's own")

    for broken in ({"is_success": broken_rule}, {"metrics": BrokenSink()}):
        breaker = _past_cooldown({"t": 0.0})
        with pytest.raises(LookupError):
            await resilient_call(["K"], _healthy(), breaker=breaker, key=_KEY, **broken)
        with pytest.raises(LookupError):           # and with no breaker it is still that error
            await resilient_call(["K"], _healthy(), key=_KEY, **broken)
        assert breaker.is_open("K") is False, f"{list(broken)}: the key is held by nobody"
        assert await _call(_healthy(), breaker) == "ok"


async def test_a_trial_REJECTED_by_is_success_is_a_failure_and_reopens_the_key():
    clock = {"t": 0.0}
    breaker = _past_cooldown(clock)                # past its cooldown at t=20
    clock["t"] = 25.0
    empty, sink = _healthy(), []

    class Sink:
        record = staticmethod(sink.append)

    with pytest.raises(NoCandidateAvailable, match="unacceptable"):
        await resilient_call(["K"], empty, breaker=breaker, key=_KEY, metrics=Sink(),
                             is_success=lambda _result: False)
    assert empty.started == 1
    assert [(r.provider, r.ok, r.error) for r in sink] == [("K", False, "rejected_by_is_success")]
    st = breaker.store.get("K")
    assert (st.status, st.failures, st.opened_at) == (BreakerStatus.OPEN, 3, 25.0)
    healthy = _healthy()
    clock["t"] = 34.9
    with pytest.raises(NoCandidateAvailable, match="eligible"):
        await _call(healthy, breaker)
    clock["t"] = 35.0
    assert await _call(healthy, breaker) == "ok" and healthy.started == 1


async def test_only_the_INNERMOST_call_takes_the_breaker():
    """The host guide forbids one call inside another over the same breaker and key; this is
    why, and the shape it shows instead."""
    healthy = _healthy()

    async def inner(_candidate):
        return await _call(healthy, breaker)

    breaker = _past_cooldown({"t": 0.0})
    with pytest.raises(NoCandidateAvailable):
        await _call(inner, breaker)
    assert healthy.started == 0, "the outer call holds the trial the inner one asks for"
    breaker = _past_cooldown({"t": 0.0})
    assert await _call(inner, None) == "ok" and healthy.started == 1
    assert breaker.store.get("K").status is BreakerStatus.CLOSED


async def test_two_keys_for_ONE_call_are_admitted_together_or_not_at_all():
    """The guide's two checks: an outage of the provider and a bad credential of one tenant."""
    class BadCredential(Exception):
        pass

    clock = {"t": 0.0}
    breaker = CircuitBreaker(fail_threshold=1, cooldown_s=10.0, now=lambda: clock["t"])

    async def call(tenant, do_call):
        shared, own = "p:global", f"p:byok:{tenant}"
        if not breaker.admit(shared):
            raise NoCandidateAvailable("the provider is down")
        try:
            if not breaker.admit(own):
                raise NoCandidateAvailable("this credential is refused")
            try:
                result = await do_call()
            except BadCredential:
                breaker.record_success(shared)     # it answered
                breaker.record_failure(own)
                raise
            except Exception:
                breaker.record_failure(shared)
                raise
            else:
                breaker.record_success(shared)
                breaker.record_success(own)
                return result
            finally:
                breaker.withdraw(own)
        finally:
            breaker.withdraw(shared)

    async def fine():
        return "ok"

    async def refused():
        raise BadCredential

    async def down():
        raise ConnectionError

    with pytest.raises(BadCredential):
        await call("a", refused)
    assert await call("b", fine) == "ok", "one bad credential closed the provider for everybody"
    with pytest.raises(ConnectionError):
        await call("b", down)
    assert breaker.is_open("p:global") and not breaker.is_open("p:byok:b")
    clock["t"] = 9.0
    breaker.record_failure("p:byok:a")             # a's cooldown ends later than the provider's
    clock["t"] = 10.0
    with pytest.raises(NoCandidateAvailable, match="credential"):
        await call("a", fine)
    assert await call("b", fine) == "ok", "a refused credential kept the provider's trial"
    assert not breaker.is_open("p:global")
