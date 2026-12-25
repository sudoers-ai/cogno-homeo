"""Unit tests for the circuit breaker — pure, deterministic (injected clock)."""

import json
from dataclasses import replace

import pytest

from cogno_homeo import NoCandidateAvailable, resilient_call
from cogno_homeo.breaker import (
    BreakerState,
    BreakerStatus,
    CircuitBreaker,
    InMemoryStateStore,
)


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> None:
        self.t += dt


def test_closed_by_default():
    cb = CircuitBreaker()
    assert cb.is_open("openai") is False


def test_opens_after_threshold():
    cb = CircuitBreaker(fail_threshold=3)
    for _ in range(2):
        cb.record_failure("openai")
    assert cb.is_open("openai") is False          # still under threshold
    cb.record_failure("openai")                    # 3rd → opens
    assert cb.is_open("openai") is True


def test_success_resets_failures():
    cb = CircuitBreaker(fail_threshold=3)
    cb.record_failure("openai")
    cb.record_failure("openai")
    cb.record_success("openai")
    cb.record_failure("openai")
    cb.record_failure("openai")
    assert cb.is_open("openai") is False           # count was reset by success


def test_half_open_after_cooldown_then_closes_on_success():
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=30.0, now=clock)
    cb.record_failure("openai")                    # opens
    assert cb.is_open("openai") is True
    clock.advance(31.0)
    assert cb.is_open("openai") is False           # cooldown elapsed: a trial may start
    assert cb.admit("openai") is True              # → half-open trial
    store_state = cb.store.get("openai")
    assert store_state.status == BreakerStatus.HALF_OPEN
    cb.record_success("openai")
    assert cb.store.get("openai").status == BreakerStatus.CLOSED


def test_half_open_failure_reopens():
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=30.0, now=clock)
    cb.record_failure("openai")                    # opens
    clock.advance(31.0)
    assert cb.admit("openai") is True              # → half-open
    cb.record_failure("openai")                    # trial failed → reopen
    assert cb.is_open("openai") is True            # still within fresh cooldown


# ── half-open: one trial at a time ───────────────────────────────────────────────────


def _tripped(clock, **kw):
    """A breaker whose key ``k`` opened at t=0 and is past its 10 s cooldown at t=20."""
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=10.0, now=clock, **kw)
    cb.record_failure("k")
    assert cb.is_open("k") is True
    clock.advance(20.0)
    return cb


def test_half_open_lets_ONE_of_five_callers_through_until_it_reports():
    clock = FakeClock()
    cb = _tripped(clock)
    assert [cb.admit("k") for _ in range(5)] == [True, False, False, False, False]
    clock.advance(9.9)
    assert cb.admit("k") is False, "the trial has not reported yet"
    cb.record_success("k")
    assert [cb.admit("k") for _ in range(5)] == [True] * 5, "a success closes the breaker"


def test_a_failed_trial_reopens_for_a_WHOLE_new_cooldown():
    clock = FakeClock()
    cb = _tripped(clock)
    assert cb.admit("k") is True                   # the trial, at t=20
    clock.advance(5.0)
    cb.record_failure("k")                         # it reports at t=25
    assert cb.store.get("k") == BreakerState(BreakerStatus.OPEN, failures=2, opened_at=25.0)
    clock.advance(9.9)
    assert cb.admit("k") is False, "the cooldown counts from the failure, not from the trial"
    clock.advance(0.2)
    assert [cb.admit("k") for _ in range(3)] == [True, False, False]


def test_a_trial_that_NEVER_reports_gives_its_place_to_one_other_caller():
    clock = FakeClock()
    cb = _tripped(clock)
    assert cb.trial_timeout_s == 10.0, "the cooldown by default"
    assert cb.admit("k") is True                   # the trial that is lost, at t=20
    clock.advance(9.9)
    assert cb.admit("k") is False
    clock.advance(0.1)                             # t=30: given up, exactly at the bound
    assert [cb.admit("k") for _ in range(3)] == [True, False, False]
    clock.advance(9.9)
    assert cb.admit("k") is False, "the second trial has a whole timeout of its own"
    clock.advance(0.1)
    assert cb.admit("k") is True


def test_trial_timeout_is_its_own_number():
    clock = FakeClock()
    cb = _tripped(clock, trial_timeout_s=60.0)
    assert cb.admit("k") is True
    clock.advance(59.0)
    assert cb.admit("k") is False, "a slow trial was overtaken at the cooldown"
    clock.advance(1.0)
    assert cb.admit("k") is True
    cb.record_failure("k")
    clock.advance(10.0)
    assert cb.admit("k") is True, "an OPEN key waits the cooldown, not the trial timeout"


# ── asking is not being admitted ─────────────────────────────────────────────────────


class CountingWrites(InMemoryStateStore):
    """A store that counts what is written to it."""

    def __init__(self):
        super().__init__()
        self.writes = 0

    def set(self, key, state):
        self.writes += 1
        super().set(key, state)


def test_is_open_READS_and_nothing_else_in_every_state():
    clock, store = FakeClock(), CountingWrites()
    cb = _tripped(clock, store=store)
    before = replace(store.get("k"))
    writes = store.writes
    assert [cb.is_open("k") for _ in range(5)] == [False] * 5, "asking took the trial"
    assert store.get("k") == before and store.writes == writes, "a question wrote"
    assert cb.admit("k") is True, "the trial was no longer there to take"
    before, writes = replace(store.get("k")), store.writes
    assert [cb.is_open("k") for _ in range(5)] == [True] * 5, "a trial is in flight"
    clock.advance(10.0)
    assert [cb.is_open("k") for _ in range(5)] == [False] * 5, "the trial is given up"
    assert store.get("k") == before and store.writes == writes


@pytest.mark.parametrize("state", [
    BreakerState(),
    BreakerState(BreakerStatus.OPEN, 1, 90.0),
    BreakerState(BreakerStatus.OPEN, 1, 95.0),
    BreakerState(BreakerStatus.OPEN, 1, 500.0),
    BreakerState(BreakerStatus.OPEN, 1, None),
    BreakerState(BreakerStatus.HALF_OPEN, 1, 60.0),
    BreakerState(BreakerStatus.HALF_OPEN, 1, 90.0),
    BreakerState(BreakerStatus.HALF_OPEN, 1, 500.0),
    BreakerState(BreakerStatus.HALF_OPEN, 1, None),
], ids=lambda st: f"{st.status.value}-{st.opened_at}")
def test_is_open_says_exactly_what_admit_would_answer(state):
    cb = CircuitBreaker(cooldown_s=10.0, trial_timeout_s=40.0, now=lambda: 100.0)
    cb.store.set("k", state)
    refused = state.opened_at is not None and (
        state.status is BreakerStatus.OPEN and state.opened_at == 95.0
        or state.status is BreakerStatus.HALF_OPEN and state.opened_at == 90.0)
    assert cb.is_open("k") is refused
    assert cb.admit("k") is not refused


def test_a_host_that_gates_with_is_open_ALONE_lets_everybody_through_after_the_cooldown():
    """What such a host always had: no single trial, and a failure that reopens the key."""
    clock = FakeClock()
    cb = _tripped(clock)
    assert [cb.is_open("k") for _ in range(3)] == [False] * 3
    cb.record_failure("k")                         # one of the three, at t=20
    clock.advance(9.9)
    assert cb.is_open("k") is True, "not a whole new cooldown"
    clock.advance(0.1)
    assert cb.is_open("k") is False
    cb.record_success("k")
    assert cb.store.get("k") == BreakerState()


async def test_a_page_that_ASKS_every_ten_seconds_costs_the_calls_nothing():
    """One hour, a call every 7 s to a provider that is well again, a status page asking
    every 10 s. Only the four calls inside the first cooldown are refused."""
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=30.0, now=clock)
    cb.record_failure("k")
    asked = served = calls = 0

    async def fine(_candidate):
        return "ok"

    for second in range(1, 3600):
        clock.advance(1.0)
        if second % 10 == 0:
            cb.is_open("k")
            asked += 1
        if second % 7 == 0:
            calls += 1
            try:
                await resilient_call(["k"], fine, key=str, breaker=cb)
                served += 1
            except NoCandidateAvailable:
                pass
    assert (asked, calls, served) == (359, 514, 510)


# ── a trial that hands its place back ────────────────────────────────────────────────


def test_a_trial_that_WITHDRAWS_frees_its_place_at_once_and_changes_nothing_else():
    clock = FakeClock()
    cb = _tripped(clock, trial_timeout_s=60.0)     # longer than the clock has been running
    assert [cb.admit("k"), cb.admit("k")] == [True, False]
    cb.withdraw("k")
    assert cb.store.get("k") == BreakerState(BreakerStatus.HALF_OPEN, failures=1, opened_at=None)
    assert cb.is_open("k") is False
    assert [cb.admit("k") for _ in range(3)] == [True, False, False], "one trial, not everybody"
    cb.record_failure("k")
    assert cb.is_open("k") is True, "a withdrawal is not a success"


@pytest.mark.parametrize("old", ["let through while closed", "a trial given up"])
def test_LIMIT_an_old_call_that_withdraws_lets_in_ONE_beside_the_trial_it_did_not_know(old):
    """State is kept by key, so nothing tells whose place comes back. This is what the documents
    say of it, no less and no more; a key that told calls apart would change this test."""
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=30.0, trial_timeout_s=60.0, now=clock)
    if old == "a trial given up":
        cb.record_failure("k")
        clock.advance(30.0)
    assert cb.admit("k") is True                    # the old call, and it will take its time
    if old == "a trial given up":
        clock.advance(60.0)
    else:
        cb.record_failure("k")                      # somebody else's
        clock.advance(30.0)
    assert cb.admit("k") is True and cb.admit("k") is False, "the control: one trial, no other"
    cb.withdraw("k")                                # the old call is cancelled
    assert [cb.admit("k") for _ in range(3)] == [True, False, False], "one more, and only one"


def test_withdrawing_with_no_trial_in_flight_is_a_no_op():
    clock = FakeClock()
    clock.advance(100.0)
    cb = CircuitBreaker(fail_threshold=2, cooldown_s=10.0, now=clock)
    cb.record_failure("k")
    cb.withdraw("k")
    assert cb.store.get("k") == BreakerState(BreakerStatus.CLOSED, failures=1)
    cb.record_failure("k")
    cb.withdraw("k")
    assert cb.is_open("k") is True, "a withdrawal shortened the cooldown"


# ── the clock ────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("trial", [False, True], ids=["cooldown", "trial"])
def test_a_clock_that_goes_BACK_never_extends_a_refusal(trial):
    clock = FakeClock()
    clock.advance(10_000.0)
    cb = _tripped(clock) if trial else CircuitBreaker(fail_threshold=1, cooldown_s=10.0, now=clock)
    if trial:
        assert cb.admit("k") is True
    else:
        cb.record_failure("k")
    assert cb.is_open("k") is True, "the control: refused, by a clock that stands still"
    clock.advance(-3600.0)
    assert cb.is_open("k") is False, "refused for as long as the clock went back"
    assert [cb.admit("k"), cb.admit("k")] == [True, False]
    clock.advance(9.9)
    assert cb.admit("k") is False, "the new trial is not measured by the new clock"
    clock.advance(0.1)
    assert cb.admit("k") is True


# ── the numbers ──────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("bad", [0, -1.0, float("nan"), float("inf")])
@pytest.mark.parametrize("name", ["trial_timeout_s", "attempt_timeout_s"])
def test_a_timeout_that_would_never_release_or_never_hold_is_refused(name, bad):
    with pytest.raises(ValueError, match=f"{name} must be a positive"):
        CircuitBreaker(**{name: bad})
    assert CircuitBreaker(**{name: 0.5}, cooldown_s=0.1).trial_timeout_s >= 0.5


@pytest.mark.parametrize("cooldown, call, trial", [
    (30.0, None, 30.0), (30.0, 10.0, 30.0), (30.0, 30.0, 60.0), (30.0, 600.0, 1200.0),
    (0.0, None, 0.0), (0.0, 5.0, 10.0),
])
def test_a_KNOWN_attempt_timeout_makes_the_default_trial_outlast_the_call(cooldown, call, trial):
    cb = CircuitBreaker(cooldown_s=cooldown, attempt_timeout_s=call)
    assert cb.trial_timeout_s == trial
    assert call is None or cb.trial_timeout_s > call


def test_a_trial_timeout_the_known_attempt_would_outlive_is_refused():
    for short in (29.0, 30.0):
        with pytest.raises(ValueError, match="trial_timeout_s must exceed attempt_timeout_s"):
            CircuitBreaker(trial_timeout_s=short, attempt_timeout_s=30.0)
    assert CircuitBreaker(trial_timeout_s=30.5, attempt_timeout_s=30.0).trial_timeout_s == 30.5


def test_the_defaults_and_a_threshold_below_one():
    cb = CircuitBreaker()
    assert (cb.fail_threshold, cb.cooldown_s, cb.trial_timeout_s) == (5, 30.0, 30.0)
    with pytest.raises(ValueError, match="fail_threshold must be >= 1"):
        CircuitBreaker(fail_threshold=0)


def test_one_trial_over_a_store_that_keeps_only_the_three_documented_fields():
    """A shared store serialises ``BreakerState``; what holds the trial travels in it, so
    another breaker over the same store (another worker) is kept out too."""
    class JsonStore:
        def __init__(self):
            self.rows = {}

        def get(self, key):
            if key not in self.rows:
                return BreakerState()
            row = json.loads(self.rows[key])
            return BreakerState(BreakerStatus(row["status"]), row["failures"], row["opened_at"])

        def set(self, key, state):
            self.rows[key] = json.dumps({"status": state.status.value, "failures": state.failures,
                                         "opened_at": state.opened_at})

    clock, store = FakeClock(), JsonStore()
    cb = _tripped(clock, store=store)
    other = CircuitBreaker(fail_threshold=1, cooldown_s=10.0, now=clock, store=store)
    assert [cb.admit("k"), other.admit("k"), cb.admit("k")] == [True, False, False]
    cb.withdraw("k")
    assert [other.admit("k"), cb.admit("k")] == [True, False], "the place was not handed over"
    other.record_success("k")
    assert cb.admit("k") is True and cb.is_open("k") is False


def test_a_trial_on_one_key_holds_no_other():
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=10.0, now=clock)
    cb.record_failure("a")
    cb.record_failure("b")
    clock.advance(10.0)
    assert [cb.admit(k) for k in ("a", "b", "a", "b")] == [True, True, False, False]


def test_keys_are_independent():
    cb = CircuitBreaker(fail_threshold=1)
    cb.record_failure("openai:global")
    assert cb.is_open("openai:global") is True
    assert cb.is_open("openai:byok:acme") is False


def test_injected_store_is_used():
    store = InMemoryStateStore()
    cb = CircuitBreaker(fail_threshold=1, store=store)
    cb.record_failure("k")
    assert store.get("k").status == BreakerStatus.OPEN


def test_transitions_logged_at_debug(caplog):
    import logging
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=2, cooldown_s=30.0, now=clock)
    with caplog.at_level(logging.DEBUG, logger="cogno_homeo.breaker"):
        cb.record_failure("openai")                 # 1st — no transition yet
        cb.record_failure("openai")                 # 2nd → closed→open (logged once)
        clock.advance(31.0)
        cb.admit("openai")                           # open→half_open (logged)
        cb.record_success("openai")                 # half_open→closed (logged)
    transitions = [r.message for r in caplog.records if "breaker_transition" in r.message]
    assert any("to=open" in m for m in transitions)
    assert any("to=half_open" in m for m in transitions)
    assert any("to=closed" in m for m in transitions)
    # the single failure below threshold must NOT have emitted a transition
    assert len(transitions) == 3
    assert transitions[1] == "event=breaker_transition key=openai from=open to=half_open"


def test_only_a_CHANGE_of_state_is_logged(caplog):
    import logging
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=10.0, now=clock)
    with caplog.at_level(logging.DEBUG, logger="cogno_homeo.breaker"):
        cb.record_success("k")                      # closed already
        cb.record_failure("k")                      # closed → open
        cb.record_failure("k")                      # open already
        clock.advance(10.0)
        assert cb.is_open("k") is False             # a question is not a change
        assert cb.admit("k") is True
        cb.record_failure("k")                      # half-open → open
    assert [r.getMessage() for r in caplog.records] == [
        "event=breaker_transition key=k from=closed to=open fails=1",
        "event=breaker_transition key=k from=open to=half_open",
        "event=breaker_transition key=k from=half_open to=open"]


def test_a_lost_trial_is_logged_as_the_next_one_starting(caplog):
    import logging
    clock = FakeClock()
    cb = _tripped(clock)
    assert cb.admit("k") is True
    clock.advance(10.0)
    with caplog.at_level(logging.DEBUG, logger="cogno_homeo.breaker"):
        assert cb.admit("k") is True
    assert [r.getMessage() for r in caplog.records] == [
        "event=breaker_transition key=k from=half_open to=half_open"]
