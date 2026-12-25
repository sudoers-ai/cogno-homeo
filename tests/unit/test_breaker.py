"""Unit tests for the circuit breaker — pure, deterministic (injected clock)."""

import json

import pytest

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
    assert cb.is_open("openai") is False           # cooldown elapsed → half-open trial
    store_state = cb.store.get("openai")
    assert store_state.status == BreakerStatus.HALF_OPEN
    cb.record_success("openai")
    assert cb.store.get("openai").status == BreakerStatus.CLOSED


def test_half_open_failure_reopens():
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=30.0, now=clock)
    cb.record_failure("openai")                    # opens
    clock.advance(31.0)
    assert cb.is_open("openai") is False           # → half-open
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
    assert [cb.is_open("k") for _ in range(5)] == [False, True, True, True, True]
    clock.advance(9.9)
    assert cb.is_open("k") is True, "the trial has not reported yet"
    cb.record_success("k")
    assert [cb.is_open("k") for _ in range(5)] == [False] * 5, "a success closes the breaker"


def test_a_failed_trial_reopens_for_a_WHOLE_new_cooldown():
    clock = FakeClock()
    cb = _tripped(clock)
    assert cb.is_open("k") is False                # the trial, at t=20
    clock.advance(5.0)
    cb.record_failure("k")                         # it reports at t=25
    assert cb.store.get("k") == BreakerState(BreakerStatus.OPEN, failures=2, opened_at=25.0)
    clock.advance(9.9)
    assert cb.is_open("k") is True, "the cooldown counts from the failure, not from the trial"
    clock.advance(0.2)
    assert [cb.is_open("k") for _ in range(3)] == [False, True, True]


def test_a_trial_that_NEVER_reports_gives_its_place_to_one_other_caller():
    clock = FakeClock()
    cb = _tripped(clock)
    assert cb.trial_timeout_s == 10.0, "the cooldown by default"
    assert cb.is_open("k") is False                # the trial that is lost, at t=20
    clock.advance(9.9)
    assert cb.is_open("k") is True
    clock.advance(0.1)                             # t=30: given up, exactly at the bound
    assert [cb.is_open("k") for _ in range(3)] == [False, True, True]
    clock.advance(9.9)
    assert cb.is_open("k") is True, "the second trial has a whole timeout of its own"
    clock.advance(0.1)
    assert cb.is_open("k") is False


def test_trial_timeout_is_its_own_number():
    clock = FakeClock()
    cb = _tripped(clock, trial_timeout_s=60.0)
    assert cb.is_open("k") is False
    clock.advance(59.0)
    assert cb.is_open("k") is True, "a slow trial was overtaken at the cooldown"
    clock.advance(1.0)
    assert cb.is_open("k") is False
    cb.record_failure("k")
    clock.advance(10.0)
    assert cb.is_open("k") is False, "an OPEN key waits the cooldown, not the trial timeout"


@pytest.mark.parametrize("bad", [0, -1.0, float("nan"), float("inf")])
def test_a_trial_timeout_that_would_never_release_or_never_hold_is_refused(bad):
    with pytest.raises(ValueError, match="trial_timeout_s"):
        CircuitBreaker(trial_timeout_s=bad)
    assert CircuitBreaker(trial_timeout_s=0.5).trial_timeout_s == 0.5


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
    assert [cb.is_open("k"), other.is_open("k"), cb.is_open("k")] == [False, True, True]
    cb.record_success("k")
    assert other.is_open("k") is False


def test_a_trial_on_one_key_holds_no_other():
    clock = FakeClock()
    cb = CircuitBreaker(fail_threshold=1, cooldown_s=10.0, now=clock)
    cb.record_failure("a")
    cb.record_failure("b")
    clock.advance(10.0)
    assert [cb.is_open(k) for k in ("a", "b", "a", "b")] == [False, False, True, True]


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
        cb.is_open("openai")                         # open→half_open (logged)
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
        assert cb.is_open("k") is False
        cb.record_failure("k")                      # half-open → open
    assert [r.getMessage() for r in caplog.records] == [
        "event=breaker_transition key=k from=closed to=open fails=1",
        "event=breaker_transition key=k from=open to=half_open",
        "event=breaker_transition key=k from=half_open to=open"]


def test_a_lost_trial_is_logged_as_the_next_one_starting(caplog):
    import logging
    clock = FakeClock()
    cb = _tripped(clock)
    assert cb.is_open("k") is False
    clock.advance(10.0)
    with caplog.at_level(logging.DEBUG, logger="cogno_homeo.breaker"):
        assert cb.is_open("k") is False
    assert [r.getMessage() for r in caplog.records] == [
        "event=breaker_transition key=k from=half_open to=half_open"]
