"""The notebook of the background loops — :mod:`cogno_homeo.loop_beats`.

What it has to tell apart, each with the control that shows the neighbouring state is NOT it:

* DIED — the task ended on its own (and a cancelled task did not die);
* FAILING — three failed ticks in a row (two are not; one good tick in between zeroes the run);
* SILENT — no good tick for three of the loop's own intervals, never under the floor (a loop
  with no declared interval can never be silent);
* INSUFFICIENT — no data: never ticked. Never ``ok``, never bad.

and the ``tick()`` seam that feeds it: it keeps a lifespan loop alive exactly as
``contextlib.suppress(Exception)`` did and now WRITES the failure.

The clock is injected (monotonic by contract): no test here sleeps or reads the wall clock.

All loop names and error strings below are synthetic.
"""

from __future__ import annotations

import asyncio
import logging

import pytest

from cogno_homeo import loop_beats as lb


class _Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


def _beats() -> "tuple[lb.LoopBeats, _Clock]":
    clock = _Clock()
    return lb.LoopBeats(now=clock), clock


# ── insufficient: no data is neither ok nor bad ──────────────────────────────────────────────

def test_a_loop_nobody_declared_and_a_loop_that_never_ticked_are_insufficient():
    beats, _ = _beats()
    assert beats.state_of("sweep") == lb.INSUFFICIENT
    beats.declare("sweep")
    assert beats.state_of("sweep") == lb.INSUFFICIENT
    assert lb.INSUFFICIENT not in lb.BAD
    # the control: the same loop after ONE good tick is ok
    beats.ok("sweep")
    assert beats.state_of("sweep") == lb.OK


# ── failing: three in a row ──────────────────────────────────────────────────────────────────

def test_three_failed_ticks_in_a_row_are_failing_and_two_are_not():
    beats, _ = _beats()
    beats.declare("poll", every_s=60)
    beats.ok("poll")
    beats.failed("poll", ValueError("x"))
    beats.failed("poll", ValueError("x"))
    assert beats.state_of("poll") == lb.OK                       # two: a blip
    assert beats.failed("poll", ValueError("x")) == lb.FAILURES_BEFORE_FAILING
    assert beats.state_of("poll") == lb.FAILING


def test_one_good_tick_zeroes_the_run_of_failures():
    beats, _ = _beats()
    beats.declare("poll", every_s=60)
    for _ in range(2):
        beats.failed("poll", "Boom")
    beats.ok("poll")
    for _ in range(2):
        beats.failed("poll", "Boom")
    assert beats.state_of("poll") == lb.OK                       # 2 + 2 with a good one between
    beats.failed("poll", "Boom")
    assert beats.state_of("poll") == lb.FAILING


def test_a_failing_loop_recovers_with_one_good_tick():
    beats, _ = _beats()
    beats.declare("poll", every_s=60)
    for _ in range(5):
        beats.failed("poll", "Boom")
    assert beats.state_of("poll") == lb.FAILING
    beats.ok("poll")
    assert beats.state_of("poll") == lb.OK
    assert beats.snapshot()["poll"]["error"] == ""


def test_the_error_kept_is_the_type_never_the_message():
    beats, _ = _beats()
    beats.declare("poll")
    beats.failed("poll", RuntimeError("tenant=example password=hunter2 SELECT * FROM t"))
    row = beats.snapshot()["poll"]
    assert row["error"] == "RuntimeError"
    assert "hunter2" not in repr(beats.snapshot())
    # a string is reduced to the characters of a class name
    beats.failed("poll", "pool timeout; host=db.internal")
    assert beats.snapshot()["poll"]["error"] == "pool_timeout_host_db_internal"


# ── silent: three intervals, never under the floor ───────────────────────────────────────────

def test_a_loop_is_silent_after_three_of_its_intervals_without_a_good_tick():
    beats, clock = _beats()
    beats.declare("meter", every_s=1000.0)
    beats.ok("meter")
    clock.t += 3000.0
    assert beats.state_of("meter") == lb.OK                      # exactly three: not yet
    clock.t += 1.0
    assert beats.state_of("meter") == lb.SILENT
    beats.ok("meter")
    assert beats.state_of("meter") == lb.OK


def test_the_silence_floor_protects_a_short_interval_loop():
    beats, clock = _beats()
    beats.declare("ping", every_s=60.0)
    beats.ok("ping")
    clock.t += 3 * 60.0 + 1.0                                    # three intervals…
    assert beats.state_of("ping") == lb.OK                       # …under the floor: a long tick
    assert lb.silent_after_s(60.0) == lb.SILENT_FLOOR_S
    clock.t = 1000.0 + lb.SILENT_FLOOR_S + 1.0
    assert beats.state_of("ping") == lb.SILENT


def test_a_loop_that_never_ticks_at_all_goes_silent_from_its_start():
    beats, clock = _beats()
    beats.declare("poll", every_s=600.0)
    clock.t += 1801.0
    assert beats.state_of("poll") == lb.SILENT                   # hung inside its first tick


def test_a_loop_with_no_declared_interval_is_never_silent():
    beats, clock = _beats()
    beats.declare("ingest")                                      # no every_s
    beats.ok("ingest")
    clock.t += 10 ** 7
    assert beats.state_of("ingest") == lb.OK
    # the control: the same history WITH an interval is silent
    beats.declare("reindex", every_s=600.0)
    clock.t += 10 ** 7
    assert beats.state_of("reindex") == lb.SILENT


def test_a_zero_or_negative_interval_is_no_interval():
    beats, clock = _beats()
    beats.declare("poll", every_s=0)
    beats.ok("poll")
    clock.t += 10 ** 7
    assert beats.state_of("poll") == lb.OK


# ── died ─────────────────────────────────────────────────────────────────────────────────────

def test_a_dead_loop_is_died_whatever_its_last_tick_and_a_new_start_clears_it():
    beats, _ = _beats()
    beats.declare("ingest", every_s=60)
    beats.ok("ingest")
    beats.died("ingest", outcome="raised", error=RuntimeError("secret"))
    assert beats.state_of("ingest") == lb.DIED
    assert beats.snapshot()["ingest"]["error"] == "RuntimeError"
    beats.ok("ingest")                                           # a stray report changes nothing
    assert beats.state_of("ingest") == lb.DIED
    beats.declare("ingest", every_s=60)                          # the loop started again
    assert beats.state_of("ingest") != lb.DIED


def test_states_is_the_closed_alphabet_and_carries_no_error():
    beats, _ = _beats()
    beats.declare("poll")
    beats.failed("poll", RuntimeError("secret words"))
    assert set(beats.states().values()) <= set(lb.STATES)
    assert "secret" not in repr(beats.states()) and "RuntimeError" not in repr(beats.states())


# ── tick(): the lifespan's seam ──────────────────────────────────────────────────────────────

def test_tick_swallows_the_exception_and_writes_it(caplog):
    beats, _ = _beats()
    with caplog.at_level(logging.WARNING, logger="cogno_homeo.loop_beats"):
        with beats.tick("poll"):
            raise KeyError("tenant example")
    # the loop goes on (nothing propagated), and the failure exists now
    assert beats.snapshot()["poll"]["failures"] == 1
    lines = [r.getMessage() for r in caplog.records]
    assert lines == ["event=loop_tick_failed loop=poll consecutive=1 threshold=3 error=KeyError"]
    assert "example" not in " ".join(lines)
    assert caplog.records[0].levelno == logging.WARNING


def test_tick_escalates_to_error_on_the_third_in_a_row(caplog):
    beats, _ = _beats()
    with caplog.at_level(logging.WARNING, logger="cogno_homeo.loop_beats"):
        for _ in range(3):
            with beats.tick("poll"):
                raise ValueError("x")
    assert [r.levelno for r in caplog.records] == [logging.WARNING, logging.WARNING,
                                                   logging.ERROR]


def test_tick_records_a_good_tick_and_says_nothing(caplog):
    beats, _ = _beats()
    with caplog.at_level(logging.DEBUG, logger="cogno_homeo.loop_beats"):
        with beats.tick("poll"):
            pass
    assert beats.state_of("poll") == lb.OK and caplog.records == []


def test_tick_lets_a_cancellation_through_unrecorded():
    beats, _ = _beats()
    with pytest.raises(asyncio.CancelledError):
        with beats.tick("poll"):
            raise asyncio.CancelledError
    assert "poll" not in beats.snapshot()            # neither a failure nor a good tick
    assert beats.state_of("poll") == lb.INSUFFICIENT
    # …and on a loop that already has a history, the run of failures is not advanced
    beats.failed("poll", "Boom")
    with pytest.raises(asyncio.CancelledError):
        with beats.tick("poll"):
            raise asyncio.CancelledError
    assert beats.snapshot()["poll"]["failures"] == 1


def test_reporter_is_the_on_tick_seam_and_never_raises():
    beats, _ = _beats()
    on_tick = beats.reporter("sweep")
    on_tick(None)
    assert beats.state_of("sweep") == lb.OK
    for _ in range(3):
        on_tick(RuntimeError("x"))
    assert beats.state_of("sweep") == lb.FAILING

    class _Broken(lb.LoopBeats):
        def ok(self, name: str) -> None:
            raise RuntimeError("the notebook is broken")
    _Broken().reporter("sweep")(None)                            # must not raise


def test_a_name_is_reduced_to_the_spawn_alphabet():
    assert lb.clean_name("Data Ingest;DROP") == "data_ingest_drop"
    assert lb.clean_name("") == "unnamed"
    assert len(lb.clean_name("x" * 200)) == 40


def test_reset_clears_the_notebook():
    beats, _ = _beats()
    beats.declare("poll", every_s=60)
    beats.ok("poll")
    assert beats.snapshot() != {}
    beats.reset()
    assert beats.snapshot() == {}
    assert beats.state_of("poll") == lb.INSUFFICIENT
