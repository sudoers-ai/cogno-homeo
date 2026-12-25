"""
What the lane does when something FAILS under it, or when it is told to stop — on a clock the
tests own (``virtual_time``), so every schedule is exact:

* what the lane depends on fails (a port, ``deadline``, ``parse``): the row stays, the lock goes,
  the lane asks again after ``lead_retry_s``. Time after time, a port or ``deadline`` ends
  :meth:`run` and the row still stays; only ``parse`` costs the row, at the ``max_failures``-th;
* the row leaves the queue BEFORE any hook hears of the job, and before an overrun job's lock is
  released;
* a stop cancels the running job and waits for it, up to ``grace_s``, and nothing that fails on
  the way out takes its place: no job starts after it;
* a task the lane left behind fails in silence: asyncio logs nothing of its text.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import hashlib
import itertools
import logging
from datetime import timedelta
from decimal import Decimal
from fractions import Fraction

import pytest
from virtual_time import run_virtual

from cogno_homeo import InMemoryLaneQueue, JobNotStarted, LeaderLane, Lease

QUOTED = "row 7 quoted: zqx-secret"
PORTS = ("lead", "peek", "remove", "beat", "release")


def now() -> float:
    return asyncio.get_running_loop().time()


class Store(InMemoryLaneQueue):
    """The double with a log of every call, calls that take time, and calls that fail.

    ``slow`` is seconds per step; ``breaks(step)`` says whether that call raises."""

    def __init__(self, *, slow=None, breaks=lambda _step: False, log=None, **kw):
        super().__init__(clock=now, **kw)
        self.slow = slow or {}
        self.breaks = breaks
        self.log = log if log is not None else []

    async def _call(self, step, what=None):
        self.log.append((step, what))
        await asyncio.sleep(self.slow.get(step, 0))
        if self.breaks(step):
            raise ConnectionError(f"{step}: {QUOTED}")

    async def lead(self):
        await self._call("lead")
        return await super().lead()

    async def release(self):
        await self._call("release")
        await super().release()

    async def peek(self, *, kinds=None):
        await self._call("peek")
        return await super().peek(kinds=kinds)

    async def remove(self, job_id):
        await self._call("remove", job_id)
        await super().remove(job_id)

    async def beat(self, *, leader, running=""):
        await self._call("beat", running)
        await super().beat(leader=leader, running=running)

    @property
    def names(self):
        return [r["name"] for r in self._rows]

    @property
    def held(self):
        return self._lease.holder is self


class Told:
    """The hooks, writing down what the host hears, when, and what was in the queue then."""

    def __init__(self, q):
        self.q = q
        self.heard: list = []
        self.exceptions: list = []

    def _hear(self, hook, job, detail):
        self.heard.append((hook, job["name"], detail, list(self.q.names)))

    def on_result(self, job, result):
        self._hear("result", job, result)

    def on_error(self, job, exc):
        self.exceptions.append(exc)
        self._hear("error", job, type(exc).__name__)

    async def on_timeout(self, job, deadline_s):
        self._hear("timeout", job, deadline_s)

    def on_retry(self, step, exc):
        self.exceptions.append(exc)
        self.heard.append(("retry", step, now()))

    def of(self, hook):
        return [h for h in self.heard if h[0] == hook]


def _seconds(value):
    async def deadline(_job):
        return value
    return deadline


async def _finish(_job):
    return "done"


async def _forever(_job):
    await asyncio.Event().wait()


def _lane(q, told, **kw):
    hooks = {name: getattr(told, name) for name in ("on_result", "on_error", "on_timeout", "on_retry")}
    kw = {"work": _finish, "deadline": _seconds(5.0), "name": "p", **hooks, **kw}
    return LeaderLane(queue=q, lock=q, heartbeat=q, **kw)


async def _until(predicate):
    while not predicate():
        await asyncio.sleep(0.01)


async def _stopped(task):
    """Cancel a lane, wait for its end, and return how long the end took."""
    asked = now()
    task.cancel()
    await asyncio.wait({task})
    assert task.cancelled(), "the lane did not end as cancelled"
    return now() - asked


# ── what the lane depends on is down ─────────────────────────────────────────────────


@pytest.mark.parametrize("down", [
    {*PORTS, "deadline"}, {"deadline"}, {"lead"}, {"peek"}, {"kinds"}, {"remove"},
], ids=lambda down: "+".join(sorted(down)) if len(down) == 1 else "everything")
@pytest.mark.parametrize("since", [5.0, 5.05])
def test_a_store_DOWN_for_one_second_over_100_queued_jobs_loses_none_and_repeats_none(down, since):
    async def main():
        def broken(step):
            return step in down and since <= now() < since + 1.0

        q = Store(breaks=broken)
        for n in range(100):
            await q.push(name=n)
        told, ran = Told(q), []

        async def deadline(_job):
            await asyncio.sleep(0.02)
            if broken("deadline"):
                raise ConnectionError(QUOTED)
            return 5.0

        def kinds():
            if broken("kinds"):
                raise ConnectionError(QUOTED)

        async def work(job):
            ran.append(job["name"])
            await asyncio.sleep(0.1)

        lane = _lane(q, told, work=work, deadline=deadline, kinds=kinds, max_deadline_failures=2,
                     on_beat_error=lambda _exc: None)
        task = asyncio.ensure_future(lane.run())
        await _until(lambda: task.done() or not q._rows and len(told.of("result")) == 100)
        assert not task.done(), "the outage ended the lane"
        assert ran == list(range(100)), "a job was lost, repeated or overtaken"
        assert [h[1] for h in told.of("result")] == list(range(100)) and told.of("error") == []
        assert len(told.of("retry")) == 1, "one second is one failure, not one per job"
        assert now() < 100 * 0.12 + 30.0 + 1.0, "it did not come back after one interval"
        await _stopped(task)

    run_virtual(main())


@pytest.mark.parametrize("error", [ValueError, asyncio.CancelledError])
def test_a_row_that_NEVER_can_be_parsed_is_dropped_at_the_fifth_failure_in_a_row(error, caplog):
    async def main():
        q = Store()
        await q.push(name="bad", text=QUOTED)
        await q.push(name="good")
        asked, rows = [], []
        told = Told(q)

        def parse(row):
            if row["name"] == "bad":
                asked.append((now(), q.held))
                raise error(QUOTED)
            return dict(row)

        def on_error(row, exc):
            rows.append(row)
            told.on_error(row, exc)

        lane = _lane(q, told, parse=parse, on_error=on_error)
        task = asyncio.ensure_future(lane.run(lead_retry_s=30.0))
        await asyncio.sleep(119.0)
        assert q.names == ["bad", "good"] and told.of("error") == [], "dropped too early"
        assert q._lease.holder is None, "a lane that waits keeps the others out"
        assert lane.current is None and caplog.records == []
        await _until(lambda: task.done() or not q._rows)
        assert not task.done(), "the row stopped the lane"
        await _stopped(task)
        assert asked == [(t, True) for t in (0.0, 30.0, 60.0, 90.0, 120.0)]
        assert told.heard == [
            *[("retry", "parse", t) for t in (0.0, 30.0, 60.0, 90.0)],
            ("error", "bad", "JobNotStarted", ["good"]),
            ("result", "good", "done", [])]
        assert rows == [{"id": 1, "name": "bad", "text": QUOTED}], "there is no job: the raw row"
        *kept, dropped = told.exceptions
        assert [type(exc) for exc in kept] == [error] * 4
        assert isinstance(dropped, JobNotStarted) and type(dropped.__cause__) is error
        assert dropped.reason == "parse_failed"
        assert str(dropped) == f"reason=parse_failed error={error.__name__}", "the text was quoted"
        # The lane says it as well, at a level that is seen without asking for it: a host that set
        # no ``on_error`` would lose the row in silence.
        line, = caplog.records
        assert line.levelno == logging.WARNING and line.exc_info is None
        digest = hashlib.sha256(b"1").hexdigest()[:12]
        assert line.getMessage() == (
            f"event=lane_job_dropped job={digest} failures=5 error={error.__name__}")

    with caplog.at_level(logging.INFO, logger="cogno_homeo.lane"):
        run_virtual(main())


@pytest.mark.parametrize("error", [ConnectionError, asyncio.CancelledError])
@pytest.mark.parametrize("calls", ["as it is called", "as it runs"])
@pytest.mark.parametrize("bound", [None, 1, 3])
def test_a_DEADLINE_that_fails_ends_the_run_with_its_error_and_the_row_stays(bound, calls, error):
    async def main():
        q = Store()
        for name in ("first", "behind"):
            await q.push(name=name)
        told, broken = Told(q), error(QUOTED)

        async def fails(_job):
            raise broken

        def fails_at_once(_job):
            raise broken

        kw = {} if bound is None else {"max_deadline_failures": bound}
        lane = _lane(q, told, deadline=fails if calls == "as it runs" else fails_at_once, **kw)
        for again in range(3):                       # as often as a supervisor starts it again
            started, told.heard = now(), []
            task = asyncio.ensure_future(lane.run(lead_retry_s=30.0))
            await asyncio.wait({task})
            assert not task.cancelled(), "it ended as if somebody had stopped it"
            raised = task.exception()
            if error is ConnectionError:
                assert raised is broken, "not the host's own exception"
            else:
                assert isinstance(raised, RuntimeError)
                assert isinstance(raised.__cause__, asyncio.CancelledError)
            tries = [started + 30.0 * n for n in range(bound or 1)]
            assert told.heard == [("retry", "deadline", t) for t in tries[:-1]], "retried or dropped"
            assert now() == tries[-1] and q.names == ["first", "behind"]
            assert q._lease.holder is None and lane.current is None

    run_virtual(main())


def test_a_row_whose_deadline_is_NEVER_told_blocks_the_lane_unless_parse_refuses_it():
    """The cost of never dropping it, and the way out until a queue can put a row at its end:
    what ``parse`` refuses is dropped, and ``on_error`` may push it again behind the others."""
    async def main():
        for refused in (False, True):
            q = Store()
            for name in ("bad", "good", "good too"):
                await q.push(name=name)
            told, pushes, ended = Told(q), [], 0

            def parse(row):
                if refused and row["name"] == "bad":
                    raise ValueError(QUOTED)
                return dict(row)

            async def deadline(job):
                if job["name"] == "bad":
                    raise ValueError(QUOTED)
                return 5.0

            def on_error(row, exc):
                told.on_error(row, exc)
                pushes.append(asyncio.ensure_future(q.push(name=row["name"])))

            lane = _lane(q, told, parse=parse, deadline=deadline, on_error=on_error)
            until = now() + 125.0
            while now() < until:
                task = asyncio.ensure_future(lane.run(lead_retry_s=30.0))
                await asyncio.wait({task}, timeout=until - now())
                if not task.done():
                    await _stopped(task)
                    break
                assert isinstance(task.exception(), ValueError)
                ended += 1
                await asyncio.sleep(10.0)
            if refused:
                assert ended == 0 and [h[1] for h in told.of("result")] == ["good", "good too"]
                assert len(pushes) == 1 and q.names == ["bad"]
            else:
                assert ended == 13, "it raises at every start"
                assert told.heard == [] and q.names == ["bad", "good", "good too"]

    run_virtual(main())


#: What is down in the outage below, besides whatever a job of this test never needs.
OUTAGES = ({*PORTS, "deadline"}, {"deadline"}, {"deadline", "remove"}, {"lead", "release"}, {"peek"},
           {"remove"}, {"beat", "deadline"})


async def _outage(down, since, bound, *, lasts=600.0, jobs=8):
    """``jobs`` rows, ``down`` failing from ``since`` for ``lasts`` seconds, and a supervisor that
    starts the lane again ten seconds after it ends. Returns (never done, told as failed, done
    more than once, times the lane ended)."""
    def broken(step):
        return step in down and since <= now() < since + lasts

    q = Store(breaks=broken, slow={"remove": 0.01})
    for n in range(jobs):
        await q.push(name=n)
    told, ran = Told(q), []

    async def deadline(_job):
        await asyncio.sleep(0.02)
        if broken("deadline"):
            raise ConnectionError(QUOTED)
        return 5.0

    async def work(job):
        ran.append(job["name"])
        await asyncio.sleep(0.05)

    ended = 0

    async def supervisor():
        nonlocal ended
        lane = _lane(q, told, work=work, deadline=deadline, on_beat_error=lambda _exc: None,
                     **({} if bound is None else {"max_deadline_failures": bound}))
        while True:
            with contextlib.suppress(ConnectionError):
                await lane.run(lead_retry_s=30.0)
            ended += 1
            await asyncio.sleep(10.0)

    task = asyncio.ensure_future(supervisor())
    while q._rows or now() < since + lasts:
        await asyncio.sleep(1.0)
    await asyncio.sleep(1.0)
    await _stopped(task)
    done = {h[1] for h in told.of("result")}
    return len(set(range(jobs)) - done), len(told.of("error")), len(ran) - len(set(ran)), ended


@pytest.mark.parametrize("bound", [None, 3, 100])
def test_TEN_MINUTES_without_a_store_lose_no_job_and_drop_none(bound, caplog):
    """Whatever is down and whenever it went. A job may run twice where its row could not be
    removed after it ended, and nowhere else."""
    lost = dropped = ended = 0
    with caplog.at_level(logging.INFO, logger="cogno_homeo.lane"):
        for down in OUTAGES:
            for tick in range(20):
                seen = run_virtual(_outage(down, 0.013 * tick, bound))
                lost, dropped, ended = lost + seen[0], dropped + seen[1], ended + seen[3]
                assert seen[2] == 0 or "remove" in down, f"{down}: a job was run again"
    assert (lost, dropped) == (0, 0) and caplog.records == []
    assert ended > 0, "the control: the outage did reach the supervisor"


@pytest.mark.parametrize("hook", ["on_error", "on_retry"])
def test_a_hook_that_RAISES_ends_the_run_with_its_exception(hook):
    async def main():
        q = Store()
        await q.push(name="bad")

        def parse(_row):
            raise ValueError(QUOTED)

        def broken_hook(*_):
            raise LookupError("the hook's own")

        lane = _lane(q, Told(q), parse=parse, max_failures=2, **{hook: broken_hook})
        with pytest.raises(LookupError):
            await lane.run(lead_retry_s=30.0)
        assert q.names == ([] if hook == "on_error" else ["bad"]), "told of a row still queued"
        assert q._lease.holder is None

    run_virtual(main())


def test_the_default_hooks_name_the_step_the_reason_and_the_class_only(caplog):
    async def main():
        for where in ("parse", "deadline"):
            q = Store()
            await q.push(name="bad")
            caplog.clear()

            def parse(row):
                if where == "parse":
                    raise ValueError(QUOTED)
                return row

            async def deadline(_job):
                raise ValueError(QUOTED)

            lane = LeaderLane(queue=q, lock=q, heartbeat=q, work=_finish, parse=parse,
                              deadline=deadline, max_failures=2, max_deadline_failures=2)
            task = asyncio.ensure_future(lane.run())
            await _until(lambda: task.done() or not q._rows)
            if where == "parse":
                await _stopped(task)
            else:
                assert isinstance(task.exception(), ValueError) and q.names == ["bad"]
            records = [r for r in caplog.records
                       if r.name == "cogno_homeo.lane" and r.levelno == logging.DEBUG]
            dropped = ["event=lane_job_not_started reason=parse_failed error=ValueError"]
            assert [r.getMessage() for r in records] == [
                f"event=lane_retry step={where} error=ValueError",
                *(dropped if where == "parse" else [])]

    with caplog.at_level(logging.DEBUG, logger="cogno_homeo.lane"):
        run_virtual(main())


def test_the_failures_that_drop_a_row_are_ITS_OWN_and_in_a_row():
    """Four failures of the row, one of the queue, four more of the row, and it runs."""
    async def main():
        queue_down = {"at": 5}
        passes = []

        def breaks(step):
            if step == "peek":
                passes.append(now())
                return len(passes) == queue_down["at"]
            return False

        q = Store(breaks=breaks)
        await q.push(name="slow to start")
        told, asked = Told(q), []

        def parse(row):
            asked.append(now())
            if len(asked) <= 8:
                raise ConnectionError(QUOTED)
            return dict(row)

        task = asyncio.ensure_future(_lane(q, told, parse=parse).run(lead_retry_s=30.0))
        await _until(lambda: task.done() or not q._rows)
        await _stopped(task)
        assert [h[1] for h in told.of("retry")] == ["parse"] * 4 + ["peek"] + ["parse"] * 4
        assert told.of("error") == [] and told.of("result") == [("result", "slow to start", "done", [])]

    run_virtual(main())


def test_each_row_has_a_count_of_its_own():
    async def main():
        q = Store()
        for name in ("bad", "bad too", "good"):
            await q.push(name=name)
        told = Told(q)

        def parse(row):
            if row["name"].startswith("bad"):
                raise ValueError(QUOTED)
            return dict(row)

        task = asyncio.ensure_future(
            _lane(q, told, parse=parse, max_failures=2).run(lead_retry_s=30.0))
        await _until(lambda: task.done() or not q._rows)
        await _stopped(task)
        assert [h[:3] for h in told.heard] == [
            ("retry", "parse", 0.0), ("error", "bad", "JobNotStarted"),
            ("retry", "parse", 30.0), ("error", "bad too", "JobNotStarted"),
            ("result", "good", "done")]

    run_virtual(main())


@pytest.mark.parametrize("before", ["it ran", "it was dropped", "somebody else led"])
def test_a_job_under_an_id_used_BEFORE_does_not_inherit_its_failures(before):
    """The double gives an id again once its row is gone, and so may a queue that should not. The new job's first
    failure is its first, whatever became of the old one: it ran in the end, it was dropped, or
    another process took it while this one did not lead."""
    async def main():
        lease = Lease()
        q = Store(lease=lease)
        await q.push(name="old")
        told, failed = Told(q), {"old": 0, "new": 0}
        fails = {"old": 5 if before == "it was dropped" else 4, "new": 4}

        def parse(row):
            if failed[row["name"]] < fails[row["name"]]:
                failed[row["name"]] += 1
                raise ValueError(QUOTED)
            return dict(row)

        task = asyncio.ensure_future(_lane(q, told, parse=parse).run(lead_retry_s=30.0))
        if before == "somebody else led":
            await _until(lambda: failed["old"] == 4)
            lease.holder = object()
            await asyncio.sleep(30.0)
            await q.remove(1)
            lease.holder = None
        else:
            await _until(lambda: not q._rows)
        assert await q.push(name="new") and q._rows[0]["id"] == 1, "the control: the id came back"
        await _until(lambda: task.done() or not q._rows)
        await _stopped(task)
        assert failed["new"] == 4, "it was dropped before its fifth failure"
        assert told.heard[-1] == ("result", "new", "done", [])
        dropped = [("error", "old", "JobNotStarted", [])] if before == "it was dropped" else []
        assert told.of("error") == dropped

    run_virtual(main())


def test_the_failures_of_a_row_that_SOMEBODY_ELSE_removed_do_not_count_for_the_next():
    async def main():
        q = Store()
        for name in ("bad", "hiccup"):
            await q.push(name=name)
        told, failed = Told(q), []

        def parse(row):
            if row["name"] == "bad" or "hiccup" not in failed:
                failed.append(row["name"])
                raise ValueError(QUOTED)
            return dict(row)

        task = asyncio.ensure_future(_lane(q, told, parse=parse).run(lead_retry_s=30.0))
        await _until(lambda: len(failed) == 4)
        await q.remove(1)                            # while the lane waits, between two tries
        await _until(lambda: task.done() or not q._rows)
        await _stopped(task)
        assert failed == ["bad"] * 4 + ["hiccup"] and told.of("error") == [], "dropped at its first"
        assert told.of("result") == [("result", "hiccup", "done", [])]

    run_virtual(main())


def test_while_one_process_waits_ANOTHER_takes_the_lane_and_the_row():
    async def main():
        lease, rows = Lease(), []
        qa, qb = Store(lease=lease, rows=rows), Store(lease=lease, rows=rows)
        await qa.push(name="j")
        a, b = Told(qa), Told(qb)

        async def cut_off(_job):
            raise ConnectionError(QUOTED)

        ta = asyncio.ensure_future(
            _lane(qa, a, deadline=cut_off, max_deadline_failures=2).run(lead_retry_s=30.0))
        await _until(lambda: a.of("retry"))
        tb = asyncio.ensure_future(_lane(qb, b).run(lead_retry_s=1.0))
        await _until(lambda: b.of("result"))
        assert now() < 2.0, "the other process had to wait for the one that cannot"
        await _stopped(ta)
        await _stopped(tb)
        assert a.of("error") == [] and rows == []

    run_virtual(main())


@pytest.mark.parametrize("step", ["lead", "peek", "kinds"])
def test_a_port_that_NEVER_answers_ends_the_run_with_its_own_exception(step):
    async def main():
        q = Store(breaks=lambda asked: asked == step)
        await q.push(name="j")
        told = Told(q)

        def kinds():
            if step == "kinds":
                raise ConnectionError(f"{step}: {QUOTED}")

        with pytest.raises(ConnectionError, match=f"{step}: ") as raised:
            await _lane(q, told, kinds=kinds).run(lead_retry_s=30.0)
        heard = "peek" if step == "kinds" else step
        assert told.heard == [("retry", heard, t) for t in (0.0, 30.0, 60.0, 90.0)]
        assert now() == 120.0 and raised.value not in told.exceptions
        assert raised.value.__cause__ is None and raised.value.__context__ is None
        assert q.names == ["j"] and q._lease.holder is None

    run_virtual(main())


def test_a_port_that_fails_FOUR_times_and_answers_is_forgiven_every_time():
    async def main():
        calls = {"lead": 0}

        def breaks(step):
            if step != "lead":
                return False
            calls["lead"] += 1
            return calls["lead"] % 5 != 0          # four failures, one answer, and again

        lease = Lease()
        q = Store(breaks=breaks, lease=lease)
        for name in ("a", "b"):
            await q.push(name=name)
        told = Told(q)
        task = asyncio.ensure_future(_lane(q, told).run(lead_retry_s=1.0))
        await _until(lambda: task.done() or not q._rows)
        assert not task.done()
        lease.holder = object()                    # an answer of "not you" is an answer too
        await _until(lambda: task.done() or calls["lead"] >= 30)
        assert not task.done()
        await _stopped(task)
        assert [h[1] for h in told.of("result")] == ["a", "b"]

    run_virtual(main())


def test_a_deadline_that_fails_shows_that_the_ports_ANSWER():
    """Four failures of the lock, one of the deadline, four of the lock: none is a fifth."""
    async def main():
        calls = {"lead": 0}

        def breaks(step):
            if step != "lead":
                return False
            calls["lead"] += 1
            return calls["lead"] < 10 and calls["lead"] != 5

        q = Store(breaks=breaks)
        await q.push(name="j")
        told, asked = Told(q), []

        async def deadline(_job):
            asked.append(now())
            if len(asked) == 1:
                raise ConnectionError(QUOTED)
            return 5.0

        task = asyncio.ensure_future(
            _lane(q, told, deadline=deadline, max_deadline_failures=2).run(lead_retry_s=1.0))
        await _until(lambda: task.done() or not q._rows)
        assert not task.done(), "failures of different things were added up"
        await _stopped(task)
        assert [h[1] for h in told.of("retry")] == ["lead"] * 4 + ["deadline"] + ["lead"] * 4
        assert [h[1] for h in told.of("result")] == ["j"]

    run_virtual(main())


# ── the row that could not be removed ────────────────────────────────────────────────


@pytest.mark.parametrize("fails", [2, None])
def test_a_job_that_RAN_is_not_run_again_while_its_row_cannot_be_removed(fails):
    """The lane keeps the lock, asks for the removal alone, and the host hears once, after it.
    If the row never goes, :meth:`run` ends, the host hears all the same, and the row stays."""
    async def main():
        removals = []

        def breaks(step):
            if step == "remove":
                removals.append((now(), q.held))
                return fails is None or len(removals) <= fails
            return False

        q = Store(breaks=breaks)
        await q.push(name="paid")
        told, ran = Told(q), []

        async def work(job):
            ran.append(job["name"])

        task = asyncio.ensure_future(_lane(q, told, work=work).run(lead_retry_s=30.0))
        await asyncio.sleep(15.0)
        assert q.held, "between two tries another process could take the row and run it again"
        await _until(lambda: task.done() or not q._rows)
        times = (0.0, 30.0, 60.0) if fails else (0.0, 30.0, 60.0, 90.0, 120.0)
        assert removals == [(t, True) for t in times]
        assert told.of("retry") == [("retry", "remove", t) for t in times[:-1]]
        assert ran == ["paid"], "a finished job was run again"
        if fails:
            assert told.heard[-1] == ("result", "paid", None, [])
            await asyncio.sleep(1.0)
            steps = [step for step, _ in q.log]
            after = steps[len(steps) - steps[::-1].index("remove"):]
            assert after[:3] == ["lead", "beat", "peek"], "a pass is one row, asked for as leader"
            await _stopped(task)
        else:
            assert isinstance(task.exception(), ConnectionError)
            assert told.heard[-1] == ("result", "paid", None, ["paid"]) and q._lease.holder is None
        assert len(told.of("result")) == 1

    run_virtual(main())


def test_a_lane_that_LOST_the_lock_does_not_remove_a_row_somebody_else_leads():
    async def main():
        down = {"remove"}
        lease = Lease()
        q = Store(breaks=lambda step: step in down, lease=lease)
        await q.push(name="paid")
        told = Told(q)
        lane = _lane(q, told)
        task = asyncio.ensure_future(lane.run(lead_retry_s=30.0))
        await _until(lambda: told.of("retry"))
        lease.holder = object()
        down.clear()
        await asyncio.sleep(100.0)
        assert [what for step, what in q.log if step == "remove"] == [1], "removed without the lock"
        assert told.of("result") == [("result", "paid", "done", ["paid"])], "told once, all the same"
        await _stopped(task)
        assert len(told.of("result")) == 1

    run_virtual(main())


def test_a_DROPPED_row_that_cannot_be_removed_is_reported_once_and_only_when_it_is_gone():
    async def main():
        removals = []

        def breaks(step):
            if step == "remove":
                removals.append(now())
            return step == "remove" and len(removals) == 1

        q = Store(breaks=breaks)
        await q.push(name="bad")
        told, asked = Told(q), []

        def parse(_row):
            asked.append(now())
            raise ValueError(QUOTED)

        task = asyncio.ensure_future(
            _lane(q, told, parse=parse, max_failures=2).run(lead_retry_s=30.0))
        await _until(lambda: task.done() or not q._rows)
        await _stopped(task)
        assert asked == [0.0, 30.0] and removals == [30.0, 60.0]
        assert told.heard == [("retry", "parse", 0.0), ("retry", "remove", 30.0),
                              ("error", "bad", "JobNotStarted", [])]

    run_virtual(main())


# ── out of the queue first, told second ──────────────────────────────────────────────


@pytest.mark.parametrize("ending", ["returns", "raises", "overruns", "cannot be parsed"])
def test_a_hook_that_PUSHES_the_job_again_under_a_unique_key_is_not_refused(ending):
    async def main():
        q = Store(unique=("name",), slow={"remove": 1.0})
        await q.push(name="j")
        accepted = []

        async def push():
            accepted.append(await q.push(name="j"))

        async def on_timeout(_job, _deadline_s):
            await push()

        pushes = []

        def again(*_):
            pushes.append(asyncio.ensure_future(push()))

        async def work(_job):
            if ending == "overruns":
                await asyncio.Event().wait()
            if ending == "raises":
                raise RuntimeError(QUOTED)

        def parse(row):
            if ending == "cannot be parsed":
                raise RuntimeError(QUOTED)
            return row

        lane = LeaderLane(queue=q, lock=q, heartbeat=q, work=work, deadline=_seconds(0.5),
                          parse=parse, max_failures=1,
                          on_result=again, on_error=again, on_timeout=on_timeout)
        task = asyncio.ensure_future(lane.run(lead_retry_s=30.0))
        await _until(lambda: accepted)
        assert accepted == [True], "the row the job came from refused it"
        await _stopped(task)

    run_virtual(main())


def test_an_OVERRUN_job_never_runs_in_two_workers():
    """The removal takes a second and another process is asking for the lane all the time."""
    async def main():
        lease, rows, log = Lease(), [], []
        qa = Store(lease=lease, rows=rows, slow={"remove": 1.0}, log=log)
        qb = Store(lease=lease, rows=rows)
        await qa.push(name="stuck")
        await qa.push(name="next")
        a, b, ran = Told(qa), Told(qb), []

        async def on_timeout(job, deadline_s):
            log.append(("on_timeout", qa.held))
            await a.on_timeout(job, deadline_s)

        async def deaf(job):
            ran.append(("a", job["name"]))
            while True:
                try:
                    await asyncio.sleep(1000.0)
                    return
                except asyncio.CancelledError:
                    log.append(("cancelled", None))

        async def work_b(job):
            ran.append(("b", job["name"]))

        ta = asyncio.ensure_future(
            _lane(qa, a, work=deaf, deadline=_seconds(2.0), on_timeout=on_timeout).run())
        await _until(lambda: ran)
        tb = asyncio.ensure_future(_lane(qb, b, work=work_b).run(lead_retry_s=0.001))
        await _until(lambda: b.of("result"))
        assert ran == [("a", "stuck"), ("b", "next")], "two workers on one job"
        assert a.heard == [("timeout", "stuck", 2.0, ["next"])]
        order = [step for step in log if step[0] in ("cancelled", "remove", "on_timeout", "release")]
        assert order == [("cancelled", None), ("remove", 1), ("on_timeout", True), ("release", None)]
        await _stopped(ta)
        await _stopped(tb)

    run_virtual(main())


def test_a_queue_that_HANGS_does_not_let_an_overrun_keep_the_lane():
    async def main():
        q = Store(slow={"remove": 100.0})
        await q.push(name="stuck")
        told = Told(q)
        lane = _lane(q, told, work=_forever, deadline=_seconds(2.0), beat_s=1.0, grace_s=5.0)
        assert await q.lead()
        drain = asyncio.ensure_future(lane.drain_one())
        await _until(lambda: not q.held)
        assert now() == pytest.approx(7.0, abs=0.02), "the deadline and the grace, no more"
        assert told.heard == [("timeout", "stuck", 2.0, ["stuck"])] and lane.released
        q.log.clear()
        assert await drain is True and now() == pytest.approx(102.0)
        assert q.names == [], "the removal was abandoned"
        assert "beat" not in [step for step, _ in q.log], "it beats over the next leader's beat"

    run_virtual(main())


def test_an_overrun_whose_row_or_lock_FAILS_gives_the_lane_up_and_is_asked_again():
    async def main():
        for broken in ("remove", "release"):
            started = now()
            failing = {"left": 1}

            def breaks(step):
                if step == broken and failing["left"]:
                    failing["left"] -= 1
                    return True
                return False

            q = Store(breaks=breaks)
            await q.push(name="stuck")
            told, ran = Told(q), []

            async def work(_job):
                ran.append(now() - started)
                if len(ran) == 1:
                    await asyncio.Event().wait()

            task = asyncio.ensure_future(
                _lane(q, told, work=work, deadline=_seconds(2.0)).run(lead_retry_s=30.0))
            await asyncio.sleep(3.0)
            assert told.heard == [("timeout", "stuck", 2.0, ["stuck"] if broken == "remove" else []),
                                  ("retry", broken, started + 2.0)]
            assert q._lease.holder is None and not task.done()
            await asyncio.sleep(40.0)
            assert ran == ([0.0, 32.0] if broken == "remove" else [0.0]), "one wait, not two"
            await _stopped(task)

    run_virtual(main())


# ── by hand ──────────────────────────────────────────────────────────────────────────


def test_a_lane_drained_by_HAND_raises_what_broke_and_never_drops_the_row():
    """There is no interval between the tries, so their number proves nothing."""
    async def main():
        for where in ("parse", "deadline", "peek", "remove"):
            q = Store(breaks=lambda step: step == where)
            await q.push(name="j")
            told, ran = Told(q), []

            def parse(row):
                if where == "parse":
                    raise ConnectionError(f"parse: {QUOTED}")
                return dict(row)

            async def deadline(_job):
                if where == "deadline":
                    raise ConnectionError(f"deadline: {QUOTED}")
                return 5.0

            async def work(_job):
                ran.append(1)

            lane = _lane(q, told, parse=parse, deadline=deadline, work=work)
            for _ in range(7):
                with pytest.raises(ConnectionError, match=f"{where}: "):
                    await lane.drain_one()
                assert lane.current is None
            assert q.names == ["j"] and told.of("error") == [] and told.of("retry") == []
            assert len(ran) == len(told.of("result")) == (7 if where == "remove" else 0)

    run_virtual(main())


@pytest.mark.parametrize("where", ["parse", "deadline", "peek"])
def test_a_lane_drained_by_HAND_does_not_end_cancelled_when_nobody_stopped_it(where):
    async def main():
        def cancelled(step):
            if step == where:
                raise asyncio.CancelledError
            return False

        q = Store(breaks=cancelled)
        await q.push(name="j")

        async def deadline(_job):
            cancelled("deadline")

        def parse(_row):
            cancelled("parse")

        with pytest.raises(RuntimeError) as raised:
            await _lane(q, Told(q), parse=parse, deadline=deadline).drain_one()
        assert isinstance(raised.value.__cause__, asyncio.CancelledError) and q.names == ["j"]

    run_virtual(main())


# ── a stop ───────────────────────────────────────────────────────────────────────────


def test_a_stop_CANCELS_the_running_job_and_waits_for_it_before_the_lock_goes():
    async def main():
        lease, rows, log = Lease(), [], []
        qa, qb = Store(lease=lease, rows=rows, log=log), Store(lease=lease, rows=rows)
        await qa.push(name="running")
        await qa.push(name="next")
        a, b, alive, together = Told(qa), Told(qb), set(), []

        async def work(job):
            alive.add(job["name"])
            together.append(len(alive))
            try:
                if job["name"] == "running":
                    await asyncio.Event().wait()
            finally:
                await asyncio.sleep(3.0)                     # what it takes to unwind
                log.append(("unwound", job["name"]))
                alive.discard(job["name"])

        ta = asyncio.ensure_future(_lane(qa, a, work=work, deadline=_seconds(100.0)).run())
        await _until(lambda: alive)
        tb = asyncio.ensure_future(_lane(qb, b, work=work).run(lead_retry_s=0.001))
        await asyncio.sleep(1.0)
        assert await _stopped(ta) == pytest.approx(3.0)
        assert log[-3:] == [("unwound", "running"), ("remove", 1), ("release", None)]
        await _until(lambda: b.of("result"))
        assert together == [1, 1], "two jobs at once"
        assert a.heard == [], "the stop was taken for the job's failure"
        assert [h[1] for h in b.of("result")] == ["next"], "the stopped job was tried again"
        await _stopped(tb)

    run_virtual(main())


def test_a_job_that_IGNORES_the_stop_holds_it_for_the_grace_and_no_longer():
    async def main():
        q = Store()
        await q.push(name="deaf")
        told, tasks, let_go = Told(q), [], asyncio.Event()

        async def deaf(_job):
            tasks.append(asyncio.current_task())
            while not let_go.is_set():
                try:
                    await let_go.wait()
                except asyncio.CancelledError:
                    pass
            raise RuntimeError(QUOTED)

        lane = _lane(q, told, work=deaf, deadline=_seconds(100.0), grace_s=4.0)
        task = asyncio.ensure_future(lane.run())
        await _until(lambda: tasks)
        assert await _stopped(task) == pytest.approx(4.0)
        assert not tasks[0].done(), "the control: the job really is still running"
        assert q.names == [] and q._lease.holder is None and told.heard == []
        let_go.set()
        await asyncio.wait({tasks[0]})
        await _nothing_logged(tasks)

    run_virtual(main())


@pytest.mark.parametrize("ending, heard", [
    ("returns", ("result", "j", "saved", [])),
    ("raises", ("error", "j", "RuntimeError", [])),
])
def test_a_job_that_ENDS_BY_ITSELF_in_the_grace_is_told_and_the_stop_still_stops(ending, heard):
    async def main():
        q = Store(slow={"remove": 1.0})
        await q.push(name="j")
        told, started = Told(q), asyncio.Event()

        async def work(_job):
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await asyncio.sleep(1.0)
                if ending == "raises":
                    raise RuntimeError(QUOTED) from None
                return "saved"

        task = asyncio.ensure_future(_lane(q, told, work=work).run())
        await started.wait()
        await _stopped(task)
        assert told.heard == [heard] and q._lease.holder is None

    run_virtual(main())


@pytest.mark.parametrize("when", ["removing", "waiting to remove", "told twice"])
def test_a_stop_AFTER_the_job_ended_still_tells_the_host_once(when):
    async def main():
        q = Store(slow={"remove": 10.0} if when == "removing" else {},
                  breaks=lambda step: step == "remove" and when != "told twice")
        await q.push(name="j")
        told = Told(q)

        def on_result(job, result):
            told.on_result(job, result)
            if when != "told twice":
                raise LookupError("a hook that raises while the lane stops")

        task = asyncio.ensure_future(_lane(q, told, on_result=on_result).run(lead_retry_s=30.0))
        await asyncio.sleep(5.0)
        await _stopped(task)
        assert len(told.of("result")) == 1 and q._lease.holder is None
        assert q.names == ([] if when == "told twice" else ["j"]), "it is there to run again"

    run_virtual(main())


def test_a_stop_during_a_removal_that_FAILS_or_a_second_stop_still_ends_as_a_stop():
    async def main():
        for second in (False, True):
            q = Store(breaks=lambda step: step == "remove")
            await q.push(name="j")
            told, started = Told(q), asyncio.Event()

            async def work(_job):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    await asyncio.sleep(3.0)

            task = asyncio.ensure_future(_lane(q, told, work=work).run())
            await started.wait()
            task.cancel()
            if second:                             # somebody will not wait for the grace
                await asyncio.sleep(1.0)
                task.cancel()
            asked = now()
            await asyncio.wait({task})
            assert task.cancelled() and now() - asked == pytest.approx(0.0 if second else 3.0)
            assert ("remove", 1) in q.log and q.names == ["j"] and q._lease.holder is None
            assert told.heard == []

    run_virtual(main())


def test_a_stop_that_HANGS_in_the_queue_does_not_look_alive():
    async def main():
        q = Store(slow={"remove": 1000.0})
        await q.push(name="j")
        lane = _lane(q, Told(q), work=_forever, deadline=_seconds(5000.0), beat_s=1.0)
        task = asyncio.ensure_future(lane.run())
        await asyncio.sleep(10.5)
        assert q.log.count(("beat", "")) >= 10, "the control: it beats while the job runs"
        q.log.clear()
        assert await _stopped(task) == pytest.approx(1000.0)
        assert "beat" not in [step for step, _ in q.log]

    run_virtual(main())


def test_a_stop_while_the_DEADLINE_is_asked_waits_for_the_question_and_keeps_the_row():
    async def main():
        q = Store()
        await q.push(name="untried")
        asking, over = asyncio.Event(), []

        async def deadline(_job):
            asking.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(2.0)
                over.append(q.held)

        told = Told(q)
        lane = _lane(q, told, deadline=deadline)
        task = asyncio.ensure_future(lane.run())
        await asking.wait()
        assert await _stopped(task) == pytest.approx(2.0)
        assert over == [True], "the lock went while the question was still being asked"
        assert q.names == ["untried"] and told.heard == [] and lane.current is None

    run_virtual(main())


def test_a_stop_during_an_overrun_still_undoes_removes_and_releases():
    async def main():
        q = Store(slow={"remove": 1.0})
        await q.push(name="stuck")
        told = Told(q)
        task = asyncio.ensure_future(
            _lane(q, told, work=_forever, deadline=_seconds(2.0)).run())
        await asyncio.sleep(2.5)
        assert ("remove", 1) in q.log and q.held
        await _stopped(task)
        assert told.heard == [("timeout", "stuck", 2.0, ["stuck"])]
        assert q.names == [] and q._lease.holder is None

    run_virtual(main())


def test_a_stop_at_ANY_moment_loses_at_most_the_job_it_cut():
    """The same queue, stopped half a millisecond later each time, until nothing is left to stop.
    A row is accounted for when it is still queued or its job was told; the one exception is a
    job that was running and did not end by itself."""
    async def schedule(stop_at):
        ways = ("returns", "raises", "overruns", "cannot be parsed", "returns late")
        q = Store(slow=dict.fromkeys(PORTS, 0.001))
        for way in ways:
            await q.push(name=way)
        told, alive, cut = Told(q), set(), []

        def parse(row):
            if row["name"] == "cannot be parsed":
                raise ValueError(QUOTED)
            return dict(row)

        async def deadline(_job):
            await asyncio.sleep(0.001)
            return 0.004

        async def work(job):
            alive.add(job["name"])
            try:
                await asyncio.sleep(1.0 if job["name"] == "overruns" else 0.002)
                if job["name"] == "raises":
                    raise RuntimeError(QUOTED)
            except asyncio.CancelledError:
                cut.append(job["name"])
                await asyncio.sleep(0.001)
                raise
            finally:
                alive.discard(job["name"])

        lane = _lane(q, told, work=work, parse=parse, deadline=deadline, max_failures=2, beat_s=0.001)
        task = asyncio.ensure_future(lane.run(poll_s=0.002, lead_retry_s=0.003))
        await asyncio.sleep(stop_at)
        over = not q._rows
        await _stopped(task)
        await asyncio.sleep(0.01)
        heard = [h[1] for h in told.heard if h[0] != "retry"]
        assert q._lease.holder is None and lane.current is None and not alive
        assert len(heard) == len(set(heard)), "told twice"
        lost = set(ways) - set(q.names) - set(heard)
        assert len(lost) <= 1 and lost <= set(cut), f"lost {lost}, cut {cut}"
        assert asyncio.get_running_loop().errors == []
        return over, bool(lost)

    seen = []
    for step in range(200):
        seen.append(run_virtual(schedule(step * 0.0005)))
        if seen[-1][0]:
            break
    assert seen[-1][0] and len(seen) > 60, "the control: every moment of the queue was tried"
    assert any(lost for _, lost in seen), "the control: some stop did cut a job"


# ── a stop wins over whatever fails on the way out ───────────────────────────────────


def test_a_stop_during_an_overrun_whose_lock_is_NOT_given_back_is_still_a_stop():
    """The job overran, the lane is told to stop while the row is being removed, and the release
    raises: that error must not take the place of the stop, or the next job starts."""
    async def main():
        failing = {"left": 1}

        def breaks(step):
            if step == "release" and failing["left"]:
                failing["left"] -= 1
                return True
            return False

        q = Store(slow={"remove": 1.0}, breaks=breaks)
        await q.push(name="stuck")
        await q.push(name="next")
        told, ran = Told(q), []

        async def work(job):
            ran.append(job["name"])
            await asyncio.Event().wait()

        task = asyncio.ensure_future(
            _lane(q, told, work=work, deadline=_seconds(2.0)).run(lead_retry_s=30.0))
        await asyncio.sleep(2.5)
        assert ("remove", 1) in q.log and q.held, "the control: the overrun is being cleared"
        task.cancel()
        await asyncio.sleep(100.0)
        assert ran == ["stuck"], "a job started after the stop"
        assert task.cancelled() and now() == 102.5
        assert failing["left"] == 0, "the control: the release did fail"
        assert told.heard == [("timeout", "stuck", 2.0, ["stuck", "next"])]
        assert q.names == ["next"] and q._lease.holder is None

    run_virtual(main())


@pytest.mark.parametrize("ending", ["a stop", "a port", "a hook"])
def test_a_release_that_FAILS_on_the_way_out_does_not_change_how_the_run_ended(ending):
    async def main():
        def breaks(step):
            return step == "release" or step == "peek" and ending == "a port"

        q = Store(breaks=breaks)
        await q.push(name="j")
        told = Told(q)

        def on_result(job, result):
            told.on_result(job, result)
            if ending == "a hook":
                raise LookupError("the hook's own")

        lane = _lane(q, told, on_result=on_result, max_failures=1)
        task = asyncio.ensure_future(lane.run())
        await asyncio.sleep(1.0)
        if ending == "a stop":
            assert ("release", None) not in q.log, "the control: it is on the way out"
            await _stopped(task)
        elif ending == "a port":
            assert str(task.exception()) == f"peek: {QUOTED}", "the release took its place"
        else:
            assert isinstance(task.exception(), LookupError), "the release took its place"
        assert q.log[-1] == ("release", None), "the control: it was asked, and it failed"

    run_virtual(main())


@pytest.mark.parametrize("error", [LookupError, asyncio.CancelledError])
def test_the_lock_goes_whatever_the_LAST_hook_raises(error):
    """The stop finds a job whose row is being removed: its hook is told on the way out."""
    async def main():
        q = Store(slow={"remove": 1.0})
        await q.push(name="j")
        heard = []

        def on_result(job, _result):
            heard.append(job["name"])
            raise error

        task = asyncio.ensure_future(_lane(q, Told(q), on_result=on_result).run())
        await asyncio.sleep(0.5)
        assert ("remove", 1) in q.log and heard == [] and q.held
        await _stopped(task)
        assert heard == ["j"] and q._lease.holder is None, "a lane that ended still leads"

    run_virtual(main())


@pytest.mark.parametrize("ending", ["a port", "a hook", "a stop"])
def test_a_stop_that_CUTS_the_last_release_does_not_leave_the_lock_held(ending):
    """The run is ending already, and the stop finds it giving the lock back."""
    async def main():
        q = Store(slow={"release": 1.0}, breaks=lambda step: step == "peek" and ending == "a port")
        await q.push(name="j")

        def on_result(_job, _result):
            if ending == "a hook":
                raise LookupError("the hook's own")

        lane = _lane(q, Told(q), on_result=on_result, max_failures=1)
        task = asyncio.ensure_future(lane.run())
        await asyncio.sleep(0.5)
        if ending == "a stop":
            task.cancel()
            await asyncio.sleep(0.5)
        assert q.log[-1] == ("release", None) and q.held, "the control: it is being given back"
        assert await _stopped(task) == pytest.approx(1.0)
        assert q._lease.holder is None, "a lane that ended still leads"

    run_virtual(main())


@pytest.mark.parametrize("twice", [False, True], ids=["one stop", "two stops"])
@pytest.mark.parametrize("where", ["lead", "peek", "remove", "beat", "housekeeping", "on_timeout"])
def test_a_stop_CANCELS_the_call_at_work_and_waits_for_it_beyond_the_grace(where, twice):
    """A call that would take a quarter of an hour, and seven seconds to unwind: the lock goes
    after it, and ``grace_s`` (five) is not for it. A second stop does not wait."""
    async def main():
        ends = []

        async def hangs(step):
            if step == where and not ends:
                try:
                    await asyncio.sleep(900.0)
                    ends.append("it was let run")
                except asyncio.CancelledError:
                    ends.append("cancelled")
                    await asyncio.sleep(7.0)
                    ends.append("unwound")
                    raise

        class Hanging(Store):
            async def _call(self, step, what=None):
                await super()._call(step, what)
                await hangs(step)

            async def release(self):
                ends.append("release")
                await super().release()

        q = Hanging()
        await q.push(name="j")

        async def on_timeout(_job, _deadline_s):
            await hangs("on_timeout")

        async def housekeeping():
            await hangs("housekeeping")

        lane = _lane(q, Told(q), work=_forever if where == "on_timeout" else _finish,
                     deadline=_seconds(2.0), on_timeout=on_timeout, housekeeping=housekeeping)
        task = asyncio.ensure_future(lane.run(housekeeping_s=0.0))
        await asyncio.sleep(10.0)
        if twice:
            asyncio.get_running_loop().call_later(1.0, task.cancel)
        assert await _stopped(task) == (1.0 if twice else 7.0)
        wanted = ["cancelled", "release"] if twice else ["cancelled", "unwound", "release"]
        assert ends[:len(wanted)] == wanted and q._lease.holder is None

    run_virtual(main())


@pytest.mark.parametrize("hides", ["an error", "an answer"])
@pytest.mark.parametrize("where", [*PORTS, "housekeeping", "on_timeout"])
def test_a_stop_that_the_host_code_HIDES_is_still_a_stop(where, hides):
    """What the lane was waiting for meets the cancellation with an error of its own, or as if
    nothing had happened — ``asyncio.wait_for`` can do the second before Python 3.12."""
    async def main():
        reached = asyncio.Event()

        async def hide(step):
            if step != where or reached.is_set():
                return
            try:
                await asyncio.sleep(0)
                reached.set()
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                if hides == "an error":
                    raise ConnectionError(QUOTED) from None

        class Hiding(Store):
            async def _call(self, step, what=None):
                await super()._call(step, what)
                await hide(step)

        q = Hiding()
        for name in ("stuck", "next"):
            await q.push(name=name)
        ran = []

        async def work(job):
            ran.append((job["name"], stopped_at))
            await asyncio.Event().wait()

        async def on_timeout(_job, _deadline_s):
            await hide("on_timeout")

        async def housekeeping():
            await hide("housekeeping")

        stopped_at = None
        lane = _lane(q, Told(q), work=work, deadline=_seconds(2.0), on_timeout=on_timeout,
                     housekeeping=housekeeping, on_beat_error=lambda _exc: None)
        task = asyncio.ensure_future(lane.run(lead_retry_s=1.0, housekeeping_s=0.0))
        await reached.wait()
        stopped_at = now()
        task.cancel()
        await asyncio.sleep(100.0)
        assert task.cancelled(), "the stop was lost"
        assert [job for job, after in ran if after is not None] == [], "a job started after it"
        assert q._lease.holder is None
        q.log.clear()
        await asyncio.sleep(100.0)
        assert q.log == [], "something of the lane is still running"

    run_virtual(main())


def test_a_hook_that_RAISES_does_not_take_the_place_of_a_stop():
    async def main():
        for by_hand in (False, True):
            for hook in ("on_timeout", "on_result"):
                q = Store(slow={"remove": 1.0})
                await q.push(name="j")
                told = Told(q)

                async def on_timeout(job, deadline_s):
                    await told.on_timeout(job, deadline_s)
                    raise LookupError("the hook's own")

                def on_result(job, result):
                    told.on_result(job, result)
                    raise LookupError("the hook's own")

                lane = _lane(q, told, deadline=_seconds(2.0), on_timeout=on_timeout,
                             on_result=on_result, work=_forever if hook == "on_timeout" else _finish)
                assert await q.lead()
                started = now()
                task = asyncio.ensure_future(lane.drain_one() if by_hand else lane.run())
                await asyncio.sleep(2.5 if hook == "on_timeout" else 0.5)
                assert ("remove", 1) in q.log and told.heard == [], "the control: it is being removed"
                await _stopped(task)
                assert [h[0] for h in told.heard] == [hook.removeprefix("on_")], "told once"
                assert now() - started < 4.0

    run_virtual(main())


@pytest.mark.parametrize("where", [*PORTS, "housekeeping", "on_timeout"])
def test_a_call_that_ends_CANCELLED_by_itself_does_not_pass_for_a_stop(where):
    """Nobody stopped the lane. Ending as cancelled would tell a supervisor that somebody did."""
    async def main():
        def cancelled(step):
            if step == where:
                raise asyncio.CancelledError
            return False

        async def housekeeping():
            cancelled("housekeeping")

        q = Store(breaks=cancelled)
        await q.push(name="j")
        told, beats = Told(q), []

        async def on_timeout(job, deadline_s):
            await told.on_timeout(job, deadline_s)
            cancelled("on_timeout")

        lane = _lane(q, told, work=_forever if where == "on_timeout" else _finish, max_failures=2,
                     deadline=_seconds(2.0), on_timeout=on_timeout, housekeeping=housekeeping,
                     on_beat_error=lambda exc: beats.append(type(exc)))
        task = asyncio.ensure_future(lane.run(lead_retry_s=30.0, housekeeping_s=0.0))
        await asyncio.sleep(100.0)
        if where in ("beat", "release"):             # the first is told, the second is asked later
            assert not task.done() and q.names == []
            assert where == "release" or set(beats) == {asyncio.CancelledError}
            await _stopped(task)
            return
        assert task.done() and not task.cancelled(), "it ended as if it had been stopped"
        assert isinstance(task.exception(), RuntimeError)
        assert isinstance(task.exception().__cause__, asyncio.CancelledError)
        retried = [("retry", where, 0.0)] if where in PORTS else []
        assert told.of("retry") == retried and q._lease.holder is None

    run_virtual(main())


#: What the generator crosses. ``JOB`` is how the job that overruns takes its cancellation.
JOB = ("obeys", "unwinds", "deaf", "raises")
RELEASE = ("works", "fails once", "fails", "hides the stop")
REMOVE = ("works", "takes a while", "fails", "hides the stop")
ON_TIMEOUT = ("returns", "takes a while", "raises")
SECOND = (None, 1, 4)


async def _stop_at(turn, job_way, release, remove, on_timeout_way, second):
    """One schedule: a job that overruns, one that ends and one that waits, stopped as the loop's
    turn number ``turn`` starts and, with ``second``, again that many turns later. Returns ``None``
    when it was over by then, else whether the lane ended as stopped and the jobs that began after."""
    loop = asyncio.get_running_loop()
    ways = {"release": release, "remove": remove}
    calls = dict.fromkeys(ways, 0)

    class Failing(Store):
        async def _call(self, step, what=None):
            way = ways.get(step, "works")
            self.log.append((step, what))
            if step in calls:
                calls[step] += 1
            try:
                await asyncio.sleep(1.0 if way == "takes a while" else 0.001)
            except asyncio.CancelledError:
                if way == "hides the stop":
                    raise ConnectionError(QUOTED) from None
                raise
            if way == "fails" or way == "fails once" and calls[step] == 1:
                raise ConnectionError(QUOTED)

    q = Failing()
    for name in ("stuck", "ends", "last"):
        await q.push(name=name)
    told, began = Told(q), []

    async def work(job):
        began.append((loop.turn, job["name"]))
        if job["name"] != "stuck":
            return await asyncio.sleep(0.001)
        try:
            await asyncio.sleep(1000.0)
        except asyncio.CancelledError:
            if job_way == "raises":
                raise RuntimeError(QUOTED) from None
            if job_way == "deaf":
                await asyncio.sleep(3.0)
                return
            if job_way == "unwinds":
                await asyncio.sleep(0.5)
            raise

    async def on_timeout(job, deadline_s):
        if on_timeout_way == "takes a while":
            await asyncio.sleep(0.5)
        await told.on_timeout(job, deadline_s)
        if on_timeout_way == "raises":
            raise LookupError("the hook's own")

    lane = _lane(q, told, work=work, deadline=_seconds(0.01), on_timeout=on_timeout, grace_s=0.1)
    task = asyncio.ensure_future(lane.run(poll_s=0.002, lead_retry_s=0.003))
    draining, over = [], asyncio.Event()             # `over`: stopped, or ended before that

    def stop():
        if task.cancel():                            # False: it had ended by itself
            draining.extend(q.names)
        over.set()

    loop.at_turn(turn, stop)
    if second is not None:
        loop.at_turn(turn + second, task.cancel)
    task.add_done_callback(lambda _task: over.set())
    await over.wait()
    if not draining:
        return None
    await asyncio.wait({task}, timeout=2.0)          # the longest way out takes less
    ended = task.cancelled()
    late = [name for at, name in began if at > turn]
    task.cancel()
    await asyncio.sleep(5.0)                         # whatever it left behind ends in here
    assert loop.errors == [] and (not ended or lane.current is None)
    if ended and release == "works" and second is None:
        assert q._lease.holder is None
    return ended, late


def _stop_everywhere(*ways):
    """That schedule stopped at every turn until it is over: how many stops, how many of them were
    lost, and how many let a job start."""
    lost = started = 0
    for stops in itertools.count():
        seen = run_virtual(_stop_at(stops + 2, *ways))       # turn 1 is the one that sets it up
        if seen is None:
            return stops, lost, started
        ended, late = seen
        lost, started = lost + (not ended), started + bool(late)


@pytest.mark.parametrize("release", RELEASE)
def test_NO_job_starts_after_a_stop_whatever_fails_on_the_way_out(release):
    """Every turn of the loop, over what an overrun meets on the way out. A job whose task was
    handed to the loop before the stop is the running one; any other would be a new one.

    A slice of what is crossed above; all of it is sixty thousand stops, about a minute."""
    stops = 0
    seconds = SECOND[:2] if release == "fails once" else SECOND[:1]
    for ways in itertools.product(JOB[1:2], [release], REMOVE, ON_TIMEOUT, seconds):
        tried, lost, started = _stop_everywhere(*ways)
        assert (lost, started) == (0, 0), f"{ways}: of {tried} stops"
        stops += tried
    assert stops > 500, f"the control: only {stops} stops were tried"


# ── what the lane leaves behind ──────────────────────────────────────────────────────


async def _nothing_logged(tasks):
    """asyncio reports an exception nobody retrieved when its task is collected."""
    tasks.clear()
    await asyncio.sleep(1.0)
    gc.collect()
    errors = asyncio.get_running_loop().errors
    assert errors == [], f"asyncio logged {[str(e.get('exception')) for e in errors]}"


def test_an_ABANDONED_job_that_fails_later_logs_nothing():
    async def main():
        q = Store()
        await q.push(name="stuck")
        tasks = []

        async def fails_late(_job):
            tasks.append(asyncio.current_task())
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await asyncio.sleep(50.0)
                raise RuntimeError(QUOTED) from None

        assert await _lane(q, Told(q), work=fails_late, deadline=_seconds(1.0)).drain_one()
        await asyncio.wait({tasks[0]})
        assert isinstance(tasks[0]._exception, RuntimeError), "the control: it did fail"
        await _nothing_logged(tasks)

    run_virtual(main())


def test_CONTROL_the_loop_does_see_an_exception_that_nobody_retrieved():
    async def main():
        async def fails():
            raise RuntimeError(QUOTED)

        tasks = [asyncio.ensure_future(fails())]
        await asyncio.sleep(1.0)
        with pytest.raises(AssertionError, match=QUOTED):
            await _nothing_logged(tasks)

    run_virtual(main())


def test_a_label_or_a_beat_hook_that_RAISES_costs_the_job_nothing_and_logs_nothing():
    async def main():
        def no_name(_job):
            raise KeyError(QUOTED)

        async def work(_job):
            await asyncio.sleep(3.0)

        q = Store()
        await q.push(name="j")
        seen = []
        lane = _lane(q, Told(q), work=work, label=no_name, beat_s=1.0,
                     on_beat_error=lambda exc: seen.append(type(exc)))
        assert await lane.drain_one()
        assert seen == [KeyError]
        assert q.log.count(("beat", "")) >= 3, "a job with no name stopped the heart"

        def broken_hook(_exc):
            raise LookupError(QUOTED)

        q = Store(breaks=lambda step: step == "beat")
        await q.push(name="j")
        told = Told(q)
        assert await _lane(q, told, work=work, on_beat_error=broken_hook).drain_one()
        assert len(told.of("result")) == 1
        await _nothing_logged([])

    run_virtual(main())


@pytest.mark.parametrize("fails", ["the label", "the beat"])
def test_a_beat_hook_that_RAISES_does_not_stop_the_beats_of_a_running_job(fails):
    async def main():
        def label(_job):
            if fails == "the label":
                raise KeyError(QUOTED)
            return "j"

        def broken_hook(_exc):
            raise LookupError(QUOTED)

        async def work(_job):
            await asyncio.sleep(5.5)

        q = Store(breaks=lambda step: step == "beat" and fails == "the beat" and now() < 2.5)
        await q.push(name="j")
        told = Told(q)
        lane = _lane(q, told, work=work, label=label, beat_s=1.0, on_beat_error=broken_hook,
                     deadline=_seconds(9.0))
        assert await lane.drain_one()
        assert len(told.of("result")) == 1
        beats = [running for step, running in q.log if step == "beat"]
        assert beats == ["" if fails == "the label" else "j"] * 6, "the heart stopped in silence"
        assert (await q.status())["beat_age_s"] == pytest.approx(0.5)

    run_virtual(main())


# ── the numbers ──────────────────────────────────────────────────────────────────────


class Weight:
    """A number of the host's own."""

    def __float__(self):
        return 2.0


@pytest.mark.parametrize("answer", [Decimal("2"), Fraction(4, 2), 2, Weight()],
                         ids=["Decimal", "Fraction", "int", "__float__"])
def test_a_deadline_of_ANY_number_type_is_that_many_seconds(answer):
    async def main():
        for work, heard in ((_finish, ("result", "j", "done", [])), (_forever, ("timeout", "j", 2.0, []))):
            q = Store()
            await q.push(name="j")
            told, started = Told(q), now()
            assert await _lane(q, told, work=work, deadline=_seconds(answer)).drain_one()
            assert told.heard == [heard] and now() - started == (2.0 if work is _forever else 0.0)
        assert type(told.heard[0][2]) is float, "the hook was given something else"

    run_virtual(main())


@pytest.mark.parametrize("answer", [
    None, "2", b"2", "soon", object(), timedelta(seconds=2), True, False, float("nan"), float("inf"),
    float("-inf"), -1, -0.001, Decimal("NaN"), Decimal("sNaN"), Decimal("-1"), 10 ** 400,
], ids=["None", "text", "bytes", "words", "object", "timedelta", "True", "False", "nan", "inf", "-inf",
        "-1", "-0.001", "Decimal nan", "Decimal snan", "Decimal -1", "too large"])
def test_a_deadline_that_is_NOT_a_number_of_seconds_is_a_failed_question(answer):
    """The job is not started on it, and its row stays: nobody would be told that it went."""
    async def main():
        q = Store()
        await q.push(name="j")
        told, ran = Told(q), []

        async def work(job):
            ran.append(job["name"])

        lane = _lane(q, told, work=work, deadline=_seconds(answer))
        assert await q.lead()
        drain = asyncio.ensure_future(lane.drain_one())
        await asyncio.wait({drain}, timeout=60.0)
        assert drain.done() and isinstance(drain.exception(), (ValueError, TypeError, OverflowError))
        assert "soon" not in str(drain.exception()), "the answer was quoted"
        assert ran == [] and told.heard == [] and q.names == ["j"] and lane.current is None

        with pytest.raises((ValueError, TypeError, OverflowError)):
            await lane.run()
        assert ran == [] and told.heard == [] and q.names == ["j"] and q._lease.holder is None

    run_virtual(main())


def test_the_defaults_and_the_numbers_that_make_no_sense():
    q = InMemoryLaneQueue()
    parts = {"queue": q, "lock": q, "heartbeat": q, "work": _finish, "deadline": _seconds(1.0)}
    lane = LeaderLane(**parts)
    assert (lane.max_failures, lane.max_deadline_failures, lane.grace_s) == (5, None, 5.0)
    assert LeaderLane(**parts, max_failures=1, grace_s=0).grace_s == 0
    for bound in ("max_failures", "max_deadline_failures"):
        for bad in (0, -1, float("inf"), float("nan")):
            with pytest.raises(ValueError, match=f"^{bound}"):
                LeaderLane(**parts, **{bound: bad})
    for bad in (-1.0, float("inf"), float("nan")):
        with pytest.raises(ValueError, match="grace_s"):
            LeaderLane(**parts, grace_s=bad)
