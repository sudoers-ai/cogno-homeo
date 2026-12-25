"""
cogno_homeo.lane — a single-consumer lane: ONE leader in the deployment drains a
shared queue, one job at a time, each job under its OWN deadline.

Many processes may push jobs; exactly one drains them — whichever holds the lane's
**leadership lock**. It is resilience, not storage: the lane exists for work that
must never run twice AT ONCE because what it spends belongs to the whole deployment
(a model server, a provider's rate limit, a paid API), and it has to keep moving
when a process dies and when a process HANGS.

The kernel owns the loop and four guarantees; the host owns what a job is and does:

1. **One leader.** Only the holder of the :class:`LeadershipLock` drains.
   ``lead()`` takes the lock when nobody holds it and confirms it is still held when
   this holder already has it; a process that dies drops its lock with it, and the
   next one to ask takes over, continuing from the queue.
2. **One job at a time, in order.** The oldest runnable row first (the queue's own
   order), removed once it was TRIED — the job succeeded, raised, ended cancelled or
   timed out — and removed BEFORE the host is told, so a hook that pushes the job again
   is not refused by the row it came from. A job is tried once; a host that wants
   another try pushes it again.
3. **A visible heartbeat.** The leader beats on every loop and every ``beat_s``
   while a job runs, naming the job. A lane that stopped — a leader hung without
   dying, still holding its lock — shows as a STALE beat over waiting jobs
   (:func:`stalled`), never as silence.
4. **A deadline per job that gives the lane UP.** A job past its deadline is
   cancelled WITHOUT being awaited (a driver that ignores the cancel would otherwise
   hold the lane exactly as long as it hangs), its row is removed, the host's
   ``on_timeout`` runs, and the lock is RELEASED — also when ``on_timeout`` raises, and
   also when the queue takes longer than ``grace_s`` to remove the row. The lane then
   waits ``lead_retry_s`` before asking again, so another process can take over: a hung
   leader cannot retain leadership.

A failure of what the lane DEPENDS on is not a job's failure. When a port or ``deadline``
raises, no work was done and the row stays, however long it lasts: the lane tries again after
``lead_retry_s`` or :meth:`LeaderLane.run` ends with the error, and no job is lost to an outage.
Only a row that ``parse`` cannot make a job of is dropped, at the ``max_failures``-th time in a
row, and that is reported. :meth:`LeaderLane.run` has the numbers.

What the kernel does NOT know: what a row means, how long a job deserves, which
kinds may run now, what a timeout must undo, where the queue lives. Those are
callbacks and ports. Pure code with no I/O of its own: the durable queue, lock and
beat (say a table, a session advisory lock and a row) are the host's adapter behind
the three Protocols below — the way the breaker's shared ``StateStore`` is.

Operational events reach the host through callbacks (``on_error``, ``on_timeout``,
``on_retry``, ``on_beat_error``) — the ``MetricsSink`` convention of this kernel: this module's own
``logging`` is DEBUG only, with ONE exception. A dropped row is a WARNING, because dropping it is
the lane's decision and a host that left ``on_error`` alone would lose the row in silence.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import math
import os
import socket
import time
from dataclasses import dataclass
from functools import partial
from typing import (
    Any,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    TypeVar,
    runtime_checkable,
)

logger = logging.getLogger(__name__)

T = TypeVar("T")


# ── the ports ────────────────────────────────────────────────────────────────────────


@runtime_checkable
class LeadershipLock(Protocol):
    """The lane's leadership: ONE holder in the deployment at a time.

    ``lead()`` answers "am I the one that drains?": it TAKES the lock when nobody
    holds it and CONFIRMS it when this holder already does. A holder whose lock was
    lost behind its back (with the connection that held it, say) must answer
    ``False`` — or take it again — never a remembered ``True``. ``release()`` gives it
    up; releasing a lock this holder does not hold is a no-op."""

    async def lead(self) -> bool: ...

    async def release(self) -> None: ...


@runtime_checkable
class JobQueue(Protocol):
    """The consumer side of the lane's queue.

    A row is a ``Mapping`` that carries the queue's own ``id`` (and a ``kind`` when
    kinds are filtered). ``peek`` returns the OLDEST row whose kind is in ``kinds``
    (any kind when ``None``) without taking it; ``remove`` drops it once it ran, and
    removing a row that is already gone is a no-op.

    An ``id`` must name ONE row for good, never another one later (a sequence or a UUID does).
    A removal that failed is asked again, and it may have failed after the row was gone: under
    an id that was given again, the second one takes a job that nobody ran, in silence. The
    lane also counts failures by ``id``.

    Pushing is the producers' business and not part of this port."""

    async def peek(
        self, *, kinds: Optional[Collection[str]] = None
    ) -> Optional[Mapping[str, Any]]: ...

    async def remove(self, job_id: Any) -> None: ...


@runtime_checkable
class Heartbeat(Protocol):
    """Where the leader's beat is written: WHO leads and WHAT it runs (``""``
    between jobs). Readable by anyone — that is its whole purpose."""

    async def beat(self, *, leader: str, running: str = "") -> None: ...


def stalled(*, queued: Optional[int], beat_age_s: Optional[float], stale_after_s: float) -> bool:
    """A STALLED lane: jobs are waiting and the beat is missing or older than
    ``stale_after_s``. An empty queue is never stalled, however old its beat — nobody
    is waiting for anything."""
    return bool(queued) and (beat_age_s is None or float(beat_age_s) > stale_after_s)


def process_name() -> str:
    """``host:pid`` — who leads, as a beat names it: a machine and a process."""
    return f"{socket.gethostname()}:{os.getpid()}"


# ── the lane ─────────────────────────────────────────────────────────────────────────


class JobNotStarted(Exception):
    """What ``on_error`` receives for a row that was dropped because ``parse`` failed on it
    time after time. There is no job, so the hook's first argument is the RAW ROW.

    ``reason`` is a code, ``"parse_failed"``. The last exception of ``parse`` is
    ``__cause__``; this one's text carries its class and never its text, which somebody
    else wrote and may quote the row."""

    def __init__(self, reason: str, cause: BaseException) -> None:
        super().__init__(f"reason={reason} error={type(cause).__name__}")
        self.reason = reason
        self.__cause__ = cause


class _Failed(Exception):
    """Internal: ``step`` failed with ``cause`` and the lane may try it again. It never
    reaches a host, which is given the cause itself."""

    def __init__(self, step: str) -> None:
        super().__init__(step)
        self.step = step

    @property
    def cause(self) -> BaseException:
        return self.__cause__ or self


@dataclass(frozen=True)
class _Tried:
    """A row the lane is done with that may still be in the queue, and how to tell the host."""

    row_id: Any
    tell: Callable[[], None]


class _InARow:
    """How many times in a row the SAME thing failed. One counter for all of them, because a
    failure of one shows that whatever is asked before it answered."""

    def __init__(self) -> None:
        self.what: Any = None
        self.count = 0

    def add(self, what: Any) -> int:
        self.count = self.count + 1 if what == self.what else 1
        self.what = what
        return self.count

    def forget(self) -> None:
        self.count = 0


async def _calling(fn: Callable[..., Awaitable[T]], *args: Any) -> T:
    """``fn(*args)`` as a coroutine, so a callable that raises BEFORE it returns its
    awaitable fails like one that raises while it runs."""
    return await fn(*args)


def _failure(task: asyncio.Future[Any]) -> Optional[BaseException]:
    """What a finished task failed with, if it did. One that ended CANCELLED failed too:
    asking it for its ``exception()`` would raise that cancellation into the lane."""
    if task.cancelled():
        return asyncio.CancelledError()
    return task.exception()


def _spawn(coro: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    """``coro`` in a task whose failure is always looked at. The lane may be gone when the
    task fails, and asyncio logs an exception nobody retrieved WITH its text."""
    task = asyncio.ensure_future(coro)
    task.add_done_callback(_failure)
    return task


async def _ended(fn: Callable[..., Awaitable[T]], *args: Any) -> asyncio.Task[T]:
    """``fn(*args)`` run to its end in a task of its own, and that task, failed or not.

    The one thing raised from here is the stop of the lane. Awaited in the lane's own task,
    ``fn`` would be handed that stop first, and could turn it into an error of its own, or into
    an answer: the lane would never hear of it. At a stop the call is cancelled and waited for;
    a second one leaves it behind."""
    call = _spawn(_calling(fn, *args))
    try:
        await asyncio.wait({call})
    except asyncio.CancelledError:
        call.cancel()
        await asyncio.wait({call})
        raise
    return call


async def _asking(step: str, fn: Callable[..., Awaitable[T]], *args: Any) -> T:
    """A call to a port, whose failure is the ``step``'s and nobody's job."""
    call = await _ended(fn, *args)
    exc = _failure(call)
    if exc is not None:
        raise _Failed(step) from exc
    return call.result()


def _to_raise(exc: BaseException) -> BaseException:
    """What the host's code failed with, as the lane raises it. Out of the lane a
    ``CancelledError`` says that somebody stopped it, so one that nobody asked for goes out as
    the cause of another error."""
    if not isinstance(exc, asyncio.CancelledError):
        return exc
    failed = RuntimeError("a call of the lane ended cancelled, and nobody stopped the lane")
    failed.__cause__ = exc
    return failed


def _digest(row_id: Any) -> str:
    """Which row a log line is about, for whoever has the row: the start of the SHA-256 of its
    ``id`` as text."""
    return hashlib.sha256(str(row_id).encode("utf-8", "backslashreplace")).hexdigest()[:12]


def _as_is(row: Mapping[str, Any]) -> Any:
    return row


def _no_label(_job: Any) -> str:
    return ""


def _any_kind() -> Optional[Collection[str]]:
    return None


def _ignore_result(_job: Any, _result: Any) -> None:
    return None


def _debug_error(_job: Any, exc: BaseException) -> None:
    if isinstance(exc, JobNotStarted):
        logger.debug("event=lane_job_not_started reason=%s error=%s",
                     exc.reason, type(exc.__cause__).__name__)
    else:
        logger.debug("event=lane_job_failed error=%s", type(exc).__name__)


def _debug_retry(step: str, exc: BaseException) -> None:
    logger.debug("event=lane_retry step=%s error=%s", step, type(exc).__name__)


async def _nothing_to_undo(_job: Any, deadline_s: float) -> None:
    logger.debug("event=lane_job_timeout deadline_s=%.3f", deadline_s)


def _debug_beat_error(exc: BaseException) -> None:
    logger.debug("event=lane_beat_failed error=%s", type(exc).__name__)


class LeaderLane:
    """Drain a :class:`JobQueue` while holding a :class:`LeadershipLock`, beating on a
    :class:`Heartbeat` — the four guarantees are in the module docstring.

    One object may be all three ports (a durable adapter usually is: one table, one
    lock, one beat row), and :class:`InMemoryLaneQueue` is.

    * ``work(job)`` does ONE job; ``deadline(job)`` says how many seconds it may take,
      asked before it starts (the host knows what a job weighs; the kernel does not):
      a finite number, zero or more, of any numeric type. Any other answer (``None``, NaN,
      infinity, text) is a ``deadline`` that failed, as if it had raised.
      ``work`` is cancelled when it overruns, and when the lane is stopped.
    * ``parse(row)`` turns a queue row into the host's own job (the row itself by
      default) — every other callback receives that job.
    * ``label(job)`` names the running job on the beat.
    * ``kinds()`` says which kinds may run NOW (``None`` = any), asked before every
      peek: a budget that ran out holds some kinds back without dropping them.
    * ``on_result(job, result)`` / ``on_error(job, exc)`` receive a job that finished
      or failed — a job's own failure never stops the lane. A job that ended CANCELLED
      failed (``exc`` is a ``CancelledError``): only a cancellation of the lane itself
      stops the lane. A row that was dropped because ``parse`` failed on it
      ``max_failures`` times in a row is reported here too, as a :class:`JobNotStarted`.
      The row is out of the queue by then.
    * ``on_timeout(job, deadline_s)`` runs after an overrun job was cancelled and its row
      removed, and BEFORE the lock is released — the place to mark the job's work as
      interrupted.
    * ``on_retry(step, exc)`` receives what failed and will be tried again after
      ``lead_retry_s``: ``step`` is ``"lead"``, ``"peek"``, ``"parse"``, ``"deadline"``,
      ``"remove"`` or ``"release"``. Only :meth:`run` retries, so only it calls this.
      Raising from it ends :meth:`run`, as from any hook: the way to hand a dead
      connection to a supervisor at the first failure.
    * ``on_beat_error(exc)`` receives a beat that failed: a missed beat shows as a
      stale lane, never as a crash. While a job runs, what it raises is dropped and the
      beats go on; between jobs it ends :meth:`run`, as from any hook.
    * ``housekeeping()`` runs on the LEADER at most every ``housekeeping_s`` of
      ``clock``. It owns its errors: one that raises ends :meth:`run`, which releases
      the lock on its way out, so another process takes over.
    * ``max_failures`` is how many times IN A ROW the same thing may fail before the lane
      stops trying it (5): a row that ``parse`` cannot make a job of is dropped, a port that
      keeps raising ends :meth:`run`.
    * ``max_deadline_failures`` is the same number for ``deadline``, and it ends :meth:`run`
      too. By default (``None``) the first failure does. A row is never dropped for it: what
      ``deadline`` reads may be down, and an outage must not cost a job.
    * ``grace_s`` is how long the lane waits (5 s) for a job it cancelled at a stop, and
      for an overrun job's row to be removed, before it goes on without them.
    * ``name`` is who leads on the beat (``host:pid`` by default).

    Everything of the host's that is awaited — the ports and the async callbacks — runs in a task
    of its own, so nothing in it may depend on which task is the current one.

    ``exc`` in every hook, and the raw row a :class:`JobNotStarted` comes with, are text
    somebody else wrote: log the CLASS of the exception, never the row, ``str(exc)`` or
    ``exc_info``.
    """

    def __init__(
        self,
        *,
        queue: JobQueue,
        lock: LeadershipLock,
        heartbeat: Heartbeat,
        work: Callable[[Any], Awaitable[Any]],
        deadline: Callable[[Any], Awaitable[float]],
        parse: Callable[[Mapping[str, Any]], Any] = _as_is,
        label: Callable[[Any], str] = _no_label,
        kinds: Callable[[], Optional[Collection[str]]] = _any_kind,
        on_result: Callable[[Any, Any], None] = _ignore_result,
        on_error: Callable[[Any, BaseException], None] = _debug_error,
        on_timeout: Callable[[Any, float], Awaitable[None]] = _nothing_to_undo,
        on_retry: Callable[[str, BaseException], None] = _debug_retry,
        on_beat_error: Callable[[BaseException], None] = _debug_beat_error,
        housekeeping: Optional[Callable[[], Awaitable[Any]]] = None,
        beat_s: float = 10.0,
        max_failures: int = 5,
        max_deadline_failures: Optional[int] = None,
        grace_s: float = 5.0,
        name: Optional[str] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not 1 <= max_failures < math.inf:
            raise ValueError("max_failures must be a finite number, 1 or more")
        if max_deadline_failures is not None and not 1 <= max_deadline_failures < math.inf:
            raise ValueError("max_deadline_failures must be None or a finite number, 1 or more")
        if not 0 <= grace_s < math.inf:
            raise ValueError("grace_s must be a finite number of seconds, zero or more")
        self.queue = queue
        self.lock = lock
        self.heartbeat = heartbeat
        self._work = work
        self._deadline = deadline
        self._parse = parse
        self._label = label
        self._kinds = kinds
        self._on_result = on_result
        self._on_error = on_error
        self._on_timeout = on_timeout
        self._on_retry = on_retry
        self._on_beat_error = on_beat_error
        self._housekeeping = housekeeping
        self.beat_s = float(beat_s)
        self.max_failures = max_failures
        self.max_deadline_failures = max_deadline_failures
        self.grace_s = grace_s
        #: Who leads, as the beat names it — a machine and a process, nothing about a job.
        self.name = name if name is not None else process_name()
        self._clock = clock
        #: The job running right now, if any — for a log line, never a decision.
        self.current: Optional[Any] = None
        #: Set when the lane was given up — a job overran its deadline, or something the lane
        #: depends on failed; :meth:`run` clears it and waits ``lead_retry_s`` before asking
        #: for the lock again.
        self.released = False
        #: A row that was tried and whose removal has not succeeded yet.
        self._tried: Optional[_Tried] = None

    async def run(
        self, *, poll_s: float = 2.0, lead_retry_s: float = 30.0, housekeeping_s: float = 300.0
    ) -> None:
        """Drain forever — but only while THIS lane leads, and one job at a time.

        Every loop: after a give-up, wait ``lead_retry_s``; not leading → wait
        ``lead_retry_s`` and ask again; leading → beat, run the housekeeping when its
        period has passed, then drain one job or wait ``poll_s``. The period is counted
        from the origin of ``clock``, so under the default monotonic clock the first
        housekeeping runs at once — except in the first ``housekeeping_s`` of that
        clock (on Linux, of the machine's uptime).

        **When something the lane depends on fails** — the lock, the queue, ``kinds``,
        ``deadline`` or ``parse`` raises — the row stays: ``on_retry`` is told, the lock is
        released (another process may fare better) and the lane asks again after
        ``lead_retry_s``. How many times IN A ROW, and what the last one does:

        * the lock, the queue or ``kinds``: ``max_failures``, and :meth:`run` ends with that
          exception. The row stays;
        * ``deadline``: ``max_deadline_failures``, or once without it, and :meth:`run` ends with
          that exception. The row stays, at the FRONT: one whose deadline can never be told
          blocks the lane and ends every :meth:`run` the same way;
        * ``parse``: ``max_failures``, and the row is dropped, logged and reported to
          ``on_error``. The lane goes on to the next one.

        Something else that fails in between starts the count again.

        A removal that fails after a job ENDED is the one case that keeps the lock while it
        waits: until the row is gone nobody else may take it and run the job again. (After
        an overrun the lock goes regardless.) Should the row outlast that too, the host is
        told of the job as always and the job runs again under the next leader.

        **On the way out** — cancellation included — the running job is cancelled and
        waited for, up to ``grace_s``, and then the lock is handed back, so the next
        process neither finds that job still running nor waits for this one's connection
        to time out. What a stop loses is that ONE job: its row is removed and no hook is
        told, unless it ended by itself in the meantime. Every other row stays. A job that HAD
        ended may run again, if the stop cut the removal of its row; an ``on_timeout`` at work is
        cut too; and ``grace_s`` bounds none of the ports and hooks, so a stop may take longer.

        **A stop always wins.** Whatever a port or a hook raises or answers on the way out, no
        other job starts and :meth:`run` ends cancelled — and it ends so for no other reason but
        a cancellation or a synchronous hook that raises one: an awaited call that ended
        cancelled by itself is a failure like any other."""
        swept_at = 0.0
        failures = _InARow()
        try:
            while True:
                if self.released:
                    self.released = False
                    await asyncio.sleep(lead_retry_s)
                try:
                    if not await _asking("lead", self.lock.lead):
                        # Whoever leads now has the row this lane could not remove, if any.
                        self._report()
                        failures.forget()
                        await asyncio.sleep(lead_retry_s)
                        continue
                    await self.beat("")
                    if self._housekeeping is not None and self._clock() - swept_at >= housekeeping_s:
                        swept_at = self._clock()
                        exc = _failure(await _ended(self._housekeeping))
                        if exc is not None:
                            raise _to_raise(exc)
                    if not await self._pass(failures):
                        await asyncio.sleep(poll_s)
                    failures.forget()      # that row is gone, and its id may come back on another
                    continue
                except _Failed as broken:
                    failed = broken
                if failed.step == "deadline":
                    if failures.add("deadline") >= (self.max_deadline_failures or 1):
                        raise _to_raise(failed.cause)
                elif failed.step != "parse":         # `_unreadable` counts those, row by row
                    if failures.add("port") >= self.max_failures:
                        raise _to_raise(failed.cause)
                self._on_retry(failed.step, failed.cause)
                if self._tried is not None:
                    await asyncio.sleep(lead_retry_s)
                else:
                    await _ended(self.lock.release)      # should it fail, there is the next `lead`
                    self.released = True
        finally:
            # Ending already: neither a hook nor a store that fails changes how it ends. The hook
            # is synchronous, so a cancellation out of it is its own, and the lock still goes.
            with contextlib.suppress(Exception, asyncio.CancelledError):
                self._report()
            try:
                await _ended(self.lock.release)
            except asyncio.CancelledError:       # a stop cut it, and a lock still held is nobody's
                await _ended(self.lock.release)
                raise

    async def beat(self, running: str = "") -> None:
        """One beat, naming ``running`` (``""`` between jobs). A failure goes to
        ``on_beat_error`` and nowhere else: a missed beat is a stale lane, not a crash."""
        exc = _failure(await _ended(lambda: self.heartbeat.beat(leader=self.name, running=running)))
        if exc is not None:
            self._on_beat_error(exc)

    async def _beat_while(self, job: Any) -> None:
        try:
            running = self._label(job)
        except Exception as exc:  # noqa: BLE001 — a job with no name still beats
            running = ""
            with contextlib.suppress(Exception):
                self._on_beat_error(exc)
        while True:
            # Nobody waits for this task: a hook that raises would only end the beats, in silence.
            with contextlib.suppress(Exception):
                await self.beat(running)
            await asyncio.sleep(self.beat_s)

    async def drain_one(self) -> bool:
        """Try the oldest runnable row, if any, under its deadline. Returns whether there
        was one. Does NOT ask for the lock — :meth:`run` does; a caller that drains by
        hand is the one that decided it leads.

        It does not retry either: what ``parse``, ``deadline`` or a port raises comes out
        as it was raised, every time, and the row stays in the queue."""
        try:
            return await self._pass()
        except _Failed as exc:
            failed = exc
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):         # a stop, whatever the hook raises
                self._report()
            raise
        finally:
            self._report()
        raise _to_raise(failed.cause)

    async def _pass(self, failures: Optional[_InARow] = None) -> bool:
        """One row, or the removal the last pass could not do. ``failures`` is :meth:`run`'s
        count; without it a row that cannot be parsed is never dropped.

        The host's coroutines run in tasks of their own and are only ever WAITED for:
        ``asyncio.wait`` raises ``CancelledError`` when the lane is cancelled and never
        because the task it waits for was, which is what tells the two apart (on every
        supported Python; ``Task.cancelling`` is 3.11+)."""
        if self._tried is not None:
            await self._settle(self._tried)
            return True
        row = await _asking("peek", lambda: self.queue.peek(kinds=self._kinds()))
        if row is None:
            return False
        row_id = row["id"]
        try:
            job = self._parse(row)
        except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 — see _unreadable
            # ``parse`` is synchronous: a cancellation out of it is its own, not the lane's.
            broken: BaseException = exc
        else:
            self.current = job
            try:
                return await self._try(row_id, job)
            finally:
                self.current = None
        return await self._unreadable(row_id, row, broken, failures)

    async def _try(self, row_id: Any, job: Any) -> bool:
        asked = _spawn(self._seconds_for(job))
        try:
            await asyncio.wait({asked})
        except asyncio.CancelledError:
            # The LANE is stopping and this job was never tried: its row stays.
            await self._cut(asked)
            raise
        exc = _failure(asked)
        if exc is not None:
            raise _Failed("deadline") from exc
        deadline = asked.result()
        beat = _spawn(self._beat_while(job))
        work = _spawn(_calling(self._work, job))
        try:
            try:
                await asyncio.wait({work}, timeout=deadline)
            except BaseException:          # the lane is stopping, with this job running
                beat.cancel()
                await self._stop(row_id, job, work)
                raise
            if not work.done():
                await self._overrun(row_id, job, work, deadline, beat)
                return True
        finally:
            beat.cancel()
        await self._settle(_Tried(row_id, partial(self._tell, job, work)))
        return True

    async def _seconds_for(self, job: Any) -> float:
        """The job's deadline, as the event loop takes it. An answer that is not a number of
        seconds fails the QUESTION, before there is a job to lose to it."""
        answer = await self._deadline(job)
        if isinstance(answer, (bool, str, bytes, bytearray)):    # `float` would make a number of it
            raise TypeError(f"a deadline is a number of seconds, not a {type(answer).__name__}")
        seconds = float(answer)
        if not 0 <= seconds < math.inf:                          # NaN is not in there either
            raise ValueError("a deadline is a finite number of seconds, zero or more")
        return seconds

    async def _unreadable(
        self, row_id: Any, row: Mapping[str, Any], exc: BaseException, failures: Optional[_InARow],
    ) -> bool:
        """``parse`` failed. The row stays for another try, and only the ``max_failures``-th
        failure in a row drops it: left there for good, it would stand in front of every row
        behind it."""
        times = failures.add(("parse", row_id)) if failures is not None else 0
        if times < self.max_failures:
            raise _Failed("parse") from exc
        await self._settle(_Tried(row_id, partial(self._drop, row_id, row, exc, times)))
        return True

    def _drop(self, row_id: Any, row: Mapping[str, Any], exc: BaseException, times: int) -> None:
        logger.warning("event=lane_job_dropped job=%s failures=%d error=%s",
                       _digest(row_id), times, type(exc).__name__)
        self._on_error(row, JobNotStarted("parse_failed", exc))

    async def _settle(self, tried: _Tried) -> None:
        """Take a row the lane is done with OUT of the queue, and only then tell the host: a
        hook that pushes the job again under a UNIQUE key must not meet the old row."""
        self._tried = tried
        await _asking("remove", self.queue.remove, tried.row_id)
        self._report()

    def _report(self) -> None:
        """Tell the host about the row in hand, if there is one, exactly once."""
        tried, self._tried = self._tried, None
        if tried is not None:
            tried.tell()

    def _tell(self, job: Any, work: asyncio.Task[Any]) -> None:
        exc = _failure(work)
        if exc is not None:
            self._on_error(job, exc)
        else:
            self._on_result(job, work.result())

    async def _cut(self, task: asyncio.Task[Any]) -> None:
        """Cancel ``task`` and give it ``grace_s`` to unwind; one that ignores the cancel is
        left behind rather than waited for."""
        task.cancel()
        await asyncio.wait({task}, timeout=self.grace_s)

    async def _stop(self, row_id: Any, job: Any, work: asyncio.Task[Any]) -> None:
        """The lane ends with this job running: end the job first, so whoever leads next does
        not run beside it, then take its row out. One that ended by itself is still told."""
        try:
            await self._cut(work)
        finally:
            if work.done() and not work.cancelled():
                self._tried = _Tried(row_id, partial(self._tell, job, work))
            await _ended(self.queue.remove, row_id)

    async def _overrun(
        self, row_id: Any, job: Any, work: asyncio.Task[Any], deadline: float,
        beat: asyncio.Task[None],
    ) -> None:
        """HUNG: cancel without awaiting — a driver that ignores the cancel would hold the
        lane exactly as long as it hangs — take the row out, let the host undo, and give the
        lane UP whatever became of the other two.

        The row goes BEFORE the lock, or the next leader would run this very job beside the
        one that may still be alive. But a queue that hangs may not hold the lane either:
        after ``grace_s`` the lock goes, and the removal is waited for without it.

        What fails in here is raised at the end. Raised from inside a ``finally`` it would take
        the place of a stop that is on its way out, and the lane would go on to the next job."""
        work.cancel()
        removal = _spawn(_calling(self.queue.remove, row_id))
        try:
            try:
                await asyncio.wait({removal}, timeout=self.grace_s)
            finally:
                try:
                    undone = await _ended(self._on_timeout, job, deadline)
                finally:
                    self.released = True
                    given_up = await _ended(self.lock.release)
        finally:
            beat.cancel()                  # it no longer leads, so it no longer beats
            await asyncio.wait({removal})
        exc = _failure(undone)
        if exc is not None:
            raise _to_raise(exc)
        for step, call in (("release", given_up), ("remove", removal)):
            exc = _failure(call)
            if exc is not None:
                raise _Failed(step) from exc


# ── the in-process double ────────────────────────────────────────────────────────────


class Lease:
    """The in-memory leadership slot: ONE holder at a time, shared by every handle
    built over it — two handles over one lease model two processes of a deployment."""

    def __init__(self) -> None:
        self.holder: Optional[object] = None


class InMemoryLaneQueue:
    """The lane's in-process double: a :class:`JobQueue`, a :class:`LeadershipLock`
    (over a :class:`Lease`) and a :class:`Heartbeat` in one object. Handles built over
    one ``lease`` and one ``rows`` list compete for the lane like processes do.

    ``push(**fields)`` appends a row under the next ``id``, one more than
    the highest in ``rows``. That gives an id again once its row is gone, which is harmless
    in here, where no removal fails halfway; a durable queue must not (see
    :class:`JobQueue`). When ``unique`` names fields, a push whose values for them match a
    WAITING row is refused (``False``) — the idempotency a durable queue gets from a UNIQUE
    constraint, so a push that races itself is one job; once that row is removed the same
    values are a new job.
    ``status()`` is ``{leader, beat_age_s, running, queued}`` by ``clock``."""

    def __init__(
        self,
        *,
        lease: Optional[Lease] = None,
        rows: Optional[list[dict[str, Any]]] = None,
        beat: Optional[dict[str, Any]] = None,
        unique: Sequence[str] = (),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._lease = lease if lease is not None else Lease()
        self._rows: list[dict[str, Any]] = rows if rows is not None else []
        self._beat: dict[str, Any] = beat if beat is not None else {}
        self._unique = tuple(unique)
        self.clock = clock

    async def push(self, **fields: Any) -> bool:
        if self._unique:
            key = tuple(fields.get(k) for k in self._unique)
            if any(tuple(r.get(k) for k in self._unique) == key for r in self._rows):
                return False
        next_id = max((r["id"] for r in self._rows), default=0) + 1
        self._rows.append({**fields, "id": next_id})
        return True

    async def peek(
        self, *, kinds: Optional[Collection[str]] = None
    ) -> Optional[dict[str, Any]]:
        for r in self._rows:
            if kinds is None or r.get("kind") in kinds:
                return dict(r)
        return None

    async def remove(self, job_id: Any) -> None:
        self._rows[:] = [r for r in self._rows if r["id"] != int(job_id)]

    async def size(self) -> int:
        return len(self._rows)

    async def lead(self) -> bool:
        if self._lease.holder is None:
            self._lease.holder = self
        return self._lease.holder is self

    async def release(self) -> None:
        if self._lease.holder is self:
            self._lease.holder = None

    async def beat(self, *, leader: str, running: str = "") -> None:
        self._beat.update(leader=leader, at=self.clock(), running=running or "")

    async def status(self) -> dict[str, Any]:
        at = self._beat.get("at")
        return {
            "leader": self._beat.get("leader", ""),
            "beat_age_s": (self.clock() - at) if at is not None else None,
            "running": self._beat.get("running", ""),
            "queued": len(self._rows),
        }
