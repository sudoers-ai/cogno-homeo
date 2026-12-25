# Changelog

## Unreleased — an outage loses no job, a stop leaves none running, and asking the breaker is free

### Changed for a caller

- **`CircuitBreaker.is_open` only reads.** It used to move a key past its cooldown to half-open.
  The new `admit` does that, and is what `resilient_call` asks. Code that gates its own calls with
  `is_open` still works as it did — past the cooldown it lets everybody through — but must move to
  `admit` to get the single trial. A subclass that overrode `is_open` to steer `resilient_call`
  overrides `admit`.
- **A `resilient_call` inside another over the same breaker and key no longer recovers.** The outer
  call holds the one trial the inner one asks for. The host guide forbids it and shows the shapes
  that work.
- **`LeaderLane`: the row leaves the queue before the host is told**, for a result, a failure and an
  overrun. It used to leave after, so a hook that pushed the job again under a UNIQUE key was
  refused by the very row it came from, and the job was gone. A process that dies inside a hook
  therefore no longer finds the row there afterwards.
- **`LeaderLane.run` survives an outage.** An exception from the lock, the queue, `kinds`,
  `deadline` or `parse` used to end it at once. It now releases the lock and tries again after
  `lead_retry_s`. At the fifth failure in a row (`max_failures`) the first three end it with their
  own exception; the last two cost the row, as below. A supervisor that restarts the lane hears
  later; one that wants to hear at once raises from the new `on_retry`. A removal that failed is
  asked again, so `JobQueue.remove` must accept a row that is already gone.
- **`LeaderLane`: a stop may take up to `grace_s` (5 s) longer**, the time given to the running job
  to unwind.

### Fixed

- **`LeaderLane`: a row that can never start no longer blocks the queue.** One on which `parse` or
  `deadline` raised stayed the oldest at every pass, so nothing behind it ran. At its fifth failure
  in a row it is removed and reported to `on_error` as the new `JobNotStarted` (`reason` is
  `parse_failed` or `deadline_failed`, the original exception is `__cause__`; when `parse` failed the
  hook gets the raw row instead of a job). Until then the row stays: an outage is not a bad row. An
  outage of something only `deadline` reads that outlasts all five tries does cost the row in front.
- **`LeaderLane`: an overrun job's row is removed before the lock is released**, not after, so the
  next leader cannot start the same job beside one that may still be alive. A queue that hangs holds
  the lock for `grace_s` at most.
- **`LeaderLane`: a stop cancels the running job** and waits for it before the lock goes. It used to
  leave the job running, beside whatever the next leader started. The host guide lists what a stop
  can lose.
- **`LeaderLane`: a job that ends cancelled is that job's failure.** It used to end the whole lane.
  It now reaches `on_error` as a `CancelledError`, and only a cancellation of the lane ends the lane.
- **`LeaderLane`: a finished job whose row could not be removed is not run again** by a lane that
  keeps the lock; only the removal is retried.
- **`LeaderLane`: what an abandoned task raises later is not logged by asyncio**, whose line carries
  the exception's text. A `label` that raises goes to `on_beat_error` and the beats go on.
- **`CircuitBreaker`: half-open lets exactly one trial through at a time.** Every caller used to
  pass. The others are now refused until the trial reports; a success closes, a failure reopens for
  a whole new cooldown. A trial that is cancelled, or whose caller's own code raises, hands its place
  to the next caller at once.
- **`CircuitBreaker`: a clock that goes back no longer extends a refusal.**
- The DEBUG line of a failed attempt names the exception's class, no longer its text.

### Added

- `CircuitBreaker.admit(key)` and `CircuitBreaker.withdraw(key)` — the second for an admitted call
  that will never report.
- `CircuitBreaker(trial_timeout_s=...)`: how long a trial that never reports keeps the others out,
  `cooldown_s` by default. It must exceed the wrapped call's own timeout. `attempt_timeout_s=...` tells
  the breaker that timeout: the default becomes at least twice as long, and a `trial_timeout_s` that
  does not exceed it is refused. `BreakerState` keeps its three fields; in half-open `opened_at` is
  when the trial started, or `None` when nobody is trying.
- `LeaderLane(on_retry=..., max_failures=5, grace_s=5.0)`.
- `JobNotStarted`, exported at the top level.

## Unreleased — a liveness notebook for background loops moves here from the reference host (2026-12-10)

### Added

- **`cogno_homeo.loop_beats`** — `LoopBeats`: a process-local notebook that records when each
  background loop last finished a tick well and classifies it, over a closed alphabet, as `ok`,
  `failing` (three raised ticks in a row), `silent` (no good tick for three of the loop's own
  intervals, never under a floor), `died` (the task ended on its own) or `insufficient` (no data
  yet — never called `ok`, never called bad). The fact a naive health check cannot state. Pure
  code, zero I/O, with an injected clock (monotonic by default), so a missing measurement is
  `insufficient`, never a false `ok`.
- `BEATS` — the process's singleton notebook — plus the `tick()` context-manager and `reporter()`
  callback seams a loop reports through, `snapshot()`/`states()` for a health endpoint, and the
  state constants (`OK`, `FAILING`, `SILENT`, `DIED`, `INSUFFICIENT`, `BAD`, `STATES`) and
  thresholds (`FAILURES_BEFORE_FAILING`, `SILENT_FACTOR`, `SILENT_FLOOR_S`).
- Moved, not rewritten: the loop-liveness notebook of the reference host, with the host specifics
  taken out (which loops exist, the health endpoint's wiring) and the behaviour unchanged.

## 0.1.2 — 2026-11-06 — release to PyPI of the changes below

Publishes every «Unreleased» entry below, merged since 0.1.1. No change of its own.

## Unreleased — the single-consumer lane moves here from the reference host (2026-09-24)

### Added

- **`cogno_homeo.lane`** — `LeaderLane`: ONE leader in the deployment drains a shared queue, one
  job at a time, each under its own deadline. Any process may push; exactly one drains — whichever
  holds the lane's leadership lock. Four guarantees, each pinned by a test in
  `tests/unit/test_lane.py`: one leader; one job at a time, oldest first, removed once it ran; a
  heartbeat naming the leader and the running job, with `stalled(...)` as the health predicate (jobs
  waiting under a missing or stale beat — a leader hung without dying); and a deadline per job that
  gives the lane UP — the overrun job is cancelled without being awaited, the host's `on_timeout`
  runs, the lock is released (also when `on_timeout` raises) and the lane waits `lead_retry_s`
  before asking again, so a hung leader cannot keep the lane.
- Three ports — `LeadershipLock` (`lead`/`release`), `JobQueue` (`peek`/`remove`), `Heartbeat`
  (`beat`) — so the durable adapter (a table, a session advisory lock, a beat row) stays the
  host's, like the breaker's `StateStore`. The kernel is still pure code with zero dependencies.
- `Lease` + `InMemoryLaneQueue` — the in-process double (all three ports in one object; handles
  over one lease and one row list compete like processes; `unique=` is the UNIQUE key that makes a
  repeated push of a waiting job one job).
- Moved, not rewritten: the loop, the drain and the heartbeat are the reference host's document
  ingestion lane with the business taken out (what a job is, its deadline's value, what a timeout
  undoes, the log lines) and handed back as callbacks. The one deliberate difference: the release
  after a timeout now also happens when `on_timeout` raises (the host's own undo never raises, so
  nothing it does changes).

## 0.1.1 — 2026-07-31

- No functional changes. First release published via the tag-driven trusted-publishing
  workflow (GitHub Actions OIDC) — validates the token-less release pipeline end to end.

## 0.1.0 — 2026-07-25

First public release on PyPI.

- Domain-agnostic resilience kernel: circuit breaker, retry/backoff, and a
  metrics seam behind a signature-agnostic fallback executor (`resilient_call`).
- Pure code, zero dependencies, zero I/O — the caller owns every actual call.
- Foundation for the fallback chains in `cogno-synapse` (text) and
  `cogno-vox` (audio).
