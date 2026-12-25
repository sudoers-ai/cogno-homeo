# Changelog

## Unreleased — a broken row or a cancelled job no longer stops the lane, and half-open is one trial

### Fixed

- **`LeaderLane`: a row on which `parse` or `deadline` raises leaves the queue.** It used to stay
  there, the oldest row at every pass, and end the lane each time, so nothing behind it ran. It is
  now tried once like any other: reported to `on_error` and removed, and the lane goes on. The hook
  receives the new `JobNotStarted` (`reason` is `parse_failed` or `deadline_failed`, the original
  exception is `__cause__`) and, when `parse` failed, the raw row instead of a job. Nothing keeps
  the row, so a `deadline` that reads a store should absorb a passing outage itself. A `work` that
  raises before returning its awaitable is a job that raised, for the same reason.
- **`LeaderLane`: a job that ends cancelled is that job's failure.** It used to end the whole lane.
  It now reaches `on_error` as a `CancelledError`, and only a cancellation of the lane itself ends
  the lane. One that arrives while a job's `deadline` is being asked leaves the untried row in the
  queue. To tell the two apart, `deadline` now runs in a task of its own, as `work` already did.
- **`CircuitBreaker`: half-open lets exactly one trial through.** Every caller used to pass. The
  others are now refused until the trial reports; a success closes, a failure reopens for a whole
  new cooldown. `is_open` is the gate that hands the trial out: to look without taking it, read
  `store.get(key).status`.
- The DEBUG line of a failed attempt names the exception's class, no longer its text.

### Added

- `CircuitBreaker(trial_timeout_s=...)`, `cooldown_s` by default: how long a trial that never
  reports (cancelled, timed out) keeps the others out before the next caller takes its place.
  `BreakerState` keeps its three fields, so a store written for it works unchanged; in half-open
  `opened_at` is when the trial started.
- `JobNotStarted`, exported at the top level.
- `tests/unit/test_no_exception_text_in_logs.py`: no log line and no raised message of the package
  carries the text of an exception.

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
