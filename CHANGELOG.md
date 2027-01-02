# Changelog

## 0.1.3 — 2027-01-01 — the first version with the common vocabulary

Gives a number to the «Unreleased» entries below, merged since 0.1.2, so that a package that reads
`cogno_homeo.vocabulary` can ask for it: `cogno-homeo>=0.1.3,<0.2`. No change of its own. It is installed from
git, and is not on PyPI yet.

## Unreleased — the common vocabulary: words that several libraries read and none of them owns

### Added

- **`cogno_homeo.vocabulary`**, a subpackage of small tables and functions over the standard library alone.
  `import cogno_homeo` does not load it, and nothing that existed changes.
  - `text.fold`, `language.language_family`, `switches.{ON, OFF, read_switch}`, `figures.{finite, is_finite}`
    and `failures.http_status`. None of them raises, whatever it is given.
  - `dates`: `WEEKDAY_NAMES`, `MONTH_NAMES`, `WEEKDAYS`, `MONTHS`, `MONTHS_AFTER_DE` and `WEEKDAY_CODES`.
  - `counting.NUMBER_WORDS`: 0 to 59 in Portuguese, English and Spanish.
  - `names`: the groups of particles and articles, and `TITLES`, with what each title says and its gender.
  - `courtesy`: the groups of greetings, times of day, thanks, goodbyes, agreement and praise.
- A reader takes groups and adds its own words, `GROUP_A | GROUP_B | frozenset({...})`; the host guide, §7,
  says how. There is no list per subject, because two readers seldom want the same words.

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
  own exception, and `parse` costs the row, as below. A failure of `deadline` still ends it at the
  first, with the row in the queue, unless the caller sets the new `max_deadline_failures`. A
  supervisor that restarts the lane hears later; one that wants to hear at once raises from the new
  `on_retry`. A removal that failed is asked again, so `JobQueue.remove` must accept a row that is
  already gone.
- **`LeaderLane`: `deadline` must answer a finite number of seconds, zero or more.** `None` and an
  infinity used to mean no deadline, and a negative number or a bool passed for one. Each is now a
  `deadline` that failed, like NaN and text.
- **`LeaderLane`: the ports and the async callbacks run in tasks of their own**, not in the lane's.
  An adapter must not tie anything to the current task, and a context variable that `deadline` sets no
  longer reaches `work`: put what `work` needs in the job. A port or callback whose call ends cancelled when nobody
  stopped the lane has failed; where that ends `run`, it is the cause of a `RuntimeError`.
- **`JobQueue`: an `id` must name one row for good.** A removal whose answer was lost is asked again, and
  would take a newer row under the same `id` with it. A sequence or a UUID will do.
- **`LeaderLane`: a stop may take up to `grace_s` (5 s) longer**, the time given to the running job
  to unwind.

### Fixed

- **`LeaderLane`: a row that `parse` can never read no longer blocks the queue.** It stayed the
  oldest at every pass, so nothing behind it ran. At its fifth failure in a row it is removed, logged
  as a WARNING (`event=lane_job_dropped`: the error's class, the count and a digest of the row's `id`)
  and reported to `on_error` as the new `JobNotStarted`, with the raw row instead of a job and the
  original exception as `__cause__`. Until then the row stays: an outage is not a bad row. A row whose
  `deadline` always fails is not dropped, and does block the queue; the host guide has the way out.
- **`LeaderLane`: a stop is never lost.** One that arrived while the lane cleared up after an overrun
  was replaced by whatever the release of the lock or `on_timeout` raised, and one that a port hid (it
  answered the cancellation with an error of its own, or carried on) was not heard. Now no job starts
  after a stop and `run` ends cancelled, whatever fails on the way out. A stop that cuts the last release
  of the lock has it asked once more, so a lane that ended does not go on holding it.
- **`LeaderLane`: a deadline that is not a `float` no longer costs the job.** A `Decimal` broke the wait
  for a job already running: its row was removed and no hook was told.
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
  the exception's text.
- **`LeaderLane`: a running job's beats no longer end in silence** when `label` or `on_beat_error` raises.
  What `label` raises goes to `on_beat_error`; what that hook raises during a job is dropped.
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
- `LeaderLane(on_retry=..., max_failures=5, max_deadline_failures=None, grace_s=5.0)`.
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
