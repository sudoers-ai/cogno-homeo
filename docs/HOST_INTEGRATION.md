# Host Integration Guide

How to wire `cogno-homeo` into a real application. The kernel **orchestrates**
calls (circuit breaker + retry/backoff + a metrics seam); it never makes one and
holds no I/O. This is the human-facing companion to `examples/host_min.py`.

> TL;DR — you hand `resilient_call` an ordered list of candidates and a one-line
> `attempt` closure; you optionally inject a `CircuitBreaker`, a `RetryPolicy`,
> and a `MetricsSink`. With none of those it degrades to "try each once, fail
> over" — so adopting it changes nothing until you opt in.

---

## 1. The boundary

| Concern | Owner |
| --- | --- |
| Breaker state machine, retry/backoff math, the fallover loop | **kernel** |
| The actual call (HTTP/SDK/DB) wrapped by `attempt` | **host** |
| The breaker **key** (what counts as "the same provider") | **host** |
| Where breaker state lives (in-process vs shared) via `StateStore` | **host** |
| Telemetry destination via `MetricsSink` | **host** |
| Token/cost accounting | **host** (NOT here — the result is opaque to the kernel) |
| The single-consumer lane's loop: one leader, one job at a time, heartbeat, per-job deadline that gives the lane up | **kernel** (`LeaderLane`) |
| What a job IS, how long it may take, what a timeout must undo, where the queue/lock/beat live | **host** (callbacks + the three lane ports) |
| The loop-liveness notebook: record each background loop's last good tick and classify it `ok`/`failing`/`silent`/`died`/`insufficient` (`BEATS.tick(...)` / `.reporter(...)`, read via `.snapshot()`) | **kernel** (`LoopBeats`) |
| Which loops exist, their intervals, and exposing the states on a health endpoint / incident monitor | **host** |

---

## 2. `resilient_call`

```python
from cogno_homeo import resilient_call, CircuitBreaker, RetryPolicy

result = await resilient_call(
    candidates,                       # ordered, already filtered for capability
    lambda c: c.do_work(args),        # ONE try against ONE candidate
    key=lambda c: c.name,             # breaker/metrics key (default: c.model / class name)
    is_success=lambda r: bool(r),     # optional: reject an exceptionless-but-empty result
    breaker=CircuitBreaker(),         # optional
    policy=RetryPolicy(max_retries=2),# optional
    metrics=my_sink,                  # optional
)
```

- **First acceptable result wins.** If all candidates fail, the **last exception
  propagates** (you keep the original error type). If nothing was eligible —
  empty list, or every candidate's breaker is open — it raises
  `NoCandidateAvailable`.
- `is_success` lets you treat a returned-but-useless value as a failure (e.g. an
  empty transcription) so the chain fails over instead of returning junk.
- The loop is **signature-agnostic**: text (`b.generate(...)`), audio
  (`t.transcribe(...)`), anything — the per-signature bit is your lambda.

---

## 3. The circuit breaker key (multi-tenant)

The key is an **opaque string you compose** — the kernel never interprets it
(like a `scope`). Pick it by *what the failure is scoped to*:

| Failure | Scope | Key |
| --- | --- | --- |
| Provider outage (5xx/timeout) on a **shared** key | global | `openai:global` |
| Rate-limit / 401 on a **tenant's own** key (BYOK) | per-tenant | `openai:byok:{tenant}` |

Keying BYOK per-tenant prevents one customer's bad key from tripping the breaker
for everyone (noisy-neighbor). For finer control one call can answer to two keys — a
global one for infra outages and a per-credential one for auth/quota — with
`record_failure` routed by the error class; the shape is at the end of this section.

**Half-open is one trial at a time.** Once `cooldown_s` passed, the next caller admitted is the
trial and every other one is refused until it reports: a success closes the breaker, a failure
reopens it for a whole new cooldown.

**Asking is not being admitted.** `is_open(key)` only reads: a status page may poll it as often as
it likes. `admit(key)` lets one call through and is the only way to become the trial.
`resilient_call` does it for you, once per candidate; a host that drives the breaker by hand gates
with `admit`, and a caller that got `True` owes the breaker an ending:

| How the call ended | Call |
| --- | --- |
| it worked | `record_success(key)` |
| it failed, and the failure is the key's | `record_failure(key)` |
| it will never say (the caller was cancelled, its own code raised) | `withdraw(key)` — the next caller may be the trial at once |

A trial that does none of them — its process died, over a shared store — is given up after
`trial_timeout_s`, and the next caller becomes the trial.

**"One at a time" holds for calls that end before the next trial starts.** The breaker keeps its state by
key and cannot tell one call from another. A call let through while the key was still closed, or a trial
given up after `trial_timeout_s`, may still be running when another call becomes the trial. If the old one is
then cancelled, its `withdraw` (`resilient_call` makes it) frees the place of the new one, and the next
caller becomes a second trial beside it: one extra call for each old call that is cancelled. If the old one
reports instead, that report decides for the key: a success closes it, a failure reopens it. Neither
happens when a whole call, its retries and their backoff included, ends within both `cooldown_s` and
`trial_timeout_s`.

**`trial_timeout_s` must exceed the wrapped call's own timeout.** Otherwise a slow trial is taken
for lost while it still runs, and a second one starts beside it. It is `cooldown_s` by default,
which is too short for a call that may take longer. Tell the breaker the timeout of ONE attempt and
the default is right by itself: `CircuitBreaker(attempt_timeout_s=60.0)` waits for twice that (or for
`cooldown_s`, if that is longer), and refuses a `trial_timeout_s` that does not exceed it.

**Never put one call inside another over the SAME breaker and key.** The outer call holds the trial
the inner one asks for: the inner one is refused, the outer one counts that as a failure, and the
key never closes again. One admission per real call — the breaker goes on the innermost loop only:

```python
# WRONG: two admissions for one call
await resilient_call(chain, lambda c: resilient_call([c], do_call, breaker=b), breaker=b)

# RIGHT: only the call that reaches the provider is gated (or make it one flat chain)
await resilient_call(chain, lambda c: resilient_call([c], do_call, breaker=b))
```

For two keys on one call, admit both, and hand back the first if the second refuses:

```python
if not breaker.admit(shared):
    raise ProviderDown
try:
    if not breaker.admit(own):
        raise CredentialRefused
    try:
        result = await do_call()
    except AuthError:
        breaker.record_success(shared)     # the provider answered
        breaker.record_failure(own)
        raise
    except Exception:
        breaker.record_failure(shared)     # says nothing about the credential
        raise
    else:
        breaker.record_success(shared)
        breaker.record_success(own)
        return result
    finally:
        breaker.withdraw(own)              # a no-op once the key has reported
finally:
    breaker.withdraw(shared)
```

---

## 4. Distributed breaker state (`StateStore`)

By default the breaker keeps state **in-process** (`InMemoryStateStore`) — each
worker rediscovers an outage on its own. To share provider health across workers,
implement the `StateStore` port over your store and inject it; the kernel stays
pure:

```python
class RedisStateStore:                      # satisfies StateStore (structural)
    def get(self, key: str) -> BreakerState: ...     # deserialize from Redis
    def set(self, key: str, state: BreakerState) -> None: ...

CircuitBreaker(store=RedisStateStore(redis_client))
```

`BreakerState` is a small dataclass (`status`, `failures`, `opened_at`) — trivial
to (de)serialize. `opened_at` is when the key opened or, in half-open, when the trial in flight
was let through (`None` there: nobody is trying), by the breaker's `now`: over a store shared by
several machines inject a clock they share (`now=time.time`), because the default monotonic one
means nothing outside its own. A time in the future counts as passed — a clock that went back must
not refuse a key for as long as it went back — so a machine whose clock runs behind may start a
trial early, by at most that much. The port has no test-and-set, so two workers that ask in the
same instant may each get a trial.

---

## 5. Metrics (reliability, not billing)

`MetricsSink` receives one `AttemptRecord` per attempt
(`provider`, `ok`, `elapsed_ms`, `error`, `retries`). Plug Prometheus/logs:

```python
class MetricsSink(Protocol):
    def record(self, attempt: AttemptRecord) -> None: ...
```

This is **ops** telemetry. The kernel never sees tokens or cost — the result of
an attempt is opaque to it. Token accounting belongs where the data is produced
(the LLM/audio backends) and is priced by the host.

---

## 6. A single-consumer lane (`LeaderLane`)

For background work that must never run twice AT ONCE because what it spends belongs to the
whole deployment — a model server shared with live traffic, a provider's rate limit, a paid API.
"One job per process" with N workers is N jobs at once; the lane makes it one per deployment:
any process may **push**, exactly one **drains** — whichever holds the lane's leadership lock.

```python
from cogno_homeo import LeaderLane
from cogno_homeo.lane import stalled

lane = LeaderLane(
    queue=store, lock=store, heartbeat=store,  # the three ports — one adapter may be all of them
    work=do_one_job,                           # async: ONE job
    deadline=seconds_for,                      # async: how long THIS job may take (asked first)
    parse=Job.from_row,                        # optional: a row → your job type
    label=lambda job: job.item_id,             # optional: names the running job on the beat
    kinds=runnable_kinds,                      # optional: which kinds may run NOW (None = any)
    on_result=..., on_error=...,               # a job that finished / failed
    on_timeout=mark_interrupted,               # async: undo an overrun job, BEFORE the release
    on_retry=...,                              # something the lane needs failed; it tries again
    on_beat_error=...,                         # a beat that failed (a stale lane, not a crash)
    housekeeping=sweep, beat_s=10.0,           # optional: the leader's periodic chores
    max_failures=5, grace_s=5.0,               # optional: when it gives up / how long it waits
    max_deadline_failures=None,                # optional: the same for `deadline` (None = at once)
)
await lane.run(poll_s=2.0, lead_retry_s=30.0, housekeeping_s=300.0)
```

**The four guarantees** (each pinned in `tests/unit/test_lane.py` and `test_lane_failures.py`):

1. **One leader.** Only the holder of the `LeadershipLock` drains. `lead()` takes the lock when
   nobody holds it and CONFIRMS it when this holder already does — a holder whose lock was lost
   behind its back (with its connection, say) must answer `False`, never a remembered `True`.
2. **One job at a time, oldest first,** removed once it was TRIED — the job succeeded, raised,
   ended cancelled or timed out — and removed BEFORE any hook hears of it. A job is tried once; to
   retry, push it again: from `on_error` or `on_timeout` works, also under a UNIQUE key. `kinds()`
   holds some kinds back (a budget that ran out) without dropping them.
3. **A visible heartbeat.** The leader beats every loop and every `beat_s` during a job, naming
   the job. `stalled(queued=..., beat_age_s=..., stale_after_s=...)` is the predicate for a health
   page: jobs waiting under a missing or stale beat — a leader that hung WITHOUT dying and still
   holds its lock, which a lock alone can never reveal. An empty queue is never stalled.
4. **A deadline per job that gives the lane UP.** The overrun job is cancelled WITHOUT being
   awaited (a driver that ignores the cancel would otherwise hold the lane exactly as long as it
   hangs), its row is removed, `on_timeout` runs, and the lock is released — also when `on_timeout`
   raises. The row goes before the lock so that the next leader cannot start the same job beside
   one that may still be alive. If the queue takes longer than `grace_s` (or refuses) to remove it,
   the lock goes all the same, and then that job may be tried again. `run()` then waits
   `lead_retry_s` before asking again, so another process takes over.

**What `on_error` receives.** `on_error(job, exc)` is the one hook for every job that is over
without a result, other than an overrun (`on_timeout`) or a stop (below):

| What happened | first argument | `exc` |
| --- | --- | --- |
| `work` raised | the job | the exception |
| the job ended cancelled (by itself, or by something it awaited) | the job | a `CancelledError` |
| `parse(row)` raised, `max_failures` times in a row | the **raw row** — there is no job | `JobNotStarted`, `reason="parse_failed"` |

In all three the row is already out of the queue and nothing keeps it: the hook is where a host
stores it or pushes it again, and where it must be ready for a row instead of its own job type. For
a `JobNotStarted` the original exception is `exc.__cause__`, and `str(exc)` names its class and
never its text. A hook that raises ends `run()`, with the row already out, and a process that dies
inside a hook does not find the row there afterwards.

**Do not log what the hooks receive.** The raw row, and any `exc` — its text, its `__cause__`, and
therefore `exc_info=True` — were written by third parties and may quote a document, a credential or
a person's data. Log the job's id and `type(exc).__name__`.

**When something the lane depends on fails, no job is lost.** An outage is not a bad row, so when
the lock, the queue, `kinds`, `deadline` or `parse` raises, the row stays, `on_retry(step, exc)` is
told (`lead`, `peek`, `parse`, `deadline`, `remove` or `release`), the lock is released so that another
process may try, and the lane asks again after `lead_retry_s`. What decides is how many times **in a
row** the same thing failed; something else that fails in between starts the count again:

| What fails | The last time | What happens then |
| --- | --- | --- |
| the lock, the queue or `kinds` | `max_failures` (5) | `run()` ends with that exception. The row stays |
| `deadline`, by raising or by answering what is not a number of seconds | `max_deadline_failures`, or the first without it | `run()` ends with that exception. The row stays |
| `parse` | `max_failures` (5) | the row is dropped: a log line, then `on_error` |

The exception that ends `run()` is not told to `on_retry`, since nothing is tried again. A supervisor
that rebuilds a connection hears of a dead lock or queue after `(max_failures - 1) * lead_retry_s`; to
hear at once, raise from `on_retry`. **Something has to start `run()` again** after it ends, whatever
ended it, and with a pause of its own, because a new `run()` asks for the lock at once: an outage costs
no job, but a lane that nobody restarts drains none.

**`parse` is the only one that costs a row**, so let it read the row and nothing else. A `parse` that
asks a store loses the row in front to an outage longer than `(max_failures - 1) * lead_retry_s` (two
minutes by default), and one more for each such period.

The line of a dropped row is the one thing the lane logs above DEBUG:
`event=lane_job_dropped job=<digest> failures=5 error=<class>`, a WARNING. The digest is the first 12
hexadecimal digits of the SHA-256 of the row's `id` as text, so whoever has the `id` can find its line. It is
no secret: a short `id` can be found by trying them all.

**The cost: a row whose deadline can never be told blocks the lane.** It stays the oldest, so nothing
behind it runs and every `run()` ends with the same error, cycle after cycle, until somebody mends or
removes it. Putting it at the end of the queue would take an operation the `JobQueue` port does not
have. Until it does, let `parse` refuse such a row: it is then dropped at the fifth failure, and
`on_error`, which gets the raw row, may push it again, behind the others. To find the row, let `deadline`
raise an exception that carries the job's `id` as an attribute: `run()` raises it as it is.

A removal that fails after a job ended is asked again with the lock KEPT, so nobody runs that job a
second time, and the hook is told once the row is gone. If the row outlasts `max_failures`, or the
lock is lost meanwhile, the hook is told all the same and the job will run again: make jobs safe to
repeat. The same goes for a process that dies during a job.

**A lock lost during a job lets two processes run it at once.** The lane asks `lead()` between jobs, never
during one. If the lock goes while a job runs (its connection drops, its lease expires), another process
takes it, finds the row still in the queue and starts the same job, while the first carries on to its end.
The lane cannot see it happen. A lock that expires must outlast the longest deadline with room to spare, or be
renewed by your adapter; where two at once would do harm, let `work` itself check that nobody else is on the job.

`drain_one()` by hand does none of this. It raises what broke, every time, and never drops a row:
with no wait between the tries their number would prove nothing.

**What a stop loses, and what it may do twice.** Cancelling `run()` cancels the running job and waits
for it, up to `grace_s`, before the lock is released:

- the running job is over: its row is removed and **no hook is told**. That job is what a stop
  loses. A `work` that must survive one catches its `CancelledError`, records what it needs within
  `grace_s`, and either returns or raises — a job that ends by itself is told as always;
- a job that ignores the cancel is left behind after `grace_s` and may still be running when the
  next leader starts another; whatever it raises later is not reported;
- a job whose `deadline` was still being asked, and every row that was waiting, stay in the queue;
- if the queue refuses the removal, the row stays and the job is tried again;
- **a job that had finished may run again.** A stop that arrives while its row is being removed cancels
  that removal too. The hook is told of the job as always, but the row may still be there for the next
  leader: make jobs safe to repeat;
- **an `on_timeout` that is running is cancelled,** and what it had not undone yet stays as it is. One
  that has not started is still called. Do first what must not be missed, or shield it.

**A stop may take longer than `grace_s`.** That bounds the wait for the running job, or for a `deadline`
still being asked, and nothing else. A port or a hook that the stop finds at work is cancelled and waited
for until it ends; then come the removal of the row, an `on_timeout` that was due, and the release of the
lock, each for as long as it takes. Give the ports timeouts of their own, and whatever stops the process
more time than their sum. A second cancellation does not wait for what is running. One that cuts the
release of the lock has the lane ask for that release once more.

The exception is the removal of an overrun job's row: a stop never cancels it. If the queue hangs there,
`run()` may end and leave that call pending in a task of its own, until the queue answers or the event
loop closes. A timeout in `remove` ends it.

When the event loop itself shuts down it cancels every task, the lane's and the job's, so `work` may
see two cancellations: do first what the second one must not cut short.

Only a cancellation of the lane itself ends it, never a job that ended cancelled.

**A stop always wins.** Whatever fails on the way out — the release of the lock, the removal,
`on_timeout` — no other job starts and `run()` ends cancelled. A port that answers a cancellation
with an error of its own, or that carries on as if nothing had happened, does not hide it either:
everything of yours that the lane awaits runs in a task of its own, and the lane only waits for it.
So tie nothing to the current task, such as a connection kept per task. A call that ends cancelled
when nobody stopped the lane is a failure like any other; where it ends `run()`, it does so as the
cause of a `RuntimeError`.

`run()` releases the lock on its way out, so the next process does not wait for this one's
connection to time out. A `housekeeping` that raises ends `run()` (and releases the lock) — it owns
its errors.

**The ports are the host's, and so is the durable adapter** — the same boundary as the breaker's
`StateStore` (§4): the kernel stays pure. A Postgres adapter, for instance, is a table of rows
(with an `id` out of a sequence, and a UNIQUE key, so a push that races itself is one job), a
**session** advisory lock taken with `pg_try_advisory_lock` on a connection kept for as long as it
leads (the lock dies with the
connection, which is exactly the "a process that dies drops its lock" guarantee — so `lead()`
must check that connection is alive before answering `True`), and a one-row beat table.
`InMemoryLaneQueue` (over a shared `Lease` and a shared `rows` list, handles compete like
processes) is the in-process double, with `unique=` as the UNIQUE key.

**An `id` names one row for good.** Never give it to another row, not even once the first is gone. A
removal whose answer was lost on the way is asked again, and it would take the new row with it: a job
that nobody ran, gone without a word to any hook. A sequence or a UUID will do; the highest `id` in the
table plus one will not.

The **deadline's value** is the host's too: the kernel cannot know what a job weighs. It is a finite
number of seconds, zero or more, of any numeric type (a `Decimal` out of a database will do); there is
no job without one, so `None`, NaN, an infinity, a negative number, a bool or text is a `deadline` that
failed, and the job is not started on it. Keep it under whatever sweep declares a job's work
abandoned, or the sweep will end a job that is still running.

---

## 7. The common vocabulary (`cogno_homeo.vocabulary`)

Words and small functions that know nothing about your domain. `import cogno_homeo` does not load them:
import the module you need.
They came with 0.1.3, so a package that reads them asks for `cogno-homeo>=0.1.3,<0.2`.

**How a reader is written.** A reader is a set of words that answers ONE question («is this only a
greeting?»). It takes the shared groups it wants WHOLE and adds the words that are only its own:

```python
from cogno_homeo.vocabulary.courtesy import GOOD_PT, GREETING_PT, TIME_OF_DAY_PT
from cogno_homeo.vocabulary.text import fold

#: GROUP_A | GROUP_B | frozenset({...own words...})
ONLY_A_GREETING = GREETING_PT | GOOD_PT | TIME_OF_DAY_PT | frozenset({"tudo", "bem"})

def is_only_a_greeting(message: str) -> bool:
    words = fold(message).replace(",", " ").split()
    return bool(words) and all(word in ONLY_A_GREETING for word in words)
```

- **A group has a name and one language.** Take only the languages you read: `de` is a particle in two of
  them, and `once` is eleven in Spanish and nothing in English.
- **A group is taken whole or not at all.** If your reader must not have one of its words, the word that it
  does want is its own word. Do not subtract: a word that joins the group later would come in unseen.
- **Your own words stay with you.** A word enters a group here only when at least two readers want all of
  that group. The words of your product, your company and your subject never do.
- **Fold what you compare.** Every word is folded already, except the names in `dates` that are written to
  be shown. A key you have already stored keeps the fold it was stored with.

**The tables that are not groups** are looked up:

```python
from cogno_homeo.vocabulary.counting import NUMBER_WORDS
from cogno_homeo.vocabulary.dates import MONTH_NAMES, MONTHS
from cogno_homeo.vocabulary.names import TITLES

MONTHS.get(fold("Março"))                  # 3, whichever of the three languages it is in
{fold(name) for name in MONTH_NAMES["pt"]} # the months of ONE language, as a group
NUMBER_WORDS["pt"].get("vinte e uma")      # 21
{word for word, number in NUMBER_WORDS["en"].items() if 1 <= number <= 12}   # the hours of a clock
TITLES.get("profa")                        # ("professor", "f")
```

`MONTHS_AFTER_DE` holds the short months that are everyday words («out», «set»): look there only after «de»,
or when the whole text is the month.

**The functions never raise and choose nothing for you.** `language_family` has no list of languages and no
default. `read_switch(value, default)` asks for the default, and gives it back for whatever is no word of
`ON` or `OFF` and no bool, the numbers `1` and `0` included. `finite` answers `None`, which is not zero.
`http_status` reads attributes and never the text of an error, which may quote a credential.

| Concern | Owner |
| --- | --- |
| The words of a group, the numbers and the dates in words | **vocabulary** |
| Which groups a reader takes, and its own words | **you** |
| Whether a word means that in this sentence | **you** |
| The languages you speak, and the one you fall back to | **you** |
| A yes that lets something happen (`AGREEMENT_PT` is «I heard», and never that) | **you** |
