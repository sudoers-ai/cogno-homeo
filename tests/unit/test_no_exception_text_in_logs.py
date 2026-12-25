"""No log line and no message raised by this package carries the TEXT of an exception.

The rule: a line says WHICH event and WHAT class of failure, never text somebody else wrote. The
exceptions this kernel handles are its callers' — a provider's HTTP error that quotes the request,
a driver's that quotes the row — so their text may hold a credential or a person's data.

Two halves, because each is blind where the other sees:

* the package RUN with every callback raising a SENTINEL, at DEBUG: the sentinel must be in no
  record, in the message or in the arguments a structured handler would serialise by itself. An
  absence proves nothing over a line that never ran, so the log calls are read from the source and
  the scenarios must emit EVERY one of them;
* the package READ: no exception is formatted inside a log call or a raised message, nor turned
  into text anywhere else, outside :data:`ALLOWED`.

Each check is shown a planted leak that it has to catch.
"""

from __future__ import annotations

import ast
import asyncio
import logging
from pathlib import Path

import pytest

import cogno_homeo
from cogno_homeo import (
    CircuitBreaker,
    InMemoryLaneQueue,
    JobNotStarted,
    LeaderLane,
    LoopBeats,
    NoCandidateAvailable,
    RetryPolicy,
    resilient_call,
)

SENTINEL = "zqx-quoted-by-a-third-party"
PKG = Path(cogno_homeo.__file__).parent

#: (module, function, expression) that turns an exception into text on purpose, and why.
ALLOWED = {
    # Not a log line: the host's own MetricsSink receives the error as raised, and
    # ``AttemptRecord.error`` documents that it is third-party text.
    ("core", "resilient_call", "str(exc)"),
}


class Quoting(RuntimeError):
    def __init__(self) -> None:
        super().__init__(SENTINEL)


# ── the package, run ─────────────────────────────────────────────────────────────────


async def _executor() -> list[BaseException]:
    """Every line of ``resilient_call`` and of the breaker; returns what it raised itself."""
    now = [0.0]
    raised: list[BaseException] = []
    breaker = CircuitBreaker(fail_threshold=2, cooldown_s=10.0, now=lambda: now[0])

    async def broken(_candidate):
        raise Quoting()

    async def fine(_candidate):
        return "ok"

    async def call(attempt, **kw):
        try:
            await resilient_call(["k"], attempt, key=str, breaker=breaker, **kw)
        except NoCandidateAvailable as exc:
            raised.append(exc)
        except Quoting:
            pass                                             # the caller's own, as documented

    await call(broken, policy=RetryPolicy(max_retries=1, base_ms=0.0))   # trips it
    await call(fine)                                         # skipped: open
    now[0] = 10.0
    await call(broken)                                       # the trial fails: open again
    now[0] = 20.0
    await call(fine)                                         # the trial succeeds: closed
    await call(fine, is_success=lambda _result: False)       # rejected
    assert len(raised) == 2, "the control: both of the executor's own messages were raised"
    return raised


async def _lane() -> list[BaseException]:
    """Every default callback of the lane, over rows that break in each of the ways."""
    reported: list[BaseException] = []

    class BrokenBeat(InMemoryLaneQueue):
        async def beat(self, *, leader, running=""):
            raise Quoting()

    def breaks_on(name, result):
        def callback(row):
            if row["name"] == name:
                raise Quoting()
            return result(row)
        return callback

    async def seconds(row):
        return 0.0 if row["name"] == "hangs" else 5.0

    async def work(row):
        if row["name"] == "hangs":
            await asyncio.Event().wait()
        raise Quoting()

    q = BrokenBeat()
    callbacks = {"queue": q, "lock": q, "heartbeat": q, "work": work, "name": "p",
                 "parse": breaks_on("parse", dict), "deadline": breaks_on("deadline", seconds)}

    async def drain(*names, **hooks):
        for name in names:
            await q.push(name=name)
        # Two tries each, no wait between them; the default hooks log.
        lane = LeaderLane(**callbacks, max_failures=2, **hooks)
        task = asyncio.ensure_future(lane.run(poll_s=0.001, lead_retry_s=0))
        while await q.size():
            assert not task.done()
            await asyncio.sleep(0)
        task.cancel()
        await asyncio.wait({task})

    await drain("parse", "raises", "hangs")
    await drain("parse", on_error=lambda _job, exc: reported.append(exc))
    assert [type(exc) for exc in reported] == [JobNotStarted]
    await q.push(name="deadline")
    with pytest.raises(Quoting):                             # the caller's own, as documented
        await LeaderLane(**callbacks, max_deadline_failures=2).run(lead_retry_s=0)
    return reported


async def _loops() -> list[BaseException]:
    beats = LoopBeats()
    for _ in range(3):
        with beats.tick("sweep"):
            raise Quoting()
    assert SENTINEL not in repr(beats.snapshot())
    return []


SCENARIOS = (_executor, _lane, _loops)


def _leaks(records: list[logging.LogRecord]) -> list[str]:
    """Every record that carries the sentinel anywhere a handler can print."""
    return [f"{r.name}:{r.funcName}: {r.msg}" for r in records
            if any(SENTINEL in surface for surface in
                   (r.getMessage(), repr(r.args), r.exc_text or "", repr(r.exc_info or "")))]


async def test_the_package_RUN_with_quoting_exceptions_logs_and_raises_none_of_their_text(caplog):
    own: list[BaseException] = []
    with caplog.at_level(logging.DEBUG, logger="cogno_homeo"):
        for scenario in SCENARIOS:
            own += await scenario()
    records = [r for r in caplog.records if r.name.startswith("cogno_homeo")]
    assert _leaks(records) == []
    assert [str(exc) for exc in own if SENTINEL in str(exc) or SENTINEL in repr(exc)] == []
    # The control: every log call the source has was emitted here, so each absence is a proof.
    emitted = {(r.name, r.funcName, r.msg) for r in records}
    calls = {call for path in sorted(PKG.rglob("*.py")) for call in _log_calls(path)}
    assert len(calls) >= 10, f"the reader found only {len(calls)} log calls"
    assert calls - emitted == set(), "a log call no scenario reaches"
    # ... and the class is still named, so a line says what went wrong.
    assert sum("error=Quoting" in r.getMessage() for r in records) >= 5


def test_the_run_check_sees_a_planted_leak(caplog):
    planted = logging.getLogger("cogno_homeo.core")
    with caplog.at_level(logging.DEBUG, logger="cogno_homeo.core"):
        planted.debug("planted error=%s", Quoting())
        planted.debug("planted error=%.3s", Quoting())       # clean text, leaking argument
        try:
            raise Quoting()
        except Quoting:
            planted.debug("planted", exc_info=True)
    assert len(_leaks(caplog.records)) == 3


# ── the package, read ────────────────────────────────────────────────────────────────

_LEVELS = {"debug", "info", "warning", "error", "exception", "critical", "log"}
_AS_TEXT = {"str", "repr", "ascii", "format"}
#: Attributes of an exception that are not somebody else's text: ``JobNotStarted.reason`` is a
#: code of this package.
_CODES = {"reason", "__name__"}


def _is_log_call(node: ast.AST) -> bool:
    return (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr in _LEVELS and isinstance(node.func.value, ast.Name)
            and node.func.value.id in {"logger", "log", "logging"})


def _log_calls(path: Path) -> set[tuple[str, str, str]]:
    """(logger, enclosing function, format string) of every log call of a module."""
    found: set[tuple[str, str, str]] = set()

    def visit(node: ast.AST, function: str) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node.name
        if _is_log_call(node):
            template = node.args[1 if node.func.attr == "log" else 0]    # type: ignore[attr-defined]
            assert isinstance(template, ast.Constant), f"{path.name}: a message built on the spot"
            found.add((f"cogno_homeo.{path.stem}", function, template.value))
        for child in ast.iter_child_nodes(node):
            visit(child, function)

    visit(ast.parse(path.read_text(encoding="utf-8")), "<module>")
    return found


def _exception_names(function: ast.AST) -> set[str]:
    """What ``function`` calls an exception: its handlers' names, and whatever is annotated so."""
    names = {n.name for n in ast.walk(function) if isinstance(n, ast.ExceptHandler) and n.name}
    for n in ast.walk(function):
        annotated = (n.arg if isinstance(n, ast.arg) else
                     n.target.id if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name)
                     else None)
        if annotated and n.annotation is not None:           # type: ignore[attr-defined]
            if "Exception" in ast.unparse(n.annotation):     # type: ignore[attr-defined]
                names.add(annotated)
    return names


def _carries(node: ast.AST, names: set[str]) -> bool:
    """Whether an expression hands over an exception, or a part of it that is text."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "type":
        return False
    if isinstance(node, ast.Attribute) and node.attr in _CODES:
        return False
    if isinstance(node, ast.Name):
        return node.id in names
    return any(_carries(child, names) for child in ast.iter_child_nodes(node))


def _formatted(source: str, module: str) -> set[tuple[str, str, str]]:
    """(module, function, expression) wherever an exception's text is logged, raised or made."""
    found: set[tuple[str, str, str]] = set()

    def visit(node: ast.AST, function: str, names: set[str]) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            function = getattr(node, "name", function)
            names = names | _exception_names(node)
        guilty: list[ast.AST] = []
        if _is_log_call(node):
            keywords = {k.arg for k in node.keywords}                    # type: ignore[attr-defined]
            if node.func.attr == "exception" or "exc_info" in keywords:  # type: ignore[attr-defined]
                guilty.append(node)
        inside: list[ast.AST] = []
        if isinstance(node, ast.Call):
            name = node.func.id if isinstance(node.func, ast.Name) else ""
            attr = node.func.attr if isinstance(node.func, ast.Attribute) else ""
            if _is_log_call(node) or name in _AS_TEXT or attr in {"format", "__str__", "__repr__"} \
                    or attr.startswith(("format_exc", "print_exc")) \
                    or (attr == "__init__" and "super()" in ast.unparse(node.func)):
                inside = [node]
        elif isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call):
            inside = [*node.exc.args, *(k.value for k in node.exc.keywords)]
        elif isinstance(node, ast.FormattedValue):
            inside = [node.value]
        elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mod):
            inside = [node.right]
        guilty += [node] if any(_carries(part, names) for part in inside) else []
        found.update((module, function, ast.unparse(g)) for g in guilty)
        for child in ast.iter_child_nodes(node):
            visit(child, function, names)

    visit(ast.parse(source), "<module>", set())
    return found


def test_the_package_READ_formats_no_exception_outside_the_allowed_list():
    found = {hit for path in sorted(PKG.rglob("*.py"))
             for hit in _formatted(path.read_text(encoding="utf-8"), path.stem)}
    assert found - ALLOWED == set(), "an exception's text reaches a log line or a message"
    assert ALLOWED - found == set(), "an allowed expression the source no longer has"


_CAUGHT = "def f():\n    try: g()\n    except Exception as exc:\n        "


@pytest.mark.parametrize("leak", [
    'logger.debug("error=%s", exc)',
    'logger.debug("error=%s", exc.args[0])',
    'logger.debug("error=%s", exc.__cause__)',
    'logger.debug("failed", exc_info=True)',
    'logger.debug("failed", extra={"error": exc})',
    'logger.exception("failed")',
    'log.log(10, "error=%s", exc)',
    'text = str(exc)',
    'text = repr(exc)',
    'text = f"{exc}"',
    'text = f"{exc!r}"',
    'text = "%s" % exc',
    'text = "{}".format(exc)',
    'text = exc.__str__()',
    'text = traceback.format_exception(exc)',
    'raise ValueError(exc)',
    'raise ValueError("bad", str(exc)) from exc',
    'raise ValueError(detail=exc)',
])
def test_the_read_check_sees_a_planted_leak(leak):
    assert _formatted(_CAUGHT + leak, "m"), f"not seen: {leak}"


@pytest.mark.parametrize("clean", [
    'logger.debug("error=%s", type(exc).__name__)',
    'logger.debug("reason=%s", exc.reason)',
    'raise ValueError("bad") from exc',
    'raise exc',
    'raise',
    'hook(exc)',
    'text = f"error={type(exc).__name__}"',
])
def test_the_read_check_leaves_the_class_and_a_reraise_alone(clean):
    assert _formatted(_CAUGHT + clean, "m") == set()


def test_the_read_check_knows_an_exception_by_its_annotation():
    source = ("def f(cause: BaseException, last: 'Optional[Exception]' = None, n: int = 0):\n"
              "    a = str(cause)\n    b = str(last)\n    c = str(n)\n")
    assert _formatted(source, "m") == {("m", "f", "str(cause)"), ("m", "f", "str(last)")}
