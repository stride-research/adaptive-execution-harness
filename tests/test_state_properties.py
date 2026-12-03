"""Property tests for Task.apply: random legal lifecycles apply cleanly, any corruption raises.

A legal lifecycle is generated as a list of (point, attempt, terminal attrs) steps and turned into
events with rising monotonic times. AsyncFlow events are added per attempt without duplicates.
"""

from datetime import UTC, datetime
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from aeh.contract.ids import TaskId
from aeh.observe.events.schema import Event, FailureKind, Outcome, Source, TaskEvent
from aeh.observe.state.rebuild import rebuild_tasks
from aeh.observe.state.task import AEH_ORDER, IllegalTransition, Task

T = TaskEvent
TID = TaskId.parse("t-fold-dock1-3")
AF_POINTS = [T.CREATED, T.READY, T.QUEUED, T.SUBMITTED, T.BACKEND_STARTED, T.TERMINAL]

Step = tuple[TaskEvent, int, tuple[tuple[str, str], ...]]


def make(step: Step, n: int) -> Event:
    etype, k, attrs = step
    return Event(
        event_id=f"e{n}",
        event_type=etype,
        run_id="r",
        source=Source.HANDLE,
        schema_version=2,
        host="fortran",
        pid=100,
        clock_id="fortran:boot-a",
        counter=n,
        t_mono=1_000 + n,
        t_utc=datetime(2026, 12, 1, tzinfo=UTC),
        t_received=None,
        task_id=str(TID),
        attempt_id=f"{TID}-a{k}",
        stage="fold" if etype is T.CREATED else None,
        sub_stage="fold" if etype is T.CREATED else None,
        attrs=dict(attrs),
    )


def make_af(etype: TaskEvent, k: int, n: int) -> Event:
    attrs: dict[str, Any] = {"outcome": "completed"} if etype is T.TERMINAL else {}
    return Event(
        event_id=f"af{n}",
        event_type=etype,
        run_id="r",
        source=Source.ASYNCFLOW,
        schema_version=2,
        host="fortran",
        pid=100,
        clock_id=None,
        counter=10_000 + n,
        t_mono=None,
        t_utc=datetime(2026, 12, 1, tzinfo=UTC),
        t_received=None,
        task_id=f"task.{n:06d}",
        attempt_id=f"{TID}-a{k}",
        attrs=attrs,
    )


@st.composite
def lifecycles(draw: st.DrawFn) -> list[Step]:
    """A legal sequence of AEH points for one task: one attempt, or a failure and a retry."""
    n_attempts = draw(st.integers(1, 2))
    steps: list[Step] = [(T.CREATED, 1, ())]
    for k in range(1, n_attempts + 1):
        steps += [(p, k, ()) for p in AEH_ORDER[1:-1] if draw(st.booleans())]
        last = k == n_attempts
        if last and not draw(st.booleans()):
            break  # still running, or killed without a terminal
        # Only a system failure is retried, so every attempt before the last ended in one.
        outcome = draw(st.sampled_from(Outcome)) if last else Outcome.FAILED
        kind = draw(st.sampled_from(FailureKind)) if last else FailureKind.SYSTEM
        attrs = (("outcome", outcome.value),)
        if outcome is Outcome.FAILED:
            attrs += (("failure_kind", kind.value),)
        steps.append((T.TERMINAL, k, attrs))
    return steps


def to_events(steps: list[Step]) -> list[Event]:
    return [make(step, n) for n, step in enumerate(steps)]


@st.composite
def with_asyncflow(draw: st.DrawFn) -> tuple[list[Event], list[Event]]:
    """AEH events in order, plus AsyncFlow events for the same attempts (no duplicates)."""
    steps = draw(lifecycles())
    attempts = sorted({k for _, k, _ in steps})
    asyncflow = [
        make_af(p, k, n)
        for n, (k, p) in enumerate((k, p) for k in attempts for p in AF_POINTS)
        if draw(st.booleans())
    ]
    return to_events(steps), asyncflow


def run(events: list[Event]) -> Task:
    task = Task(TID)
    for ev in events:
        task.apply(ev)
    return task


@given(lifecycles())
def test_legal_lifecycles_apply_and_keep_invariants(steps: list[Step]) -> None:
    task = run(to_events(steps))
    assert task.created is not None
    begun = [a for a in task.attempts.values() if a.aeh_lifecycle]
    assert len(begun) <= 2
    for a in begun:
        lifecycle = list(a.aeh_lifecycle)
        assert lifecycle == sorted(lifecycle, key=AEH_ORDER.index)
        assert (T.TERMINAL in a.aeh_lifecycle) == (a.outcome is not None)
        assert (a.failure_kind is not None) == (a.outcome is Outcome.FAILED)
    if 2 in task.attempts:
        assert task.attempts[1].failure_kind is FailureKind.SYSTEM


def corruptions(steps: list[Step]) -> list[tuple[str, list[Step]]]:
    """Every duplicate, every swap of two steps, and the lifecycle without its ``created``."""
    out: list[tuple[str, list[Step]]] = []
    for i in range(len(steps)):
        out.append((f"duplicate {i}", steps[: i + 1] + [steps[i]] + steps[i + 1 :]))
    for i in range(len(steps)):
        for j in range(i + 1, len(steps)):
            bad = list(steps)
            bad[i], bad[j] = bad[j], bad[i]
            out.append((f"swap {i} {j}", bad))
    if len(steps) > 1:
        out.append(("drop created", steps[1:]))
    return out


@given(lifecycles())
def test_every_corruption_raises_illegal_transition(steps: list[Step]) -> None:
    # Each legal step is strictly after the one before it, so any of these breaks a rule.
    for mutation, bad in corruptions(steps):
        try:
            run(to_events(bad))
        except IllegalTransition:
            continue
        raise AssertionError(f"{mutation} was accepted: {[(p.value, k) for p, k, _ in bad]}")


@given(with_asyncflow(), st.randoms(use_true_random=False))
def test_live_and_offline_give_the_same_task(
    generated: tuple[list[Event], list[Event]], rnd: Any
) -> None:
    aeh, asyncflow = generated
    # live: AsyncFlow events interleaved at random positions, applied as they come
    live = list(aeh)
    for ev in asyncflow:
        live.insert(rnd.randint(0, len(live)), ev)
    # offline: the whole bundle in any file order
    bundle = aeh + asyncflow
    rnd.shuffle(bundle)
    assert rebuild_tasks(bundle) == {TID: run(live)}
