"""Tests for Task.apply and rebuild_tasks: legal and illegal lifecycles, AsyncFlow joining."""

from datetime import UTC, datetime
from itertools import count
from typing import Any

import pytest

from aeh.contract.ids import TaskId
from aeh.observe.events.schema import (
    Event,
    FailureKind,
    ObservationEvent,
    Outcome,
    Source,
    TaskEvent,
)
from aeh.observe.state.rebuild import rebuild_tasks
from aeh.observe.state.task import IllegalTransition, Task

T = TaskEvent
TID = TaskId.parse("t-fold-dock1-3")
A1 = "t-fold-dock1-3-a1"
A2 = "t-fold-dock1-3-a2"
_tick = count()


def aeh(etype: TaskEvent, attempt: str = A1, **over: Any) -> Event:
    n = next(_tick)
    base: dict[str, Any] = {
        "event_id": f"e{n}",
        "event_type": etype,
        "run_id": "41054_r0",
        "source": Source.HANDLE,
        "schema_version": 2,
        "host": "fortran",
        "pid": 100,
        "clock_id": "fortran:boot-a",
        "counter": n,
        "t_mono": 1_000 + n,
        "t_utc": datetime(2026, 12, 1, tzinfo=UTC),
        "t_received": None,
        "task_id": attempt.rsplit("-a", 1)[0],
        "attempt_id": attempt,
        "attrs": {},
    }
    if etype is TaskEvent.CREATED:  # the Handle always says where a task belongs
        base.update(stage="fold", sub_stage=str(base["task_id"]).split("-")[1])
    base.update(over)
    return Event(**base)


def terminal(outcome: Outcome, attempt: str = A1, kind: FailureKind = FailureKind.SYSTEM) -> Event:
    attrs = {"outcome": outcome.value}
    if outcome is Outcome.FAILED:
        attrs["failure_kind"] = kind.value
    return aeh(T.TERMINAL, attempt, attrs=attrs)


def af(etype: TaskEvent, attempt: str | None = A1) -> Event:
    """An AsyncFlow event as the bridge writes it: attempt_id comes from the call's label."""
    return aeh(
        etype,
        source=Source.ASYNCFLOW,
        clock_id=None,
        t_mono=None,
        task_id="task.000007",
        attempt_id=attempt,
        attrs={"outcome": "completed"} if etype is T.TERMINAL else {},
    )


def run(events: list[Event]) -> Task:
    task = Task(TID)
    for ev in events:
        task.apply(ev)
    return task


def test_retry_after_a_system_failure_applies() -> None:
    task = run(
        [
            aeh(T.CREATED),
            aeh(T.PAYLOAD_START),
            terminal(Outcome.FAILED),  # failure_kind=system
            aeh(T.PAYLOAD_START, A2),
            aeh(T.PAYLOAD_FINISH, A2),
            aeh(T.RESULT_AVAILABLE, A2),
            terminal(Outcome.COMPLETED, A2),
        ]
    )
    assert task.sub_stage == "fold"
    assert [a.outcome for a in task.attempts.values()] == [Outcome.FAILED, Outcome.COMPLETED]
    assert [a.failure_kind for a in task.attempts.values()] == [FailureKind.SYSTEM, None]
    assert T.PAYLOAD_FINISH not in task.attempts[1].aeh_lifecycle  # skipped points are allowed


def test_upstream_failure_ends_the_task_without_running() -> None:
    task = run(
        [
            aeh(T.CREATED),
            terminal(Outcome.FAILED, kind=FailureKind.UPSTREAM),
        ]
    )
    (only,) = task.attempts.values()
    assert only.failure_kind is FailureKind.UPSTREAM
    assert T.PAYLOAD_START not in only.aeh_lifecycle


def test_attempt_without_terminal_has_no_outcome() -> None:
    task = run([aeh(T.CREATED), aeh(T.PAYLOAD_START)])
    assert task.attempts[1].outcome is None


@pytest.mark.parametrize(
    ("events", "message"),
    [
        (lambda: [aeh(T.PAYLOAD_START)], "before created"),
        (lambda: [aeh(T.CREATED), aeh(T.CREATED)], "created twice"),
        (lambda: [aeh(T.CREATED, A2)], "only attempt 1 has it"),
        (
            lambda: [aeh(T.CREATED), aeh(T.PAYLOAD_START), aeh(T.PAYLOAD_START)],
            "payload_start twice",
        ),
        (
            lambda: [aeh(T.CREATED), aeh(T.PAYLOAD_FINISH), aeh(T.PAYLOAD_START)],
            "payload_start after payload_finish",
        ),
        (
            lambda: [aeh(T.CREATED), terminal(Outcome.COMPLETED), aeh(T.RESULT_AVAILABLE)],
            "after terminal",
        ),
        (lambda: [aeh(T.CREATED), aeh(T.SUBMITTED)], "not a point AEH writes"),
        (
            lambda: [aeh(T.CREATED), aeh(T.PAYLOAD_START), aeh(T.PAYLOAD_START, A2)],
            "without a system failure of attempt 1",
        ),
        (
            lambda: [aeh(T.CREATED), terminal(Outcome.CANCELLED), aeh(T.PAYLOAD_START, A2)],
            "without a system failure of attempt 1",
        ),
        (
            lambda: [
                aeh(T.CREATED),
                terminal(Outcome.FAILED, kind=FailureKind.STAGE_ERROR),
                aeh(T.PAYLOAD_START, A2),
            ],
            "without a system failure of attempt 1",  # a stage error is never retried
        ),
        (
            lambda: [
                aeh(T.CREATED),
                terminal(Outcome.FAILED, kind=FailureKind.UPSTREAM),
                aeh(T.PAYLOAD_START, A2),
            ],
            "without a system failure of attempt 1",  # its dependency failed; it never ran
        ),
        (
            lambda: [aeh(T.CREATED), af(T.TERMINAL), aeh(T.PAYLOAD_START, A2)],
            "without a system failure of attempt 1",  # AsyncFlow's terminal does not count
        ),
        (
            lambda: [
                aeh(T.CREATED),
                terminal(Outcome.FAILED),
                terminal(Outcome.FAILED, A2),
                aeh(T.PAYLOAD_START, "t-fold-dock1-3-a3"),
            ],
            "more than 2 attempts",
        ),
    ],
)
def test_illegal_transitions_raise(events: Any, message: str) -> None:
    with pytest.raises(IllegalTransition, match=message):
        run(events())


def test_a_rejected_event_changes_nothing() -> None:
    task = run([aeh(T.CREATED), aeh(T.PAYLOAD_FINISH)])
    before = (task.created, {k: dict(a.aeh_lifecycle) for k, a in task.attempts.items()})
    with pytest.raises(IllegalTransition):
        task.apply(aeh(T.PAYLOAD_START, A2))
    assert (task.created, {k: dict(a.aeh_lifecycle) for k, a in task.attempts.items()}) == before
    assert 2 not in task.attempts


def test_asyncflow_events_join_by_label_and_never_raise() -> None:
    # AsyncFlow's terminal before AEH's created, and twice: stored, first one kept, no error.
    first = af(T.TERMINAL)
    task = run([first, af(T.TERMINAL), aeh(T.CREATED), af(T.READY), af(T.SUBMITTED)])
    assert task.attempts[1].af_lifecycle[T.TERMINAL] is first
    assert set(task.attempts[1].af_lifecycle) == {T.TERMINAL, T.READY, T.SUBMITTED}
    assert list(task.attempts[1].aeh_lifecycle) == [T.CREATED]


def test_event_of_another_task_is_rejected() -> None:
    other = aeh(T.CREATED, "t-fold-dock2-0-a1")
    with pytest.raises(ValueError, match="does not belong"):
        Task(TID).apply(other)


def test_attempt_id_must_match_task_id() -> None:
    with pytest.raises(ValueError, match="does not belong to task"):
        Task(TID).apply(aeh(T.CREATED, task_id="t-fold-dock1-4"))


def test_rebuild_sorts_by_clock_and_joins_asyncflow() -> None:
    created = aeh(T.CREATED)
    start = aeh(T.PAYLOAD_START, source=Source.WORKER, pid=200)
    end = terminal(Outcome.COMPLETED)
    events = [
        af(T.READY),
        end,
        start,
        created,  # out of file order; rebuild_tasks orders by t_mono
        af(T.QUEUED, attempt=None),  # call without a label: not ours, skipped
        aeh(ObservationEvent.STAGE_EVENT, task_id=None, attempt_id=None),
    ]
    tasks = rebuild_tasks(events)
    assert list(tasks) == [TID]
    attempt = tasks[TID].attempts[1]
    assert tasks[TID].created is created
    assert list(attempt.aeh_lifecycle) == [T.CREATED, T.PAYLOAD_START, T.TERMINAL]
    assert list(attempt.af_lifecycle) == [T.READY]


def test_rebuild_refuses_events_on_two_clocks() -> None:
    events = [aeh(T.CREATED), aeh(T.PAYLOAD_START, source=Source.WORKER, clock_id="node2:boot-b")]
    with pytest.raises(ValueError, match="span 2 clocks"):
        rebuild_tasks(events)


def test_rebuild_of_nothing_is_empty() -> None:
    assert rebuild_tasks([]) == {}


def test_rebuild_refuses_aeh_events_without_a_clock() -> None:
    with pytest.raises(ValueError, match="no monotonic clock"):
        rebuild_tasks([aeh(T.CREATED, clock_id=None, t_mono=None)])
