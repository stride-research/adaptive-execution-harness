"""Builders shared by the attempt-metric tests: events, and attempts rebuilt the real way."""

from datetime import UTC, datetime, timedelta
from typing import Any

from aeh.contract.ids import TaskId
from aeh.observe.events.schema import Event, FailureKind, Outcome, Source, TaskEvent
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.state.task import Attempt, Task

T = TaskEvent
TID = TaskId.parse("t-fold-dock1-3")
ATTEMPT = f"{TID}-a1"
START = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
CLOCK = "fortran:boot-a"
_counter = iter(range(10_000))


def point(who: str, etype: TaskEvent, t: float, **over: Any) -> Event:
    """One event ``t`` seconds after the run began. ``who``: af, handle or worker."""
    n = next(_counter)
    base: dict[str, Any] = {
        "event_id": f"e{n}",
        "event_type": etype,
        "run_id": "r",
        "source": {"af": Source.ASYNCFLOW, "handle": Source.HANDLE, "worker": Source.WORKER}[who],
        "schema_version": 2,
        "host": "fortran",
        "pid": 100 if who != "worker" else 200,
        "clock_id": None if who == "af" else CLOCK,
        "counter": n,
        "t_mono": None if who == "af" else 1_000_000_000 + round(t * 1e9),
        "t_utc": START + timedelta(seconds=t),
        "t_received": None,
        "task_id": "task.000007" if who == "af" else str(TID),
        "attempt_id": ATTEMPT,
        "attrs": {},
    }
    if etype is TaskEvent.CREATED:  # the Handle always says where a task belongs
        base.update(stage="fold", sub_stage=str(base["task_id"]).split("-")[1])
    base.update(over)
    return Event(**base)


def completed(t: float) -> Event:
    return point("handle", T.TERMINAL, t, attrs={"outcome": Outcome.COMPLETED.value})


def failed(t: float) -> Event:
    attrs = {"outcome": "failed", "failure_kind": FailureKind.STAGE_ERROR.value}
    return point("handle", T.TERMINAL, t, attrs=attrs)


def attempt_of(*events: Event) -> Attempt:
    """An Attempt rebuilt the real way: AEH events in clock order, then AsyncFlow's."""
    task = Task(TID)
    task.apply(point("handle", T.CREATED, -1))
    aeh = [e for e in events if e.source is not Source.ASYNCFLOW]
    for event in sorted(aeh, key=lambda e: e.t_mono or 0) + [e for e in events if e not in aeh]:
        task.apply(event)
    return task.attempts[1]


def spec_example(finish: float = 15.0, result_at: float | None = None) -> Attempt:
    """Submitted 0, started 5, payload 5 to 15, the Handle's terminal at ``finish``.

    ``result_at`` adds the Coordinator's ``result_available`` at that time (H and D).
    """
    points = [
        point("af", T.SUBMITTED, 0),
        point("af", T.BACKEND_STARTED, 5),
        point("worker", T.PAYLOAD_START, 5),
        point("worker", T.PAYLOAD_FINISH, 15),
    ]
    if result_at is not None:
        points.append(point("handle", T.RESULT_AVAILABLE, result_at))
    return attempt_of(*points, completed(finish))


def value(m: Measurement) -> tuple[Status, float | None, str | None]:
    return (m.status, m.value, m.basis)


def admitted_attempt() -> Attempt:
    return attempt_of(
        point("af", T.READY, 1),
        point("handle", T.ADMITTED, 3, attrs={}),
        point("af", T.SUBMITTED, 3.5),
    )
