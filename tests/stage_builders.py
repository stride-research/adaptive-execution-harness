"""Builders for the stage-level tests: tasks with chosen payload times, built the real way."""

from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any

from aeh.contract.ids import TaskId
from aeh.observe.events.schema import Event, Source, TaskEvent
from aeh.observe.state.task import Task

START = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
CLOCK = "fortran:boot-a"
_counter = count()


def worker_point(
    task: TaskId, attempt: int, etype: TaskEvent, t: float, source: Source, **over: Any
) -> Event:
    """One event ``t`` seconds after the run began (``t`` may be -1 for ``created``)."""
    n = next(_counter)
    base: dict[str, Any] = {
        "event_id": f"e{n}",
        "event_type": etype,
        "run_id": "r",
        "source": source,
        "schema_version": 2,
        "host": "fortran",
        "pid": 100 + n,
        "clock_id": CLOCK,
        "counter": n,
        "t_mono": 1_000_000_000 + round(t * 1e9),
        "t_utc": START + timedelta(seconds=t),
        "t_received": None,
        "task_id": str(task),
        "attempt_id": f"{task}-a{attempt}",
        "attrs": {},
    }
    base.update(over)
    return Event(**base)


def task_of(
    sub_stage: str,
    n: int,
    *payloads: tuple[float, float | None],
    final: str = "completed",
    pipeline: str | None = None,
    **over: Any,
) -> Task:
    """A task whose attempts ran their payload from start to finish (None: never finished).

    Every attempt but the last failed with a system failure, so a retry is legal. The last one
    ends as ``final`` (completed, stage_error or cancelled) if it finished. ``pipeline`` is the
    pipeline stage the Handle recorded on ``created`` (default: the same as the sub-stage).
    ``over`` overrides fields of every event (for example ``clock_id``).
    """
    tid = TaskId.build(sub_stage, "dock1", n)
    task = Task(tid)
    task.apply(
        worker_point(
            tid,
            1,
            TaskEvent.CREATED,
            -1,
            Source.HANDLE,
            stage=pipeline or sub_stage,
            sub_stage=sub_stage,
            **over,
        )
    )
    for k, (start, finish) in enumerate(payloads, start=1):
        task.apply(worker_point(tid, k, TaskEvent.PAYLOAD_START, start, Source.WORKER, **over))
        if finish is None:
            continue
        task.apply(worker_point(tid, k, TaskEvent.PAYLOAD_FINISH, finish, Source.WORKER, **over))
        last = k == len(payloads)
        if not last:
            attrs = {"outcome": "failed", "failure_kind": "system"}
        elif final == "stage_error":
            attrs = {"outcome": "failed", "failure_kind": "stage_error"}
        else:
            attrs = {"outcome": final}
        task.apply(
            worker_point(
                tid, k, TaskEvent.TERMINAL, finish + 0.1, Source.HANDLE, attrs=attrs, **over
            )
        )
    return task


def af_event(task: TaskId, etype: TaskEvent = TaskEvent.SUBMITTED) -> Event:
    """An AsyncFlow event for attempt 1 of ``task``, on the wall clock only."""
    return worker_point(
        task, 1, etype, 0, Source.ASYNCFLOW, clock_id=None, t_mono=None, task_id="task.000001"
    )
