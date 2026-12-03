"""Payload intervals of every attempt, grouped by stage or sub-stage, and a one-clock check."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Literal, NamedTuple

from aeh.observe.events.schema import Event, TaskEvent
from aeh.observe.measures.status import Status
from aeh.observe.state.task import Task

# What the stage metrics group tasks by: the pipeline stage (``dock``) or the worker (``prescore``).
GroupBy = Literal["stage", "sub_stage"]


def group_of(task: Task, by: GroupBy = "stage") -> str:
    """The group a task counts under: its pipeline stage, or its sub-stage.

    Args:
        task: A task.
        by: ``stage`` (``dock``) or ``sub_stage`` (``prescore``, from the task id).

    Returns:
        The group's name.

    Raises:
        ValueError: If grouping by stage and the task has none: no AEH ``created`` event was
            recorded for it, so the trace is broken.
    """
    if by == "sub_stage":
        return task.sub_stage
    if task.stage is None:
        raise ValueError(f"task {task.id} has no stage: its created event is missing")
    return task.stage


class Payload(NamedTuple):
    """One attempt's payload: the group it counts under and its two worker events."""

    group: str
    start: Event
    finish: Event | None


def payloads(
    tasks: Iterable[Task], group: str | None = None, by: GroupBy = "stage"
) -> list[Payload]:
    """Every attempt that started its payload, optionally only those of one group.

    Args:
        tasks: The run's tasks.
        group: Keep only this stage or sub-stage, or None for all.
        by: Whether ``group`` names a ``stage`` or a ``sub_stage``.

    Returns:
        One entry per attempt with a ``payload_start``; ``finish`` is None if it never finished.

    Raises:
        ValueError: If grouping by stage and a task has none (see ``group_of``).
    """
    out: list[Payload] = []
    for task in tasks:
        name = group_of(task, by)
        if group is not None and name != group:
            continue
        for attempt in task.attempts.values():
            start = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START)
            if start is not None:
                finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
                out.append(Payload(name, start, finish))
    return out


def one_clock(events: Iterable[Event]) -> tuple[Status, str] | None:
    """Check that events can be subtracted from each other: all on one monotonic clock.

    Args:
        events: Payload events to compare.

    Returns:
        None if they share one clock; else the status and reason to report: ``not_collected``
        if one has no clock, ``invalid`` if they span several. The caller builds the result with
        its own scope.
    """
    clocks = {e.clock_id for e in events}
    if None in clocks:
        return Status.NOT_COLLECTED, "a payload event has no monotonic clock"
    if len(clocks) > 1:
        return (
            Status.INVALID,
            f"payload events span {len(clocks)} clocks: {sorted(map(str, clocks))}",
        )
    return None


def mono(event: Event) -> int:
    """The monotonic time of an event that passed ``one_clock``."""
    assert event.t_mono is not None  # one_clock rejects events without a clock
    return event.t_mono
