"""Payload points of every attempt (shared by stage and capacity metrics) and a one-clock check."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Literal, NamedTuple

from aeh.observe.events.schema import Event, TaskEvent
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.state.task import Task


def stage_of(task: Task) -> str:
    """The stage a task counts under: its pipeline stage, or its worker's name if none recorded."""
    return task.pipeline_stage or task.stage


class Payload(NamedTuple):
    """One attempt's payload: the stage it belongs to and its two worker events."""

    stage: str
    start: Event
    finish: Event | None


def payloads(tasks: Iterable[Task], stage: str | None = None) -> list[Payload]:
    """Every attempt that started its payload, optionally only those of one stage.

    Args:
        tasks: The run's tasks.
        stage: Keep only this stage, or None for all.

    Returns:
        One entry per attempt with a ``payload_start``; ``finish`` is None if it never finished.
    """
    out: list[Payload] = []
    for task in tasks:
        if stage is not None and stage_of(task) != stage:
            continue
        for attempt in task.attempts.values():
            start = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START)
            if start is not None:
                out.append(
                    Payload(
                        stage_of(task), start, attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
                    )
                )
    return out


def unavailable(
    status: Status, reason: str, scope: Literal["stage", "run"], value: float | None = None
) -> Measurement:
    """A value that is not plain ``measured``; a lower bound if ``value`` is given."""
    if value is None:
        return Measurement(status, reason=reason, scope=scope)
    return Measurement(status, value, "s", reason, "monotonic", scope)


def one_clock(events: Iterable[Event], scope: Literal["stage", "run"]) -> Measurement | None:
    """Check that events can be compared: all on one monotonic clock.

    Args:
        events: Payload events to compare.
        scope: What the caller measures, for the returned value.

    Returns:
        None if they share one clock; else why they cannot be compared (``not_collected`` if one
        has no clock, ``invalid`` if they span several).
    """
    clocks = {e.clock_id for e in events}
    if None in clocks:
        return unavailable(Status.NOT_COLLECTED, "a payload event has no monotonic clock", scope)
    if len(clocks) > 1:
        return unavailable(
            Status.INVALID,
            f"payload events span {len(clocks)} clocks: {sorted(map(str, clocks))}",
            scope,
        )
    return None


def mono(event: Event) -> int:
    """The monotonic time of an event that passed ``one_clock``."""
    assert event.t_mono is not None  # one_clock rejects events without a clock
    return event.t_mono
