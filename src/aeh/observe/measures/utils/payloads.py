"""Payload points of every attempt (shared by stage and capacity metrics) and a one-clock check."""

from __future__ import annotations

from collections.abc import Iterable
from typing import NamedTuple

from aeh.observe.events.schema import Event, TaskEvent
from aeh.observe.measures.status import Status
from aeh.observe.state.task import Task


def stage_of(task: Task) -> str:
    """The stage a task counts under: its pipeline stage, or its sub-stage if none was recorded."""
    return task.stage or task.sub_stage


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
