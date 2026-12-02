"""Offline path: fold a run's events into tasks with ``Task.apply``."""

from __future__ import annotations

from collections.abc import Iterable

from aeh.contract.ids import TaskId
from aeh.observe.events.schema import FOREIGN_SOURCES, Event
from aeh.observe.measures.intervals import order
from aeh.observe.state.task import Task, owner


def fold(events: Iterable[Event]) -> dict[TaskId, Task]:
    """Fold events from any number of files into one ``Task`` per task id.

    AEH-written task events are applied in clock order, which needs them all on one clock
    (single node). Foreign events are applied after them; their position does not change the
    result. Events that belong to no AEH attempt are skipped.

    Args:
        events: Events as read from a run's bundle, in any order.

    Returns:
        The tasks, by id.

    Raises:
        ValueError: If AEH task events span more than one clock, so their order is unknown.
        IllegalTransition: If an AEH-written event breaks a task's lifecycle.
    """
    aeh: list[Event] = []
    foreign: list[Event] = []
    for ev in events:
        if owner(ev) is not None:
            (foreign if ev.source in FOREIGN_SOURCES else aeh).append(ev)

    groups = order(aeh)
    if len(groups) > 1:
        raise ValueError(
            f"AEH task events span {len(groups)} clocks or unclocked processes "
            f"({sorted(groups)}); folding needs them on one clock"
        )
    ordered = next(iter(groups.values()), [])

    tasks: dict[TaskId, Task] = {}
    for ev in [*ordered, *foreign]:
        attempt = owner(ev)
        assert attempt is not None  # filtered above
        task = tasks.get(attempt.task)
        if task is None:
            task = tasks[attempt.task] = Task(attempt.task)
        task.apply(ev)
    return tasks
