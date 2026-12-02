"""Offline path: rebuild every task of a run from its events, with ``Task.apply``."""

from __future__ import annotations

from collections.abc import Iterable

from aeh.contract.ids import TaskId
from aeh.observe.events.schema import FOREIGN_SOURCES, Event
from aeh.observe.state.task import Task, owner


def rebuild_tasks(events: Iterable[Event]) -> dict[TaskId, Task]:
    """Rebuild one ``Task`` per task id from a run's events.

    Example: the Handle's file ``fortran-4242.jsonl`` and a worker's ``fortran-4300.jsonl``, read
    one after the other, give ``{TaskId("t-fold-dock1-3"): Task(...), ...}``.

    Args:
        events: Events from any number of files, in any order.

    Returns:
        The tasks, by id.

    Raises:
        ValueError: If AEH events lack a monotonic clock or span more than one clock, so the
            order they happened in is unknown.
        IllegalTransition: If an AEH-written event breaks a task's lifecycle.
    """
    # 1. Keep the events that belong to an AEH attempt, split by writer.
    aeh: list[Event] = []
    foreign: list[Event] = []
    for ev in events:
        if owner(ev) is None:
            continue  # resource samples, run events, AsyncFlow calls without our label
        if ev.source in FOREIGN_SOURCES:
            foreign.append(ev)
        else:
            aeh.append(ev)

    # 2. Put AEH events in the order they happened. Only one clock can say that (one node).
    clocks = {ev.clock_id for ev in aeh}
    if None in clocks:
        raise ValueError("an AEH task event has no monotonic clock")
    if len(clocks) > 1:
        raise ValueError(f"AEH task events span {len(clocks)} clocks: {sorted(map(str, clocks))}")
    aeh.sort(key=_when)

    # 3. Apply them. AsyncFlow events go last: they are never checked, so position changes nothing.
    tasks: dict[TaskId, Task] = {}
    for ev in aeh + foreign:
        attempt = owner(ev)
        assert attempt is not None  # step 1 kept only events with an owner
        if attempt.task not in tasks:
            tasks[attempt.task] = Task(id=attempt.task)
        tasks[attempt.task].apply(ev)
    return tasks


def _when(ev: Event) -> tuple[int, str, int, int]:
    """Sort key for events on one clock; ties broken by process and its event counter.

    Args:
        ev: An AEH event with a monotonic time.

    Returns:
        ``(t_mono, host, pid, counter)``.
    """
    assert ev.t_mono is not None  # checked by the caller
    return (ev.t_mono, ev.host, ev.pid, ev.counter)
