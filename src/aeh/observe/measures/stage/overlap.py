"""Overlap between stages: time when payloads of at least two stages run together."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable

from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.intervals import NS_PER_S
from aeh.observe.measures.utils.payloads import GroupBy, mono, one_clock, payloads
from aeh.observe.state.task import Task


def cross_stage_overlap_s(tasks: Iterable[Task], by: GroupBy = "stage") -> Measurement:
    """Time during which payloads of at least two different stages ran at once.

    Definition: the total time when the payloads of two or more stages were executing
    concurrently, wrappers excluded (only payload start to finish counts). Time is counted once,
    however many stages overlap.

    Interpretation: how much the stages really ran in parallel. Zero means the stages ran one
    after the other (S), as a measured zero: a stage finishing exactly when the next starts is not
    overlap. Several tasks of one stage running together are not cross-stage. If some attempt
    never finished, the overlap is an ``incomplete`` lower bound. With ``by="sub_stage"`` the same
    is computed between workers (``prescore`` running next to ``dock_setup`` counts).

    Example: stage ``fold`` running 0 to 10 s and stage ``rosetta`` 5 to 15 s overlap 5.0 s. Add a
    third stage at 8 to 12 s and the time with two or more stages active is 5 to 12 s: 7.0 s.

    Args:
        tasks: The run's tasks.
        by: Overlap between ``stage``s (the default) or between ``sub_stage``s.

    Returns:
        The overlap in seconds, or the reason there is none.
    """
    items = payloads(tasks, by=by)
    if not items:
        return gap(Status.NOT_COLLECTED, "no payload recorded", "run")
    events = [e for p in items for e in (p.start, p.finish) if e is not None]
    clock_error = one_clock(events)
    if clock_error is not None:
        return gap(*clock_error, scope="run")

    # Each finished payload becomes two edges: its start adds 1 to its group's running count and
    # its finish takes 1 away. For fold 0-10 s and rosetta 5-15 s the edges are
    #   (0, +1, fold)  (5, +1, rosetta)  (10, -1, fold)  (15, -1, rosetta)
    edges: list[tuple[int, int, str]] = []  # (time, +1 start / -1 finish, group)
    for p in items:
        if p.finish is not None:
            edges.append((mono(p.start), 1, p.group))
            edges.append((mono(p.finish), -1, p.group))
    # Sort by time, then by delta: at one instant a finish (-1) comes before a start (+1), so a
    # stage ending exactly when another starts is not counted as running with it.
    edges.sort(key=lambda e: (e[0], e[1]))

    # Walk the edges in order. `active` counts how many payloads of each group are running.
    # Between the previous edge and this one nothing changed, so if two or more groups were
    # running over that stretch, the whole stretch is overlap.
    active: Counter[str] = Counter()
    overlap_ns, previous = 0, None
    for t, delta, group in edges:
        groups_running = sum(1 for n in active.values() if n > 0)
        if previous is not None and groups_running >= 2:
            overlap_ns += t - previous
        active[group] += delta
        previous = t

    unfinished = sum(1 for p in items if p.finish is None)
    if unfinished:
        reason = f"{unfinished} of {len(items)} attempts never finished: a lower bound"
        return gap(Status.INCOMPLETE, reason, "run", overlap_ns / NS_PER_S if edges else None)
    return Measurement(Status.MEASURED, overlap_ns / NS_PER_S, "s", basis="monotonic", scope="run")
