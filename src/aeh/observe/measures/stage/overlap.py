"""Overlap between stages: time when payloads of at least two stages run together."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable

from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.payloads import mono, one_clock, payloads
from aeh.observe.state.task import Task


def cross_stage_overlap_s(tasks: Iterable[Task]) -> Measurement:
    """Time during which payloads of at least two different stages ran at once.

    Definition: the total time when the payloads of two or more stages were executing
    concurrently, wrappers excluded (only payload start to finish counts). Time is counted once,
    however many stages overlap.

    Interpretation: how much the stages really ran in parallel. Zero means the stages ran one
    after the other (S), as a measured zero: a stage finishing exactly when the next starts is not
    overlap. Several tasks of one stage running together are not cross-stage. If some attempt
    never finished, the overlap is an ``incomplete`` lower bound.

    Example: stage ``fold`` running 0 to 10 s and stage ``rosetta`` 5 to 15 s overlap 5.0 s. Add a
    third stage at 8 to 12 s and the time with two or more stages active is 5 to 12 s: 7.0 s.

    Args:
        tasks: The run's tasks.

    Returns:
        The overlap in seconds, or the reason there is none.
    """
    items = payloads(tasks)
    if not items:
        return gap(Status.NOT_COLLECTED, "no payload recorded", "run")
    events = [e for p in items for e in (p.start, p.finish) if e is not None]
    problem = one_clock(events)
    if problem is not None:
        return gap(*problem, scope="run")

    edges: list[tuple[int, int, str]] = []  # (time, +1 start / -1 finish, stage)
    for p in items:
        if p.finish is not None:
            edges.append((mono(p.start), 1, p.stage))
            edges.append((mono(p.finish), -1, p.stage))
    edges.sort(
        key=lambda e: (e[0], e[1])
    )  # at one instant finishes come first: touching is no overlap

    active: Counter[str] = Counter()
    overlap_ns, previous = 0, None
    for t, delta, stage in edges:
        if previous is not None and sum(1 for n in active.values() if n > 0) >= 2:
            overlap_ns += t - previous
        active[stage] += delta
        previous = t

    unfinished = sum(1 for p in items if p.finish is None)
    if unfinished:
        reason = f"{unfinished} of {len(items)} attempts never finished: a lower bound"
        return gap(Status.INCOMPLETE, reason, "run", overlap_ns / 1e9 if edges else None)
    return Measurement(Status.MEASURED, overlap_ns / 1e9, "s", basis="monotonic", scope="run")
