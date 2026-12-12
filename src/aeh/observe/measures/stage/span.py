"""Elapsed time of a stage: its span (gaps included) and its busy time (gaps excluded)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import replace

from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.intervals import NS_PER_S, interval
from aeh.observe.measures.utils.payloads import GroupBy, mono, one_clock, payloads
from aeh.observe.state.task import Task


def stage_execution_span_s(tasks: Iterable[Task], group: str, by: GroupBy = "stage") -> Measurement:
    """Elapsed time of a stage's execution, gaps included.

    Definition: the last ``payload_finish`` minus the first ``payload_start`` over every attempt
    of the stage, retries included.

    Interpretation: how long the stage was executing from the first payload to the last, with any
    idle gaps between tasks inside it. It is elapsed time, not cost (that is
    ``stage_task_seconds``). Spans of different stages overlap in A, H and D, so **never add them
    to get a makespan**. If some attempt never finished, the span is an ``incomplete`` lower
    bound.

    Example: two tasks of the stage running together from 0 s to 10 s give 10.0 s. Tasks at 0 to
    2 s and 8 to 10 s give 10.0 s too, with the gap included.

    Args:
        tasks: The run's tasks.
        group: The pipeline stage (``dock``), or with ``by="sub_stage"`` the worker (``prescore``).
        by: Whether ``group`` names a ``stage`` (the default) or a ``sub_stage``.

    Returns:
        The span in seconds, or the reason there is none.
    """
    items = payloads(tasks, group, by)
    if not items:
        return gap(Status.NOT_COLLECTED, f"no payload recorded for {by} {group}", "stage")
    starts = [p.start for p in items]
    finishes = [p.finish for p in items if p.finish is not None]
    clock_error = one_clock(starts + finishes)
    if clock_error is not None:
        return gap(*clock_error, scope="stage")
    if not finishes:
        return gap(Status.INCOMPLETE, f"no attempt of {by} {group} finished its payload", "stage")
    span = replace(interval(min(starts, key=mono), max(finishes, key=mono)), scope="stage")
    unfinished = len(items) - len(finishes)
    if unfinished and span.status is Status.MEASURED:
        return replace(
            span,
            status=Status.INCOMPLETE,
            reason=f"{unfinished} of {len(items)} attempts never finished: a lower bound",
        )
    return span


def stage_busy_s(tasks: Iterable[Task], group: str, by: GroupBy = "stage") -> Measurement:
    """Time at least one of a stage's payloads was running.

    Definition: the length of the union of the stage's payload intervals (payload_start to
    payload_finish of every attempt, retries included); time is counted once however many of its
    payloads run together.

    Interpretation: how long the stage was actually active. Unlike ``stage_execution_span_s`` it
    leaves out the gaps between the stage's tasks, so it keeps its meaning when stages overlap (A,
    H, D) and a stage's tasks are spread across the run. It is elapsed time, not cost (that is
    ``stage_task_seconds``). If some attempt never finished, it is an ``incomplete`` lower bound.

    Example: tasks at 0 to 2 s and 8 to 10 s give 4.0 s (their span is 10.0 s); two tasks running
    together from 0 s to 10 s give 10.0 s.

    Args:
        tasks: The run's tasks.
        group: The pipeline stage (``dock``), or with ``by="sub_stage"`` the worker (``prescore``).
        by: Whether ``group`` names a ``stage`` (the default) or a ``sub_stage``.

    Returns:
        The busy time in seconds, or the reason there is none.
    """
    items = payloads(tasks, group, by)
    if not items:
        return gap(Status.NOT_COLLECTED, f"no payload recorded for {by} {group}", "stage")
    done = [(p.start, p.finish) for p in items if p.finish is not None]
    clock_error = one_clock([e for pair in done for e in pair] + [p.start for p in items])
    if clock_error is not None:
        return gap(*clock_error, scope="stage")
    if not done:
        return gap(Status.INCOMPLETE, f"no attempt of {by} {group} finished its payload", "stage")
    total_ns, end = 0, None
    for start, finish in sorted(((mono(s), mono(f)) for s, f in done)):
        if end is None or start > end:  # a new stretch of activity
            total_ns += finish - start
            end = finish
        elif finish > end:  # overlaps the current stretch: count only the extension
            total_ns += finish - end
            end = finish
    busy_s = total_ns / NS_PER_S
    unfinished = len(items) - len(done)
    if unfinished:
        reason = f"{unfinished} of {len(items)} attempts never finished: a lower bound"
        return Measurement(Status.INCOMPLETE, busy_s, "s", reason, "monotonic", "stage")
    return Measurement(Status.MEASURED, busy_s, "s", basis="monotonic", scope="stage")
