"""Execution span of a stage: first payload start to last payload finish."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import replace

from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.intervals import interval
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
