"""Payload seconds of a stage, added up, and how many of them were spent on retries."""

from __future__ import annotations

from collections.abc import Iterable

from aeh.observe.measures.attempt.payload import payload_wall_s
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.payloads import GroupBy, group_of
from aeh.observe.state.task import Task


def _sum(parts: list[Measurement], what: str) -> Measurement:
    """Add up per-attempt payload times, as a lower bound if some attempt has none.

    Args:
        parts: ``payload_wall_s`` of each attempt.
        what: What is being summed, for the reason.

    Returns:
        ``measured`` if every attempt has a payload time; ``invalid`` if any is invalid;
        ``not_collected`` if none was recorded; else ``incomplete`` with the sum so far.
    """
    if any(p.status is Status.INVALID for p in parts):
        return gap(Status.INVALID, f"an attempt of {what} has an invalid payload time", "stage")
    seconds = [p.value for p in parts if p.status is Status.MEASURED and p.value is not None]
    total = float(sum(seconds))
    if len(seconds) == len(parts):
        return Measurement(Status.MEASURED, total, "s", basis="monotonic", scope="stage")
    if all(p.status is Status.NOT_COLLECTED for p in parts):
        return gap(Status.NOT_COLLECTED, f"no payload recorded for {what}", "stage")
    missing = len(parts) - len(seconds)
    return gap(
        Status.INCOMPLETE,
        f"{missing} of {len(parts)} attempts of {what} have no complete payload time",
        "stage",
        total if seconds else None,
    )


def stage_task_seconds(tasks: Iterable[Task], stage: str, by: GroupBy = "stage") -> Measurement:
    """Payload seconds a stage used, added over every attempt.

    Definition: the sum of ``payload_wall_s`` over every attempt of every task of the stage,
    retries included.

    Interpretation: the stage's cost in payload time. It is additive across tasks and **not** the
    stage's elapsed time: two 10 s tasks running together are 20 task-seconds but a 10 s span. A
    failed attempt that ran 6 s before a retry that ran 10 s counts 16 s, so no cost is hidden. If
    some attempt has no complete payload time (a killed worker), the sum is an ``incomplete``
    lower bound.

    Example: two tasks of the stage, each with a 10 s payload, give 20.0 s.

    Args:
        tasks: The run's tasks.
        stage: The pipeline stage, e.g. ``fold`` (or the worker name if none was recorded).
        by: ``stage`` (the default: ``stage`` names a pipeline stage, ``dock``) or ``sub_stage``
            (``stage`` names a worker, ``prescore``).

    Returns:
        The payload seconds, or the reason there is none.
    """
    mine = [t for t in tasks if group_of(t, by) == stage]
    if not mine:
        return gap(Status.NOT_COLLECTED, f"no tasks for {by} {stage}", "stage")
    return _sum([payload_wall_s(a) for t in mine for a in t.attempts.values()], f"{by} {stage}")


def stage_retry_task_seconds(
    tasks: Iterable[Task], stage: str, by: GroupBy = "stage"
) -> Measurement:
    """Payload seconds a stage spent on retries (attempt 2 and later).

    Definition: the sum of ``payload_wall_s`` over the attempts of the stage that are not a
    task's first.

    Interpretation: how much of ``stage_task_seconds`` went to doing work again. With no retry
    it is a real, measured zero. The failed first attempts that caused the retries stay in
    ``stage_task_seconds``; this only identifies the second attempts' share.

    Example: a task whose first attempt ran 6 s and failed and whose retry ran 10 s gives 10.0 s,
    against 16.0 s from ``stage_task_seconds``.

    Args:
        tasks: The run's tasks.
        stage: The pipeline stage (or the worker name if none was recorded).
        by: ``stage`` (the default: ``stage`` names a pipeline stage, ``dock``) or ``sub_stage``
            (``stage`` names a worker, ``prescore``).

    Returns:
        The retry payload seconds, or the reason there is none.
    """
    mine = [t for t in tasks if group_of(t, by) == stage]
    if not mine:
        return gap(Status.NOT_COLLECTED, f"no tasks for {by} {stage}", "stage")
    retries = [payload_wall_s(a) for t in mine for k, a in t.attempts.items() if k >= 2]
    if not retries:
        return Measurement(Status.MEASURED, 0.0, "s", basis="monotonic", scope="stage")
    return _sum(retries, f"{by} {stage} retries")
