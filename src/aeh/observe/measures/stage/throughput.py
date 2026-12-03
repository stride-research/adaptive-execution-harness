"""Evaluations of a stage: how many were done, and how many per second."""

from __future__ import annotations

from collections.abc import Iterable

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.events.schema import Outcome
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.payloads import GroupBy, group_of
from aeh.observe.state.task import Task


@dataclass(frozen=True, config=ConfigDict(strict=True))
class EvaluationCounts:
    """What a stage did, counted by logical evaluation and by attempt, kept apart.

    Attributes:
        evaluations: Logical evaluations: one per task, however many attempts it took.
        completed: Evaluations with at least one completed attempt.
        failed: Evaluations with no completed attempt whose last attempt failed.
        cancelled: Evaluations with no completed attempt whose last attempt was cancelled.
        unfinished: Evaluations with no recorded outcome yet.
        attempts: Every attempt, retries included.
        failed_attempts: Attempts that failed, including ones a retry later redid.
    """

    evaluations: int
    completed: int
    failed: int
    cancelled: int
    unfinished: int
    attempts: int
    failed_attempts: int


def evaluation_counts(tasks: Iterable[Task], stage: str, by: GroupBy = "stage") -> EvaluationCounts:
    """Count a stage's evaluations and attempts.

    Definition: a logical evaluation is one task of the stage. It is *completed* if any of its
    attempts completed, else *failed* or *cancelled* by its last attempt, else *unfinished*.

    Interpretation: a task that failed and was retried successfully is one completed evaluation
    with two attempts and one failed attempt. Attempts and failures are reported next to the
    evaluations, never instead of them. The evaluation type is the stage.

    Example: four tasks, one of which needed a retry, give 4 evaluations and 5 attempts.

    Args:
        tasks: The run's tasks.
        stage: The pipeline stage, e.g. ``fold`` (or the worker name if none was recorded).
        by: ``stage`` (the default: ``stage`` names a pipeline stage, ``dock``) or ``sub_stage``
            (``stage`` names a worker, ``prescore``).

    Returns:
        The counts; zero evaluations for a stage with no tasks.
    """
    mine = [t for t in tasks if group_of(t, by) == stage]
    completed = failed = cancelled = unfinished = attempts = failed_attempts = 0
    for task in mine:
        outcomes = [a.outcome for _, a in sorted(task.attempts.items())]
        attempts += len(outcomes)
        failed_attempts += sum(1 for o in outcomes if o is Outcome.FAILED)
        if Outcome.COMPLETED in outcomes:
            completed += 1
        elif outcomes and outcomes[-1] is Outcome.FAILED:
            failed += 1
        elif outcomes and outcomes[-1] is Outcome.CANCELLED:
            cancelled += 1
        else:
            unfinished += 1
    return EvaluationCounts(
        len(mine), completed, failed, cancelled, unfinished, attempts, failed_attempts
    )


def throughput_per_s(
    tasks: Iterable[Task], stage: str, window: Measurement, by: GroupBy = "stage"
) -> Measurement:
    """Completed evaluations of a stage per second over a declared window.

    Definition: ``evaluation_counts(...).completed`` divided by the window's seconds. The window
    is a ``Measurement`` the caller declares, for example ``stage_execution_span_s`` or
    ``run_wall_s``.

    Interpretation: how fast the stage got work done, counting each logical evaluation once. Only
    comparable between runs when the work definition is held constant. Attempts and failures are
    in ``evaluation_counts``, not here. No completed evaluation is a real, measured zero. If the
    window is not available, neither is the throughput.

    Example: 2 completed evaluations over a 100 s window give 0.02 evaluations/s.

    Args:
        tasks: The run's tasks.
        stage: The pipeline stage (or the worker name if none was recorded).
        by: ``stage`` (the default: ``stage`` names a pipeline stage, ``dock``) or ``sub_stage``
            (``stage`` names a worker, ``prescore``).
        window: The time window, as a measurement; only a ``measured`` one is used.

    Returns:
        The throughput, or the reason there is none.
    """
    counts = evaluation_counts(tasks, stage, by)
    if counts.evaluations == 0:
        return gap(Status.NOT_COLLECTED, f"no tasks for {by} {stage}", "stage")
    if window.status is not Status.MEASURED or window.value is None:
        return gap(
            window.status,
            f"the window is unavailable: {window.reason or window.status.value}",
            "stage",
        )
    if window.value <= 0:
        return gap(Status.INVALID, f"the window is {window.value} s", "stage")
    return Measurement(
        Status.MEASURED,
        counts.completed / window.value,
        "evaluations/s",
        basis=window.basis,
        scope="stage",
    )
