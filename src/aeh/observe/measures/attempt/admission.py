"""Admission timing: waiting for permission to start, and dispatching once admitted (H and D)."""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.status import Measurement
from aeh.observe.measures.utils.attempt_points import admission_missing, between
from aeh.observe.state.task import Attempt


def ready_wait_s(attempt: Attempt, config: str | None) -> Measurement:
    """Time a ready task waited for permission to start.

    Definition: ``admitted`` minus ``ready``. ``ready`` is AsyncFlow's (all dependencies done);
    ``admitted`` is the Coordinator's (it allowed the task to start).

    Interpretation: waiting caused by policy or capacity after the task could already run, for
    example a limit on work in flight. Not all waiting is overhead: a task held back on purpose is
    waiting, not slow. There is no admission step in S and A, so there it is ``not_applicable``.

    Example: ``ready`` at 1.0 s and ``admitted`` at 3.0 s give 2.0 s in H. In S the same attempt
    gives ``not_applicable``.

    Args:
        attempt: The attempt.
        config: The run's configuration letter from the manifest (``S``, ``A``, ``H``, ``D``), or
            None if unknown. It decides whether a missing ``admitted`` event is ``not_applicable``
            (S, A) or ``not_collected`` (H, D, unknown).

    Returns:
        The waiting seconds, or the reason there is none.
    """
    admitted = attempt.aeh_lifecycle.get(TaskEvent.ADMITTED)
    if admitted is None:
        return admission_missing(config)
    return between(attempt.af_lifecycle.get(TaskEvent.READY), admitted, "ready", "admitted")


def dispatch_delay_s(attempt: Attempt, config: str | None) -> Measurement:
    """Time between being admitted and being handed to the backend.

    Definition: ``submitted`` minus ``admitted``. ``admitted`` is the Coordinator's;
    ``submitted`` is AsyncFlow handing the task to the execution backend.

    Interpretation: how long the harness and AsyncFlow take to dispatch an admitted task. It ends
    when the task is handed over, not when it starts running (that is ``pre_start_delay_s``). There
    is no admission step in S and A, so there it is ``not_applicable``.

    Example: ``admitted`` at 3.0 s and ``submitted`` at 3.5 s give 0.5 s in H.

    Args:
        attempt: The attempt.
        config: The run's configuration letter from the manifest, or None if unknown. See
            ``ready_wait_s``.

    Returns:
        The delay in seconds, or the reason there is none.
    """
    admitted = attempt.aeh_lifecycle.get(TaskEvent.ADMITTED)
    if admitted is None:
        return admission_missing(config)
    return between(admitted, attempt.af_lifecycle.get(TaskEvent.SUBMITTED), "admitted", "submitted")
