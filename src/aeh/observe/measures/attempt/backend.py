"""Backend timing: how long the backend took to start a submitted task."""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.status import Measurement
from aeh.observe.measures.utils.attempt_points import between
from aeh.observe.state.task import Attempt


def pre_start_delay_s(attempt: Attempt) -> Measurement:
    """Time between submission and the backend starting the task.

    Definition: ``backend_started`` minus ``submitted``, both AsyncFlow's.

    Interpretation: the backend's queue and launch delay. It is **not** pure framework overhead:
    it includes waiting for a free worker and starting the process. The old collector called this
    "framework cost", which the spec corrects. A backend that reports RUNNING when it accepts the
    task (the Batch pool) makes this near zero; the real wait then shows up in ``launch_delay_s``.

    Example: ``submitted`` at 0.0 s and ``backend_started`` at 5.0 s give 5.0 s (``wall_clock``,
    since AsyncFlow has no monotonic clock). An attempt never started has ``incomplete``.

    Args:
        attempt: The attempt.

    Returns:
        The delay in seconds, or the reason there is none.
    """
    points = attempt.af_lifecycle
    return between(
        points.get(TaskEvent.SUBMITTED),
        points.get(TaskEvent.BACKEND_STARTED),
        "submitted",
        "backend_started",
    )


def launch_delay_s(attempt: Attempt) -> Measurement:
    """Time between the backend reporting a task started and its payload beginning.

    Definition: ``payload_start`` (the worker's) minus ``backend_started`` (AsyncFlow's).

    Interpretation: the worker getting going: unpickling the task, importing, setting up. On a
    backend that reports RUNNING when it accepts the task (the Batch pool), it also holds the wait
    for a free worker. With ``pre_start_delay_s`` it covers everything between submission and the
    first line of science. It mixes AsyncFlow's wall clock with the worker's, so ``basis`` is
    ``wall_clock``; a RUNNING notice that reaches the parent after the payload has already begun
    would give a negative time, which is ``invalid`` and never clamped to zero.

    Example: ``backend_started`` at 5.0 s and ``payload_start`` at 5.4 s give 0.4 s. An attempt
    whose payload never started is ``incomplete``.

    Args:
        attempt: The attempt.

    Returns:
        The delay in seconds, or the reason there is none.
    """
    return between(
        attempt.af_lifecycle.get(TaskEvent.BACKEND_STARTED),
        attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START),
        "backend_started",
        "payload_start",
    )
