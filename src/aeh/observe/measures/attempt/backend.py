"""Backend timing: how long the backend took to start a submitted task."""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.attempt._points import between
from aeh.observe.measures.status import Measurement
from aeh.observe.state.task import Attempt


def pre_start_delay_s(attempt: Attempt) -> Measurement:
    """Time between submission and the backend starting the task.

    Definition: ``backend_started`` minus ``submitted``, both AsyncFlow's.

    Interpretation: the backend's queue and launch delay. It is **not** pure framework overhead:
    it includes waiting for a free worker and starting the process. The old collector called this
    "framework cost", which the spec corrects. A backend that reports RUNNING when it accepts the
    task (the Batch pool) makes this near zero, with the real wait hidden before ``payload_start``.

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
