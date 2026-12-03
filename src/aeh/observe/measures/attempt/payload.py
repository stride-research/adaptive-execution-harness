"""Payload timing: how long the science function ran."""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.status import Measurement
from aeh.observe.measures.utils.attempt_points import between
from aeh.observe.state.task import Attempt


def payload_wall_s(attempt: Attempt) -> Measurement:
    """Elapsed time of the scientific payload, for this attempt.

    Definition: ``payload_finish`` minus ``payload_start``, both written by the worker.

    Interpretation: how long the science function ran. Elapsed time, not CPU time: a payload
    waiting on a subprocess or on a GPU counts as running. It excludes queueing, launch and the
    return of the result, which are the other metrics here. An attempt that raised still has a
    payload time, up to the moment it raised.

    Example: ``payload_start`` at 5.0 s and ``payload_finish`` at 15.0 s give 10.0 s, exact
    (``monotonic``). With no ``payload_finish`` (the worker was killed) the result is
    ``incomplete``.

    Args:
        attempt: The attempt.

    Returns:
        The payload's elapsed seconds, or the reason there is none.
    """
    points = attempt.aeh_lifecycle
    return between(
        points.get(TaskEvent.PAYLOAD_START),
        points.get(TaskEvent.PAYLOAD_FINISH),
        "payload_start",
        "payload_finish",
    )
