"""Result timing: the spec's result metrics (H and D) and their every-configuration versions."""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.attempt._points import between, result_point
from aeh.observe.measures.status import Measurement
from aeh.observe.state.task import Attempt


def result_return_delay_s(attempt: Attempt, config: str | None) -> Measurement:
    """Time between the payload finishing and the parent having its validated result.

    Definition: ``result_available`` minus ``payload_finish``. ``result_available`` is written by
    the Coordinator, in H and D, once it has validated the result.

    Interpretation: how long the result takes to travel back and be validated. It exists only in H
    and D, only for an attempt that produced a result, and only when the worker and the parent are
    on one clock: results from another host give ``invalid``, never a clamped number. In S and A
    there is no validation step, so it is ``not_applicable``; ``payload_to_terminal_s`` is the
    version defined in every configuration.

    Example: ``payload_finish`` at 15.0 s and ``result_available`` at 15.5 s give 0.5 s in H, exact.
    The same attempt in S gives ``not_applicable``.

    Args:
        attempt: The attempt.
        config: The run's configuration letter from the manifest, or None if unknown. It decides
            whether a missing ``result_available`` is ``not_applicable`` (S, A) or
            ``not_collected`` (H, D, unknown).

    Returns:
        The delay in seconds, or the reason there is none.
    """
    result = result_point(attempt, config, "payload_to_terminal_s")
    if isinstance(result, Measurement):
        return result
    return between(
        attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH),
        result,
        "payload_finish",
        "result_available",
    )


def attempt_e2e_s(attempt: Attempt, config: str | None) -> Measurement:
    """Time from submission to the parent having the attempt's validated result.

    Definition: ``result_available`` minus ``submitted``. Only for an attempt that produced a
    result, and only where the Coordinator writes ``result_available`` (H and D).

    Interpretation: what the caller waited for this attempt once it was handed to the backend. It
    is the sum of ``pre_start_delay_s``, ``payload_wall_s`` and ``result_return_delay_s``, plus any
    small gap the events do not cover. It is not the payload time. A failed attempt has no result,
    and S and A have no ``result_available``; ``time_to_terminal_s`` covers both.

    Example: ``submitted`` at 0.0 s and ``result_available`` at 15.2 s give 15.2 s in H: 5.0 s of
    pre-start delay, 10.0 s of payload and 0.2 s of return.

    Args:
        attempt: The attempt.
        config: The run's configuration letter from the manifest, or None if unknown. See
            ``result_return_delay_s``.

    Returns:
        The end-to-end seconds, or the reason there is none.
    """
    result = result_point(attempt, config, "time_to_terminal_s")
    if isinstance(result, Measurement):
        return result
    return between(
        attempt.af_lifecycle.get(TaskEvent.SUBMITTED), result, "submitted", "result_available"
    )


def payload_to_terminal_s(attempt: Attempt) -> Measurement:
    """Time between the payload finishing and the parent recording the attempt's end.

    Definition: the Handle's ``terminal`` minus ``payload_finish``, both AEH events on one clock.

    Interpretation: how long the parent took to notice that the payload was done, whatever the
    outcome. It is the version of ``result_return_delay_s`` that exists in every configuration, so
    it can be compared between S, A, H and D. It is not a validation delay: in H and D the
    Coordinator's ``result_available`` may come before the terminal. Events from different hosts
    give ``invalid``.

    Example: ``payload_finish`` at 15.0 s and ``terminal`` at 15.2 s give 0.2 s, exact. A terminal
    at exactly 15.0 s gives a real, measured 0.0 s.

    Args:
        attempt: The attempt.

    Returns:
        The seconds from payload finish to terminal, or the reason there is none.
    """
    points = attempt.aeh_lifecycle
    return between(
        points.get(TaskEvent.PAYLOAD_FINISH),
        points.get(TaskEvent.TERMINAL),
        "payload_finish",
        "terminal",
    )


def time_to_terminal_s(attempt: Attempt) -> Measurement:
    """Time from submission to the attempt's recorded end, whatever the outcome.

    Definition: the Handle's ``terminal`` minus ``submitted``. Unlike ``attempt_e2e_s`` it counts
    failures and cancellations too, and it exists in every configuration.

    Interpretation: how long an attempt took to end, kept visible even when it produced nothing.
    A failed attempt that ran for 8 s still cost 8 s, which is why failures are never dropped from
    the accounting.

    Example: ``submitted`` at 0.0 s and a failed ``terminal`` at 8.0 s give 8.0 s.

    Args:
        attempt: The attempt.

    Returns:
        The seconds to the terminal outcome, or the reason there is none.
    """
    return between(
        attempt.af_lifecycle.get(TaskEvent.SUBMITTED),
        attempt.aeh_lifecycle.get(TaskEvent.TERMINAL),
        "submitted",
        "terminal",
    )
