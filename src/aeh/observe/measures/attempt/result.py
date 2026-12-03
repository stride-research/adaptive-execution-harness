"""Result timing: how the payload's result got back, and the attempt's total time."""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.attempt._points import between, gap, result_point
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.state.task import Attempt


def result_return_delay_s(attempt: Attempt) -> Measurement:
    """Time between the payload finishing and the parent having its result.

    Definition: the moment the parent has the result minus ``payload_finish``. That moment is
    ``result_available`` where the Coordinator writes it (H, D), else the Handle's ``terminal``
    with outcome ``completed`` (S, A, where nothing validates the result first).

    Interpretation: how long the result takes to travel back and be noticed. Only for an attempt
    that produced a result; a failed or cancelled attempt is ``not_applicable``. It needs the worker
    and the parent on one clock: results from another host give ``invalid`` and are never clamped.

    Example: ``payload_finish`` at 15.0 s and the parent having the result at 15.2 s give 0.2 s,
    exact. A result at exactly 15.0 s gives a real, measured 0.0 s.

    Args:
        attempt: The attempt.

    Returns:
        The delay in seconds, or the reason there is none.
    """
    result = result_point(attempt)
    if isinstance(result, Measurement):
        return result
    return between(
        attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH),
        result,
        "payload_finish",
        "result_available",
    )


def attempt_e2e_s(attempt: Attempt) -> Measurement:
    """Time from submission to the parent having the attempt's result.

    Definition: the moment the parent has the result (see ``result_return_delay_s``) minus
    ``submitted``. Only for an attempt that produced a result.

    Interpretation: what the caller waited for this attempt, once it was handed to the backend. It
    is the sum of ``pre_start_delay_s``, ``payload_wall_s`` and ``result_return_delay_s`` (plus
    any small gap the events do not cover). It is not the payload time. A failed attempt has no
    result, so its time is reported under its own name, ``time_to_terminal_s``.

    Example: ``submitted`` at 0.0 s and the result in the parent at 15.2 s give 15.2 s, which is
    5.0 s of pre-start delay, 10.0 s of payload and 0.2 s of return.

    Args:
        attempt: The attempt.

    Returns:
        The end-to-end seconds, or the reason there is none. A failed attempt is
        ``not_applicable`` and points to ``time_to_terminal_s``.
    """
    result = result_point(attempt)
    if isinstance(result, Measurement):
        if result.status is Status.NOT_APPLICABLE:
            return gap(Status.NOT_APPLICABLE, f"{result.reason}; see time_to_terminal_s")
        return result
    return between(
        attempt.af_lifecycle.get(TaskEvent.SUBMITTED), result, "submitted", "result_available"
    )


def time_to_terminal_s(attempt: Attempt) -> Measurement:
    """Time from submission to the attempt's recorded end, whatever the outcome.

    Definition: the Handle's ``terminal`` minus ``submitted``. Unlike ``attempt_e2e_s`` it counts
    failures and cancellations too.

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
