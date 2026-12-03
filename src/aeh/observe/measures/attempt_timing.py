"""Timing metrics of one attempt: where its time went between submission and the result.

Each function takes an ``Attempt`` (see ``aeh.observe.state.task``) and returns a ``Measurement``
with ``scope="attempt"``. They are pure: the same attempt always gives the same answer.

One attempt, with every point these functions use (times in seconds from the start of the run)::

    t=0.0   submitted         AsyncFlow, wall clock
    t=5.0   backend_started   AsyncFlow, wall clock
    t=5.0   payload_start     the worker, monotonic
    t=15.0  payload_finish    the worker, monotonic
    t=15.2  terminal          the Handle, monotonic: the parent has the result

    pre_start_delay_s     = 5.0    backend_started - submitted
    payload_wall_s        = 10.0   payload_finish - payload_start
    result_return_delay_s = 0.2    result in the parent - payload_finish
    attempt_e2e_s         = 15.2   result in the parent - submitted   (= 5.0 + 10.0 + 0.2)

Which clock a value used is in ``basis``. Two worker events are exact (``monotonic``). Anything
involving an AsyncFlow event falls back to wall time on the same host (``wall_clock``), because
AsyncFlow stamps no monotonic clock. Events from different hosts give ``invalid``.

How a value can be missing, the same in every function here:

* ``not_collected``: the first point was never recorded (no worker events, no AsyncFlow events).
* ``incomplete``: the first point exists but the last does not, so the attempt never got there
  (for example a worker that was killed has a ``payload_start`` and no ``payload_finish``).
* ``not_applicable``: the quantity does not exist for this attempt (no result for a failure, no
  admission step in S and A).
* ``invalid``: both points exist but cannot be subtracted (two clocks, or time running backwards).
"""

from __future__ import annotations

from dataclasses import replace

from aeh.observe.events.schema import Event, Outcome, TaskEvent
from aeh.observe.measures.intervals import interval
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.state.task import Attempt

# Configurations with no admission step: only the Coordinator admits, and only in H and D.
_NO_ADMISSION = frozenset({"S", "A"})


def _gap(status: Status, reason: str) -> Measurement:
    """A value that is not available, scoped to the attempt."""
    return Measurement(status, reason=reason, scope="attempt")


def _between(start: Event | None, end: Event | None, start_name: str, end_name: str) -> Measurement:
    """The time from one recorded point to another, or why it cannot be given.

    Args:
        start: The earlier point, or None if it was not recorded.
        end: The later point, or None if it was not recorded.
        start_name: What ``start`` is called, for the reason.
        end_name: What ``end`` is called, for the reason.

    Returns:
        ``not_collected`` without ``start``, ``incomplete`` with ``start`` but no ``end``, else
        the interval between them (which may be ``invalid``), scoped to the attempt.
    """
    if start is None:
        return _gap(Status.NOT_COLLECTED, f"{start_name} was not recorded")
    if end is None:
        return _gap(Status.INCOMPLETE, f"{end_name} was not recorded: the attempt never reached it")
    return replace(interval(start, end), scope="attempt")


def _result_point(attempt: Attempt) -> Event | Measurement:
    """The moment the parent had the attempt's result, or why there is none.

    The Coordinator writes ``result_available`` in H and D, after validating the result. In S and
    A there is no such step: the Handle's ``terminal`` with outcome ``completed`` is the moment the
    parent has the result, so that is used.

    Args:
        attempt: The attempt.

    Returns:
        The event, or a ``Measurement`` saying there is no result: ``not_applicable`` for a failed
        or cancelled attempt, ``incomplete`` when no outcome was recorded.
    """
    available = attempt.aeh_lifecycle.get(TaskEvent.RESULT_AVAILABLE)
    if available is not None:
        return available
    outcome = attempt.outcome
    if outcome is None:
        return _gap(Status.INCOMPLETE, "no result_available or terminal was recorded")
    if outcome is not Outcome.COMPLETED:
        return _gap(Status.NOT_APPLICABLE, f"no result: the attempt {outcome.value}")
    return attempt.aeh_lifecycle[TaskEvent.TERMINAL]


def _admission_missing(config: str | None) -> Measurement:
    """Why an admission-based value is unavailable when no ``admitted`` event exists."""
    if config in _NO_ADMISSION:
        return _gap(
            Status.NOT_APPLICABLE, "no admission step in S and A: only the Coordinator admits"
        )
    return _gap(
        Status.NOT_COLLECTED, f"no admitted event recorded (configuration {config or 'unknown'})"
    )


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
    return _between(
        points.get(TaskEvent.PAYLOAD_START),
        points.get(TaskEvent.PAYLOAD_FINISH),
        "payload_start",
        "payload_finish",
    )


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
        return _admission_missing(config)
    return _between(attempt.af_lifecycle.get(TaskEvent.READY), admitted, "ready", "admitted")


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
        return _admission_missing(config)
    return _between(
        admitted, attempt.af_lifecycle.get(TaskEvent.SUBMITTED), "admitted", "submitted"
    )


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
    return _between(
        points.get(TaskEvent.SUBMITTED),
        points.get(TaskEvent.BACKEND_STARTED),
        "submitted",
        "backend_started",
    )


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
    result = _result_point(attempt)
    if isinstance(result, Measurement):
        return result
    return _between(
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
    result = _result_point(attempt)
    if isinstance(result, Measurement):
        if result.status is Status.NOT_APPLICABLE:
            return _gap(Status.NOT_APPLICABLE, f"{result.reason}; see time_to_terminal_s")
        return result
    return _between(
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
    return _between(
        attempt.af_lifecycle.get(TaskEvent.SUBMITTED),
        attempt.aeh_lifecycle.get(TaskEvent.TERMINAL),
        "submitted",
        "terminal",
    )
