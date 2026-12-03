"""Shared helpers for the attempt metrics: pick points off an attempt and say why one is missing."""

from __future__ import annotations

from dataclasses import replace

from aeh.observe.events.schema import Event, Outcome, TaskEvent
from aeh.observe.measures.intervals import interval
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.state.task import Attempt

# Configurations with no admission step: only the Coordinator admits, and only in H and D.
NO_ADMISSION = frozenset({"S", "A"})


def gap(status: Status, reason: str) -> Measurement:
    """A value that is not available, scoped to the attempt."""
    return Measurement(status, reason=reason, scope="attempt")


def between(start: Event | None, end: Event | None, start_name: str, end_name: str) -> Measurement:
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
        return gap(Status.NOT_COLLECTED, f"{start_name} was not recorded")
    if end is None:
        return gap(Status.INCOMPLETE, f"{end_name} was not recorded: the attempt never reached it")
    return replace(interval(start, end), scope="attempt")


def result_point(attempt: Attempt) -> Event | Measurement:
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
        return gap(Status.INCOMPLETE, "no result_available or terminal was recorded")
    if outcome is not Outcome.COMPLETED:
        return gap(Status.NOT_APPLICABLE, f"no result: the attempt {outcome.value}")
    return attempt.aeh_lifecycle[TaskEvent.TERMINAL]


def admission_missing(config: str | None) -> Measurement:
    """Why an admission-based value is unavailable when no ``admitted`` event exists."""
    if config in NO_ADMISSION:
        return gap(
            Status.NOT_APPLICABLE, "no admission step in S and A: only the Coordinator admits"
        )
    return gap(
        Status.NOT_COLLECTED, f"no admitted event recorded (configuration {config or 'unknown'})"
    )
