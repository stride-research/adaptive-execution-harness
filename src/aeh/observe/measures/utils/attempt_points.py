"""Helpers for the attempt metrics: pick points off an attempt and say why one is missing."""

from __future__ import annotations

from dataclasses import replace

from aeh.observe.events.schema import Event, Outcome, TaskEvent
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.intervals import interval
from aeh.observe.state.task import Attempt

# Configurations with no Coordinator, so no admission step and no result_available (H and D only).
NO_COORDINATOR = frozenset({"S", "A"})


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
        return gap(Status.NOT_COLLECTED, f"{start_name} was not recorded", scope="attempt")
    if end is None:
        return gap(
            Status.INCOMPLETE,
            f"{end_name} was not recorded: the attempt never reached it",
            scope="attempt",
        )
    return replace(interval(start, end), scope="attempt")


def result_point(attempt: Attempt, config: str | None, see: str) -> Event | Measurement:
    """The moment the parent had a validated result, or why there is none.

    This is the Coordinator's ``result_available``, written in H and D after it validates the
    result. S and A have no such step, so the quantity does not exist there; ``see`` names the
    metric that is defined in every configuration.

    Args:
        attempt: The attempt.
        config: The run's configuration letter from the manifest, or None if unknown.
        see: The always-defined metric to point to when the quantity does not exist.

    Returns:
        The event, or a ``Measurement`` saying why there is none:

        * ``not_applicable`` for a failed or cancelled attempt, and for S and A;
        * ``incomplete`` for an attempt with no recorded outcome yet, in H and D;
        * ``not_collected`` for a completed attempt in H, D or an unknown configuration whose
          ``result_available`` was not recorded.
    """
    available = attempt.aeh_lifecycle.get(TaskEvent.RESULT_AVAILABLE)
    if available is not None:
        return available
    outcome = attempt.outcome
    if outcome is not None and outcome is not Outcome.COMPLETED:
        return gap(
            Status.NOT_APPLICABLE,
            f"no result: the attempt {outcome.value}; see {see}",
            scope="attempt",
        )
    if config in NO_COORDINATOR:
        return gap(
            Status.NOT_APPLICABLE,
            f"no result_available in S and A: only the Coordinator writes it; see {see}",
            scope="attempt",
        )
    if outcome is None:
        return gap(Status.INCOMPLETE, "the attempt has no recorded outcome yet", scope="attempt")
    return gap(
        Status.NOT_COLLECTED,
        f"no result_available recorded (configuration {config or 'unknown'}); see {see}",
        scope="attempt",
    )


def admission_missing(config: str | None) -> Measurement:
    """Why an admission-based value is unavailable when no ``admitted`` event exists."""
    if config in NO_COORDINATOR:
        return gap(
            Status.NOT_APPLICABLE,
            "no admission step in S and A: only the Coordinator admits",
            scope="attempt",
        )
    return gap(
        Status.NOT_COLLECTED,
        f"no admitted event recorded (configuration {config or 'unknown'})",
        scope="attempt",
    )
