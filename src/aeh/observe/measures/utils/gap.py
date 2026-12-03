"""Build the result of a metric that has no plain measured value."""

from __future__ import annotations

from typing import Literal

from aeh.observe.measures.status import Measurement, Status

Scope = Literal["attempt", "stage", "run"]


def gap(
    status: Status, reason: str, scope: Scope, lower_bound_s: float | None = None
) -> Measurement:
    """Return the ``Measurement`` of a metric whose value is missing, partial or unusable.

    Every status other than ``measured`` must say why, so ``reason`` is required. When part of a
    duration was observed (status ``incomplete``), pass that part as ``lower_bound_s``: the true
    value is at least that much. It is kept in seconds on the monotonic clock.

    Example: a stage whose third task never finished, with the other two adding up to 20 s, is
    ``gap(Status.INCOMPLETE, "1 of 3 attempts never finished", "stage", 20.0)``.

    Args:
        status: Why there is no plain value: ``not_collected``, ``incomplete``, ``invalid`` ...
        reason: What is missing or wrong, for the reader.
        scope: What the metric covers: one ``attempt``, a ``stage`` or the whole ``run``.
        lower_bound_s: The part of a duration that was observed, if any.

    Returns:
        The result, with no value unless a lower bound is given.
    """
    if lower_bound_s is None:
        return Measurement(status, reason=reason, scope=scope)
    return Measurement(status, lower_bound_s, "s", reason, "monotonic", scope)
