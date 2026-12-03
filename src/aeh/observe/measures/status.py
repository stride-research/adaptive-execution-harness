"""Missing-data statuses and the Measurement record that carries one with every value."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal, Self

from pydantic import ConfigDict, model_validator
from pydantic.dataclasses import dataclass


class Status(StrEnum):
    """Why a derived value is, or is not, available (measurement spec, six statuses)."""

    MEASURED = "measured"  # valid observation, including a true zero in a complete window
    NOT_APPLICABLE = "not_applicable"  # the mechanism is absent (e.g. no queue in an inline run)
    NOT_COLLECTED = "not_collected"  # exists, but was not instrumented or its file is missing
    UNSUPPORTED = "unsupported"  # the platform or collector cannot provide it
    INVALID = "invalid"  # fails validation (impossible interval, conflicting identity)
    INCOMPLETE = "incomplete"  # only part of an interval or lifecycle observed


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Measurement:
    """A derived value with its status.

    A measured zero is a real value, never "missing". Every status except ``measured`` needs a
    reason. ``incomplete`` may still carry a value, kept as a lower bound.

    Attributes:
        status: Why the value is or is not available.
        value: The number, when there is one.
        unit: Unit of ``value``; required whenever ``value`` is set.
        reason: Why the value is not plain ``measured``.
        basis: Which clock a duration was taken on: ``monotonic`` (exact) or ``wall_clock`` (a
            labelled fallback that NTP corrections can distort). None for values that are not
            durations.
        scope: What the value covers: one ``attempt``, a ``stage`` or the whole ``run``. None
            for a bare interval that no derivation has scoped yet.
    """

    status: Status
    value: int | float | None = None
    unit: str | None = None
    reason: str | None = None
    basis: Literal["monotonic", "wall_clock"] | None = None
    scope: Literal["attempt", "stage", "run"] | None = None

    @model_validator(mode="after")
    def _check_rules(self) -> Self:
        if self.status is Status.MEASURED:
            if self.value is None:
                raise ValueError("a measured Measurement needs a value (a true zero is 0)")
        elif self.reason is None:
            raise ValueError(f"status {self.status.value} needs a reason")
        if self.value is not None and self.status not in (Status.MEASURED, Status.INCOMPLETE):
            raise ValueError(f"status {self.status.value} must not carry a value")
        if self.value is not None and self.unit is None:
            raise ValueError("a value needs a unit")
        return self
