"""Tests for the six statuses and the Measurement rules."""

import pytest
from pydantic import ValidationError

from aeh.observe.measures.status import Measurement, Status


def test_six_statuses() -> None:
    assert {s.value for s in Status} == {
        "measured",
        "not_applicable",
        "not_collected",
        "unsupported",
        "invalid",
        "incomplete",
    }


def test_measured_zero_is_a_value() -> None:
    m = Measurement(status=Status.MEASURED, value=0, unit="s")
    assert m.value == 0


def test_measured_needs_value_and_unit() -> None:
    with pytest.raises(ValidationError):
        Measurement(status=Status.MEASURED)
    with pytest.raises(ValidationError):
        Measurement(status=Status.MEASURED, value=1.5)


@pytest.mark.parametrize(
    "status",
    [Status.NOT_APPLICABLE, Status.NOT_COLLECTED, Status.UNSUPPORTED, Status.INVALID],
)
def test_missing_statuses_need_reason_and_no_value(status: Status) -> None:
    assert Measurement(status=status, reason="why").value is None
    with pytest.raises(ValidationError):
        Measurement(status=status)
    with pytest.raises(ValidationError):
        Measurement(status=status, value=1.0, unit="s", reason="why")


def test_incomplete_keeps_lower_bound() -> None:
    m = Measurement(status=Status.INCOMPLETE, value=12.0, unit="s", reason="run was cut")
    assert m.value == 12.0
    with pytest.raises(ValidationError):
        Measurement(status=Status.INCOMPLETE, value=12.0, unit="s")
