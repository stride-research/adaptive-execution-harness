"""Tests for ready_wait_s and dispatch_delay_s."""

from typing import Any

import pytest

from aeh.observe.measures.attempt.admission import dispatch_delay_s, ready_wait_s
from aeh.observe.measures.status import Status
from attempt_builders import (
    T,
    admitted_attempt,
    attempt_of,
    point,
    value,
)


@pytest.mark.parametrize("config", ["H", "D"])
def test_admission_waits_are_measured_when_admitted_is_recorded(config: str) -> None:
    a = admitted_attempt()
    assert value(ready_wait_s(a, config)) == (Status.MEASURED, 2.0, "wall_clock")
    assert value(dispatch_delay_s(a, config)) == (Status.MEASURED, 0.5, "wall_clock")


@pytest.mark.parametrize("fn", [ready_wait_s, dispatch_delay_s])
@pytest.mark.parametrize("config", ["S", "A"])
def test_no_admission_step_in_s_and_a_is_not_applicable(fn: Any, config: str) -> None:
    a = attempt_of(point("af", T.READY, 1), point("af", T.SUBMITTED, 3.5))
    m = fn(a, config)
    assert m.status is Status.NOT_APPLICABLE and "S and A" in (m.reason or "")


@pytest.mark.parametrize("fn", [ready_wait_s, dispatch_delay_s])
@pytest.mark.parametrize("config", ["H", "D", None])
def test_a_missing_admission_in_h_d_or_unknown_is_not_collected(fn: Any, config: Any) -> None:
    a = attempt_of(point("af", T.READY, 1), point("af", T.SUBMITTED, 3.5))
    assert fn(a, config).status is Status.NOT_COLLECTED
