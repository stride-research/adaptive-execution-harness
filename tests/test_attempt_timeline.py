"""Tests across the whole attempt timeline: the spec's worked example and the scope."""

from typing import Any

import pytest

from aeh.observe.measures.attempt.admission import dispatch_delay_s, ready_wait_s
from aeh.observe.measures.attempt.backend import pre_start_delay_s
from aeh.observe.measures.attempt.payload import payload_wall_s
from aeh.observe.measures.attempt.result import (
    attempt_e2e_s,
    result_return_delay_s,
    time_to_terminal_s,
)
from aeh.observe.measures.status import Status
from attempt_builders import (
    T,
    attempt_of,
    point,
    spec_example,
    value,
)


def test_spec_example_submitted_0_started_5_done_15() -> None:
    a = spec_example()
    assert value(pre_start_delay_s(a)) == (Status.MEASURED, 5.0, "wall_clock")
    assert value(payload_wall_s(a)) == (Status.MEASURED, 10.0, "monotonic")
    assert value(attempt_e2e_s(a)) == (Status.MEASURED, 15.0, "wall_clock")
    # e2e minus payload is the pre-start delay (no result-return delay here), and the zero is real
    assert value(result_return_delay_s(a)) == (Status.MEASURED, 0.0, "monotonic")


def test_e2e_splits_into_pre_start_payload_and_result_return() -> None:
    a = spec_example(finish=15.2)
    e2e = attempt_e2e_s(a).value
    parts = pre_start_delay_s(a).value + payload_wall_s(a).value + result_return_delay_s(a).value
    assert e2e == pytest.approx(15.2)
    assert parts == pytest.approx(15.2)


@pytest.mark.parametrize(
    "fn",
    [
        payload_wall_s,
        pre_start_delay_s,
        result_return_delay_s,
        attempt_e2e_s,
        time_to_terminal_s,
        lambda a: ready_wait_s(a, "H"),
        lambda a: dispatch_delay_s(a, "S"),
    ],
)
@pytest.mark.parametrize("make", [spec_example, lambda: attempt_of(point("af", T.READY, 1))])
def test_every_result_is_scoped_to_the_attempt(fn: Any, make: Any) -> None:
    assert fn(make()).scope == "attempt"
