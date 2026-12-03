"""Tests across the whole attempt timeline: the spec's worked example and the scope."""

from typing import Any

import pytest

from aeh.observe.measures.attempt.admission import dispatch_delay_s, ready_wait_s
from aeh.observe.measures.attempt.backend import launch_delay_s, pre_start_delay_s
from aeh.observe.measures.attempt.payload import payload_wall_s
from aeh.observe.measures.attempt.result import (
    attempt_e2e_s,
    payload_to_terminal_s,
    result_return_delay_s,
    time_to_terminal_s,
)
from aeh.observe.measures.status import Status
from attempt_builders import T, attempt_of, completed, point, spec_example, value


def test_spec_example_submitted_0_started_5_done_15_in_s() -> None:
    a = spec_example()
    assert value(pre_start_delay_s(a)) == (Status.MEASURED, 5.0, "wall_clock")
    assert value(payload_wall_s(a)) == (Status.MEASURED, 10.0, "monotonic")
    assert value(time_to_terminal_s(a)) == (Status.MEASURED, 15.0, "wall_clock")
    # the parent-observed return is a real, measured zero here
    assert value(payload_to_terminal_s(a)) == (Status.MEASURED, 0.0, "monotonic")
    # the spec's own result metrics do not exist in S
    assert attempt_e2e_s(a, "S").status is Status.NOT_APPLICABLE
    assert result_return_delay_s(a, "S").status is Status.NOT_APPLICABLE


def test_spec_example_in_h_where_the_coordinator_wrote_result_available() -> None:
    a = spec_example(result_at=15.0)
    assert value(attempt_e2e_s(a, "H")) == (Status.MEASURED, 15.0, "wall_clock")
    assert value(result_return_delay_s(a, "H")) == (Status.MEASURED, 0.0, "monotonic")


def test_in_s_the_time_to_terminal_splits_into_its_three_parts() -> None:
    a = spec_example(finish=15.2)
    parts = pre_start_delay_s(a).value + payload_wall_s(a).value + payload_to_terminal_s(a).value
    assert time_to_terminal_s(a).value == pytest.approx(15.2)
    assert parts == pytest.approx(15.2)


def test_in_h_the_e2e_splits_into_its_three_parts() -> None:
    a = spec_example(finish=15.3, result_at=15.2)
    parts = (
        pre_start_delay_s(a).value + payload_wall_s(a).value + result_return_delay_s(a, "H").value
    )
    assert attempt_e2e_s(a, "H").value == pytest.approx(15.2)
    assert parts == pytest.approx(15.2)


@pytest.mark.parametrize(
    "fn",
    [
        payload_wall_s,
        pre_start_delay_s,
        launch_delay_s,
        payload_to_terminal_s,
        time_to_terminal_s,
        lambda a: result_return_delay_s(a, "H"),
        lambda a: attempt_e2e_s(a, "S"),
        lambda a: ready_wait_s(a, "H"),
        lambda a: dispatch_delay_s(a, "S"),
    ],
)
@pytest.mark.parametrize("make", [spec_example, lambda: attempt_of(point("af", T.READY, 1))])
def test_every_result_is_scoped_to_the_attempt(fn: Any, make: Any) -> None:
    assert fn(make()).scope == "attempt"


def test_with_a_launch_gap_the_four_pieces_still_add_up_in_s_and_h() -> None:
    a = attempt_of(
        point("af", T.SUBMITTED, 0),
        point("af", T.BACKEND_STARTED, 5),
        point("worker", T.PAYLOAD_START, 5.4),
        point("worker", T.PAYLOAD_FINISH, 15.4),
        point("handle", T.RESULT_AVAILABLE, 15.5),
        completed(15.6),
    )
    s_parts = (
        pre_start_delay_s(a).value
        + launch_delay_s(a).value
        + payload_wall_s(a).value
        + payload_to_terminal_s(a).value
    )
    h_parts = (
        pre_start_delay_s(a).value
        + launch_delay_s(a).value
        + payload_wall_s(a).value
        + result_return_delay_s(a, "H").value
    )
    assert time_to_terminal_s(a).value == pytest.approx(15.6) == pytest.approx(s_parts)
    assert attempt_e2e_s(a, "H").value == pytest.approx(15.5) == pytest.approx(h_parts)
