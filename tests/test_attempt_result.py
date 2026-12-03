"""Tests for result_return_delay_s, attempt_e2e_s and time_to_terminal_s."""

import pytest

from aeh.observe.measures.attempt.result import (
    attempt_e2e_s,
    result_return_delay_s,
    time_to_terminal_s,
)
from aeh.observe.measures.status import Status
from attempt_builders import (
    T,
    attempt_of,
    completed,
    failed,
    point,
    spec_example,
    value,
)


def test_result_return_uses_result_available_when_the_coordinator_wrote_it() -> None:
    a = attempt_of(
        point("worker", T.PAYLOAD_START, 5),
        point("worker", T.PAYLOAD_FINISH, 15),
        point("handle", T.RESULT_AVAILABLE, 15.5),
        completed(15.6),
    )
    assert value(result_return_delay_s(a)) == (Status.MEASURED, 0.5, "monotonic")


def test_result_return_across_hosts_is_invalid_not_clamped() -> None:
    a = attempt_of(
        point("worker", T.PAYLOAD_START, 5, clock_id="node2:boot-b", host="node2"),
        point("worker", T.PAYLOAD_FINISH, 15, clock_id="node2:boot-b", host="node2"),
        completed(15.2),
    )
    assert result_return_delay_s(a).status is Status.INVALID


def test_a_failed_attempt_has_no_result_to_return() -> None:
    a = attempt_of(
        point("worker", T.PAYLOAD_START, 5), point("worker", T.PAYLOAD_FINISH, 11), failed(11.1)
    )
    m = result_return_delay_s(a)
    assert m.status is Status.NOT_APPLICABLE and "failed" in (m.reason or "")


def test_an_unfinished_attempt_is_incomplete() -> None:
    a = attempt_of(point("worker", T.PAYLOAD_START, 5), point("worker", T.PAYLOAD_FINISH, 15))
    assert result_return_delay_s(a).status is Status.INCOMPLETE


def test_a_failed_attempt_keeps_its_time_to_terminal_under_its_own_name() -> None:
    a = attempt_of(point("af", T.SUBMITTED, 0), point("af", T.BACKEND_STARTED, 2), failed(8))
    e2e = attempt_e2e_s(a)
    assert e2e.status is Status.NOT_APPLICABLE and "time_to_terminal_s" in (e2e.reason or "")
    assert value(time_to_terminal_s(a)) == (Status.MEASURED, 8.0, "wall_clock")


def test_time_to_terminal_also_covers_a_completed_attempt() -> None:
    assert time_to_terminal_s(spec_example()).value == pytest.approx(15.0)
