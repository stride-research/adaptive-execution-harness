"""Tests for result_return_delay_s, attempt_e2e_s, payload_to_terminal_s and time_to_terminal_s."""

from typing import Any

import pytest

from aeh.observe.measures.attempt.result import (
    attempt_e2e_s,
    payload_to_terminal_s,
    result_return_delay_s,
    time_to_terminal_s,
)
from aeh.observe.measures.status import Status
from attempt_builders import T, attempt_of, completed, failed, point, spec_example, value


def in_h(result_at: float = 15.5) -> Any:
    """A completed attempt as H writes it: the Coordinator wrote result_available."""
    return attempt_of(
        point("af", T.SUBMITTED, 0),
        point("worker", T.PAYLOAD_START, 5),
        point("worker", T.PAYLOAD_FINISH, 15),
        point("handle", T.RESULT_AVAILABLE, result_at),
        completed(result_at + 0.1),
    )


# ------------------------------------------------------- the spec's metrics need result_available
def test_result_return_runs_from_payload_finish_to_result_available() -> None:
    assert value(result_return_delay_s(in_h(), "H")) == (Status.MEASURED, 0.5, "monotonic")


def test_e2e_runs_from_submission_to_result_available() -> None:
    assert value(attempt_e2e_s(in_h(result_at=15.2), "H")) == (Status.MEASURED, 15.2, "wall_clock")


@pytest.mark.parametrize("config", ["S", "A"])
def test_s_and_a_have_no_result_available_so_the_spec_metrics_do_not_apply(config: str) -> None:
    a = spec_example()  # completed, but the Coordinator wrote nothing
    ret, e2e = result_return_delay_s(a, config), attempt_e2e_s(a, config)
    assert ret.status is Status.NOT_APPLICABLE and "payload_to_terminal_s" in (ret.reason or "")
    assert e2e.status is Status.NOT_APPLICABLE and "time_to_terminal_s" in (e2e.reason or "")
    assert "S and A" in (ret.reason or "")


@pytest.mark.parametrize("config", ["H", "D", None])
def test_a_completed_attempt_without_result_available_in_h_d_or_unknown_is_not_collected(
    config: Any,
) -> None:
    a = spec_example()
    assert result_return_delay_s(a, config).status is Status.NOT_COLLECTED
    assert attempt_e2e_s(a, config).status is Status.NOT_COLLECTED


@pytest.mark.parametrize("config", ["S", "H"])
def test_a_failed_attempt_has_no_result_in_any_configuration(config: str) -> None:
    a = attempt_of(
        point("af", T.SUBMITTED, 0),
        point("worker", T.PAYLOAD_START, 5),
        point("worker", T.PAYLOAD_FINISH, 11),
        failed(11.1),
    )
    for m in (result_return_delay_s(a, config), attempt_e2e_s(a, config)):
        assert m.status is Status.NOT_APPLICABLE and "failed" in (m.reason or "")


def test_an_unfinished_attempt_in_h_is_incomplete() -> None:
    a = attempt_of(point("worker", T.PAYLOAD_START, 5), point("worker", T.PAYLOAD_FINISH, 15))
    assert result_return_delay_s(a, "H").status is Status.INCOMPLETE


def test_result_return_across_hosts_is_invalid_not_clamped() -> None:
    a = attempt_of(
        point("worker", T.PAYLOAD_START, 5, clock_id="node2:boot-b", host="node2"),
        point("worker", T.PAYLOAD_FINISH, 15, clock_id="node2:boot-b", host="node2"),
        point("handle", T.RESULT_AVAILABLE, 15.2),
        completed(15.3),
    )
    assert result_return_delay_s(a, "H").status is Status.INVALID


# ------------------------------------------------------------- the parent-observed counterparts
def test_payload_to_terminal_is_defined_without_the_coordinator() -> None:
    assert value(payload_to_terminal_s(spec_example(finish=15.2))) == (
        Status.MEASURED,
        pytest.approx(0.2),
        "monotonic",
    )


def test_payload_to_terminal_can_be_a_real_zero() -> None:
    assert value(payload_to_terminal_s(spec_example())) == (Status.MEASURED, 0.0, "monotonic")


def test_payload_to_terminal_also_covers_a_failed_attempt() -> None:
    a = attempt_of(
        point("worker", T.PAYLOAD_START, 5), point("worker", T.PAYLOAD_FINISH, 11), failed(11.1)
    )
    assert payload_to_terminal_s(a).value == pytest.approx(0.1)


def test_payload_to_terminal_is_incomplete_without_a_terminal() -> None:
    a = attempt_of(point("worker", T.PAYLOAD_START, 5), point("worker", T.PAYLOAD_FINISH, 15))
    assert payload_to_terminal_s(a).status is Status.INCOMPLETE


def test_payload_to_terminal_is_not_collected_without_a_payload_finish() -> None:
    assert payload_to_terminal_s(attempt_of(completed(15))).status is Status.NOT_COLLECTED


def test_payload_to_terminal_across_hosts_is_invalid() -> None:
    a = attempt_of(
        point("worker", T.PAYLOAD_START, 5, clock_id="node2:boot-b", host="node2"),
        point("worker", T.PAYLOAD_FINISH, 15, clock_id="node2:boot-b", host="node2"),
        completed(15.2),
    )
    assert payload_to_terminal_s(a).status is Status.INVALID


# ------------------------------------------------------------------------- time_to_terminal_s
def test_a_failed_attempt_keeps_its_time_to_terminal() -> None:
    a = attempt_of(point("af", T.SUBMITTED, 0), point("af", T.BACKEND_STARTED, 2), failed(8))
    assert value(time_to_terminal_s(a)) == (Status.MEASURED, 8.0, "wall_clock")


def test_time_to_terminal_also_covers_a_completed_attempt() -> None:
    assert time_to_terminal_s(spec_example()).value == pytest.approx(15.0)
