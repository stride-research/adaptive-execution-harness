"""Tests for pre_start_delay_s."""

import pytest

from aeh.observe.measures.attempt.backend import launch_delay_s, pre_start_delay_s
from aeh.observe.measures.status import Status
from attempt_builders import (
    T,
    attempt_of,
    point,
)


def test_pre_start_is_incomplete_when_the_backend_never_started_it() -> None:
    m = pre_start_delay_s(attempt_of(point("af", T.SUBMITTED, 0)))
    assert m.status is Status.INCOMPLETE and "backend_started" in (m.reason or "")


def test_pre_start_is_not_collected_without_asyncflow_events() -> None:
    assert pre_start_delay_s(attempt_of(point("worker", T.PAYLOAD_START, 5))).status is (
        Status.NOT_COLLECTED
    )


def test_launch_delay_is_backend_started_to_payload_start() -> None:
    a = attempt_of(point("af", T.BACKEND_STARTED, 5), point("worker", T.PAYLOAD_START, 5.4))
    m = launch_delay_s(a)
    assert (m.status, m.basis, m.scope) == (Status.MEASURED, "wall_clock", "attempt")
    assert m.value == pytest.approx(0.4)


def test_launch_delay_is_incomplete_when_the_payload_never_started() -> None:
    m = launch_delay_s(attempt_of(point("af", T.BACKEND_STARTED, 5)))
    assert m.status is Status.INCOMPLETE and "payload_start" in (m.reason or "")


def test_launch_delay_is_not_collected_without_backend_started() -> None:
    m = launch_delay_s(attempt_of(point("worker", T.PAYLOAD_START, 5.4)))
    assert m.status is Status.NOT_COLLECTED and "backend_started" in (m.reason or "")


def test_a_running_notice_that_arrives_after_the_payload_began_is_invalid_not_clamped() -> None:
    a = attempt_of(point("af", T.BACKEND_STARTED, 5.4), point("worker", T.PAYLOAD_START, 5.0))
    assert launch_delay_s(a).status is Status.INVALID
