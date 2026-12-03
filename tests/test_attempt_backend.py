"""Tests for pre_start_delay_s."""

from aeh.observe.measures.attempt.backend import pre_start_delay_s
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
