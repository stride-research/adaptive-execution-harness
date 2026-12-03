"""Tests for payload_wall_s."""

from aeh.observe.measures.attempt.payload import payload_wall_s
from aeh.observe.measures.status import Status
from attempt_builders import (
    T,
    attempt_of,
    point,
)


def test_payload_wall_is_incomplete_when_the_worker_never_finished() -> None:
    a = attempt_of(point("worker", T.PAYLOAD_START, 5))
    m = payload_wall_s(a)
    assert m.status is Status.INCOMPLETE and "payload_finish" in (m.reason or "")


def test_payload_wall_is_not_collected_without_worker_events() -> None:
    m = payload_wall_s(attempt_of(point("af", T.SUBMITTED, 0)))
    assert m.status is Status.NOT_COLLECTED and "payload_start" in (m.reason or "")


def test_payload_wall_on_two_clocks_is_invalid() -> None:
    a = attempt_of(
        point("worker", T.PAYLOAD_START, 5),
        point("worker", T.PAYLOAD_FINISH, 15, clock_id="node2:boot-b"),
    )
    assert payload_wall_s(a).status is Status.INVALID
