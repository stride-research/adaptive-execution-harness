"""Tests for the per-attempt timing derivations, written from the measurement spec's examples."""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from aeh.contract.ids import TaskId
from aeh.observe.events.schema import Event, FailureKind, Outcome, Source, TaskEvent
from aeh.observe.measures.attempt_timing import (
    attempt_e2e_s,
    dispatch_delay_s,
    payload_wall_s,
    pre_start_delay_s,
    ready_wait_s,
    result_return_delay_s,
    time_to_terminal_s,
)
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.state.task import Attempt, Task

T = TaskEvent
TID = TaskId.parse("t-fold-dock1-3")
ATTEMPT = f"{TID}-a1"
START = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
CLOCK = "fortran:boot-a"
_counter = iter(range(10_000))


def point(who: str, etype: TaskEvent, t: float, **over: Any) -> Event:
    """One event ``t`` seconds after the run began. ``who``: af, handle or worker."""
    n = next(_counter)
    base: dict[str, Any] = {
        "event_id": f"e{n}",
        "event_type": etype,
        "run_id": "r",
        "source": {"af": Source.ASYNCFLOW, "handle": Source.HANDLE, "worker": Source.WORKER}[who],
        "schema_version": 1,
        "host": "fortran",
        "pid": 100 if who != "worker" else 200,
        "clock_id": None if who == "af" else CLOCK,
        "counter": n,
        "t_mono": None if who == "af" else 1_000_000_000 + round(t * 1e9),
        "t_utc": START + timedelta(seconds=t),
        "t_received": None,
        "task_id": "task.000007" if who == "af" else str(TID),
        "attempt_id": ATTEMPT,
        "attrs": {},
    }
    base.update(over)
    return Event(**base)


def completed(t: float) -> Event:
    return point("handle", T.TERMINAL, t, attrs={"outcome": Outcome.COMPLETED.value})


def failed(t: float) -> Event:
    attrs = {"outcome": "failed", "failure_kind": FailureKind.STAGE_ERROR.value}
    return point("handle", T.TERMINAL, t, attrs=attrs)


def attempt_of(*events: Event) -> Attempt:
    """An Attempt rebuilt the real way: AEH events in clock order, then AsyncFlow's."""
    task = Task(TID)
    task.apply(point("handle", T.CREATED, -1))
    aeh = [e for e in events if e.source is not Source.ASYNCFLOW]
    for event in sorted(aeh, key=lambda e: e.t_mono or 0) + [e for e in events if e not in aeh]:
        task.apply(event)
    return task.attempts[1]


def spec_example(finish: float = 15.0) -> Attempt:
    """Submitted 0, started 5, payload 5 to 15, result in the parent at ``finish``."""
    return attempt_of(
        point("af", T.SUBMITTED, 0),
        point("af", T.BACKEND_STARTED, 5),
        point("worker", T.PAYLOAD_START, 5),
        point("worker", T.PAYLOAD_FINISH, 15),
        completed(finish),
    )


def value(m: Measurement) -> tuple[Status, float | None, str | None]:
    return (m.status, m.value, m.basis)


# ----------------------------------------------------------------- the spec's worked example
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


# --------------------------------------------------------------------------- payload_wall_s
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


# ------------------------------------------------------------------------ pre_start_delay_s
def test_pre_start_is_incomplete_when_the_backend_never_started_it() -> None:
    m = pre_start_delay_s(attempt_of(point("af", T.SUBMITTED, 0)))
    assert m.status is Status.INCOMPLETE and "backend_started" in (m.reason or "")


def test_pre_start_is_not_collected_without_asyncflow_events() -> None:
    assert pre_start_delay_s(attempt_of(point("worker", T.PAYLOAD_START, 5))).status is (
        Status.NOT_COLLECTED
    )


# ------------------------------------------------------------- ready_wait_s, dispatch_delay_s
def admitted_attempt() -> Attempt:
    return attempt_of(
        point("af", T.READY, 1),
        point("handle", T.ADMITTED, 3, attrs={}),
        point("af", T.SUBMITTED, 3.5),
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


# -------------------------------------------------------------------- result_return_delay_s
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


# --------------------------------------------------------- attempt_e2e_s, time_to_terminal_s
def test_a_failed_attempt_keeps_its_time_to_terminal_under_its_own_name() -> None:
    a = attempt_of(point("af", T.SUBMITTED, 0), point("af", T.BACKEND_STARTED, 2), failed(8))
    e2e = attempt_e2e_s(a)
    assert e2e.status is Status.NOT_APPLICABLE and "time_to_terminal_s" in (e2e.reason or "")
    assert value(time_to_terminal_s(a)) == (Status.MEASURED, 8.0, "wall_clock")


def test_time_to_terminal_also_covers_a_completed_attempt() -> None:
    assert time_to_terminal_s(spec_example()).value == pytest.approx(15.0)


# ------------------------------------------------------------------------------------ scope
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
