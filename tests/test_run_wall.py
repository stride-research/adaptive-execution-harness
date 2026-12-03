"""Tests for run_wall_s."""

from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any

from aeh.observe.events.schema import Event, RunEvent, Source
from aeh.observe.measures.run.wall import run_wall_s
from aeh.observe.measures.status import Status

_n = count()


def run_event(etype: RunEvent, t: float, **over: Any) -> Event:
    n = next(_n)
    base: dict[str, Any] = {
        "event_id": f"r{n}",
        "event_type": etype,
        "run_id": "41100_r0",
        "source": Source.DRIVER,
        "schema_version": 1,
        "host": "fortran",
        "pid": 10,
        "clock_id": "fortran:boot-a",
        "counter": n,
        "t_mono": 1_000_000_000 + round(t * 1e9),
        "t_utc": datetime(2026, 12, 3, tzinfo=UTC) + timedelta(seconds=t),
        "t_received": None,
        "attrs": {"outcome": "completed"} if etype is RunEvent.RUN_ENDED else {},
    }
    base.update(over)
    return Event(**base)


def test_run_wall_is_start_to_end_on_the_drivers_clock() -> None:
    events = [run_event(RunEvent.RUN_STARTED, 0), run_event(RunEvent.RUN_ENDED, 1832.5)]
    m = run_wall_s(events)
    assert (m.status, m.value, m.unit, m.basis, m.scope) == (
        Status.MEASURED,
        1832.5,
        "s",
        "monotonic",
        "run",
    )


def test_a_run_that_never_ended_is_incomplete() -> None:
    m = run_wall_s([run_event(RunEvent.RUN_STARTED, 0)])
    assert m.status is Status.INCOMPLETE and "run_ended" in (m.reason or "")


def test_a_run_with_no_run_events_is_not_collected() -> None:
    assert run_wall_s([]).status is Status.NOT_COLLECTED


def test_two_run_starts_are_invalid() -> None:
    events = [run_event(RunEvent.RUN_STARTED, 0), run_event(RunEvent.RUN_STARTED, 1)]
    assert run_wall_s(events).status is Status.INVALID
