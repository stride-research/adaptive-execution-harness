"""Tests for interval and order under the clock discipline."""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from aeh.observe.events.schema import Event, ObservationEvent, Source
from aeh.observe.measures.status import Status
from aeh.observe.measures.utils.intervals import interval, order

T0 = datetime(2026, 11, 30, 20, 24, tzinfo=UTC)


def ev(**over: Any) -> Event:
    base: dict[str, Any] = {
        "event_id": "e",
        "event_type": ObservationEvent.STAGE_EVENT,
        "run_id": "r",
        "source": Source.HANDLE,
        "schema_version": 2,
        "host": "fortran",
        "pid": 100,
        "clock_id": "fortran:boot-a",
        "counter": 0,
        "t_mono": 0,
        "t_utc": T0,
        "t_received": None,
    }
    base.update(over)
    return Event(**base)


def test_same_clock_is_exact_and_monotonic() -> None:
    m = interval(ev(t_mono=9_140_500_000_000), ev(t_mono=9_211_800_000_000))
    assert (m.status, m.unit, m.basis) == (Status.MEASURED, "s", "monotonic")
    assert m.value == pytest.approx(71.3)


def test_same_clock_across_processes_on_one_host_is_valid() -> None:
    m = interval(ev(pid=100, t_mono=1_000), ev(pid=200, t_mono=501_000))
    assert m.status is Status.MEASURED and m.basis == "monotonic"


def test_a_true_zero_is_measured() -> None:
    m = interval(ev(t_mono=5), ev(t_mono=5))
    assert (m.status, m.value) == (Status.MEASURED, 0.0)


def test_backwards_on_one_clock_is_invalid_not_zero() -> None:
    m = interval(ev(t_mono=10), ev(t_mono=5))
    assert m.status is Status.INVALID and m.value is None


def test_different_clocks_are_invalid_even_with_wall_time() -> None:
    m = interval(ev(clock_id="fortran:boot-a"), ev(clock_id="haskell:boot-b", host="haskell"))
    assert m.status is Status.INVALID and "different clocks" in (m.reason or "")


def test_no_monotonic_clock_falls_back_to_wall_clock_on_one_host() -> None:
    start = ev(source=Source.ASYNCFLOW, clock_id=None, t_mono=None)
    end = ev(
        source=Source.ASYNCFLOW, clock_id=None, t_mono=None, t_utc=T0 + timedelta(seconds=0.017)
    )
    m = interval(start, end)
    assert (m.status, m.basis) == (Status.MEASURED, "wall_clock")
    assert m.value == pytest.approx(0.017)


def test_one_monotonic_and_one_wall_event_use_the_wall_clock() -> None:
    start = ev(source=Source.ASYNCFLOW, clock_id=None, t_mono=None)
    end = ev(t_utc=T0 + timedelta(seconds=2))
    assert interval(start, end).basis == "wall_clock"


def test_wall_clock_going_backwards_is_invalid() -> None:
    start = ev(clock_id=None, t_mono=None, t_utc=T0)
    end = ev(clock_id=None, t_mono=None, t_utc=T0 - timedelta(seconds=1))
    assert interval(start, end).status is Status.INVALID


def test_no_shared_clock_is_not_collected() -> None:
    start = ev(clock_id=None, t_mono=None)
    end = ev(clock_id=None, t_mono=None, host="haskell")
    assert interval(start, end).status is Status.NOT_COLLECTED
    assert (
        interval(ev(clock_id=None, t_mono=None, t_utc=None), start).status is Status.NOT_COLLECTED
    )


def test_order_groups_by_clock_and_never_mixes_clocks() -> None:
    a1 = ev(t_mono=30, counter=0)
    a2 = ev(t_mono=10, counter=1, pid=200)
    b1 = ev(clock_id="haskell:boot-b", host="haskell", t_mono=1)
    w2 = ev(source=Source.ASYNCFLOW, clock_id=None, t_mono=None, counter=5)
    w1 = ev(source=Source.ASYNCFLOW, clock_id=None, t_mono=None, counter=4)
    groups = order([a1, b1, w2, a2, w1])
    assert groups["fortran:boot-a"] == [a2, a1]
    assert groups["haskell:boot-b"] == [b1]
    assert groups["fortran:100"] == [w1, w2]
