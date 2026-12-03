"""Tests for the per-process Emitter: one gap-free counter shared by every writer."""

import os
import threading
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import Event, ObservationEvent, Source, TaskEvent
from aeh.observe.timing.clock import Stamp, stamp

WALL = Stamp(clock_id=None, t_mono=None, t_utc=datetime(2026, 11, 30, tzinfo=UTC))


def test_two_writers_share_one_counter() -> None:
    out: list[Event] = []
    emitter = Emitter("run-1", out.append)
    emitter.emit(
        event_type=TaskEvent.CREATED, source=Source.ASYNCFLOW, stamp=WALL, task_id="task.1"
    )
    emitter.emit(
        event_type=TaskEvent.CREATED,
        source=Source.HANDLE,
        stamp=stamp(),
        task_id="t-a",
        attempt_id="t-a-a1",
        stage="dock",
        sub_stage="a",
    )
    emitter.emit(event_type=ObservationEvent.SOURCE_EVENT, source=Source.ASYNCFLOW, stamp=WALL)
    assert [e.counter for e in out] == [0, 1, 2]
    assert {e.pid for e in out} == {os.getpid()}
    assert out[1].clock_id is not None and out[0].clock_id is None


def test_a_rejected_event_uses_no_number() -> None:
    out: list[Event] = []
    emitter = Emitter("run-1", out.append)
    emitter.emit(event_type=ObservationEvent.SOURCE_EVENT, source=Source.DRIVER, stamp=WALL)
    with pytest.raises(ValidationError):
        emitter.emit(event_type=TaskEvent.CREATED, source=Source.HANDLE, stamp=stamp())  # no ids
    emitter.emit(event_type=ObservationEvent.SOURCE_EVENT, source=Source.DRIVER, stamp=WALL)
    assert [e.counter for e in out] == [0, 1]


def test_counter_is_gap_free_and_in_write_order_across_threads() -> None:
    out: list[Event] = []
    emitter = Emitter("run-1", out.append)

    def burst() -> None:
        for _ in range(200):
            emitter.emit(event_type=ObservationEvent.SOURCE_EVENT, source=Source.DRIVER, stamp=WALL)

    threads = [threading.Thread(target=burst) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert [e.counter for e in out] == list(range(1600))
