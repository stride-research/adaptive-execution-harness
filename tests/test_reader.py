"""Tests for the tolerant reader and the sink's fsync."""

import os
from datetime import UTC, datetime
from pathlib import Path

import pytest

from aeh.observe.events.reader import read_events
from aeh.observe.events.schema import Event, Source, TaskEvent, dump_event
from aeh.observe.events.sink import JsonlSink


def ev(n: int) -> Event:
    return Event(
        event_id=f"e{n}",
        event_type=TaskEvent.CREATED,
        run_id="run-1",
        source=Source.ASYNCFLOW,
        schema_version=2,
        host="h",
        pid=1,
        clock_id=None,
        counter=n,
        t_mono=None,
        t_utc=datetime(2026, 11, 30, tzinfo=UTC),
        t_received=None,
    )


def lines(*events: Event) -> bytes:
    return b"".join(dump_event(e).encode() + b"\n" for e in events)


def test_clean_file(tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl"
    path.write_bytes(lines(ev(0), ev(1)))
    result = read_events(path)
    assert [e.counter for e in result.events] == [0, 1]
    assert not result.incomplete
    assert result.bad_lines == []


def test_empty_file(tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl"
    path.write_bytes(b"")
    result = read_events(path)
    assert result.events == []
    assert not result.incomplete


def test_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        read_events(tmp_path / "nope.jsonl")


def test_torn_last_line_is_dropped_and_marked_incomplete(tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl"
    path.write_bytes(lines(ev(0), ev(1)) + dump_event(ev(2)).encode()[:40])
    result = read_events(path)
    assert [e.counter for e in result.events] == [0, 1]
    assert result.incomplete
    assert result.bad_lines == []


def test_torn_multibyte_character_at_the_end(tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl"
    path.write_bytes(lines(ev(0)) + '{"x": "é'.encode()[:-1])
    result = read_events(path)
    assert [e.counter for e in result.events] == [0]
    assert result.incomplete


def test_whole_event_missing_only_its_newline_is_kept_but_incomplete(tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl"
    path.write_bytes(lines(ev(0)) + dump_event(ev(1)).encode())
    result = read_events(path)
    assert [e.counter for e in result.events] == [0, 1]
    assert result.incomplete


def test_corrupt_middle_line_is_reported_not_skipped_silently(tmp_path: Path) -> None:
    path = tmp_path / "a.jsonl"
    path.write_bytes(lines(ev(0)) + b"not json\n" + lines(ev(2)))
    result = read_events(path)
    assert [e.counter for e in result.events] == [0, 2]
    assert result.bad_lines == [2]
    assert not result.incomplete


def test_sink_fsyncs_every_event_and_reader_round_trips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[int] = []
    real = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (calls.append(fd), real(fd))[1])
    sink = JsonlSink(tmp_path / "events" / "a.jsonl")
    sink.write(ev(0))
    sink.write(ev(1))
    sink.close()
    assert len(calls) == 2
    result = read_events(tmp_path / "events" / "a.jsonl")
    assert [e.counter for e in result.events] == [0, 1]
    assert not result.incomplete


def test_a_v1_event_file_is_reported_as_unreadable_not_half_read(tmp_path: Path) -> None:
    v1 = (
        '{"event_id": "e1", "event_type": "created", "run_id": "r", "source": "asyncflow", '
        '"schema_version": 1, "host": "h", "pid": 1, "clock_id": null, "counter": 0, '
        '"t_mono": null, "t_utc": "2026-11-30T00:00:00Z", "t_received": null, "kind": "fold", '
        '"attrs": {}}\n'
    )
    path = tmp_path / "old.jsonl"
    path.write_text(v1 + v1.replace('"e1"', '"e2"').replace('"counter": 0', '"counter": 1'))
    result = read_events(path)
    assert result.events == [] and result.bad_lines == [1, 2]


def test_a_missing_events_directory_is_an_error(tmp_path: Path) -> None:
    from aeh.observe.events.reader import read_run_events

    with pytest.raises(FileNotFoundError, match="no events directory"):
        read_run_events(tmp_path / "events")
