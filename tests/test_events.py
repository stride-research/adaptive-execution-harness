"""Tests for the event envelope: construction, JSON round trip, clock pair, reserved types."""

from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from aeh.observe.events.schema import (
    RESERVED,
    Event,
    EventType,
    ObservationEvent,
    RunEvent,
    Source,
    TaskEvent,
    dump_event,
    load_event,
)


def make(**over: Any) -> Event:
    base: dict[str, Any] = {
        "event_id": "e1",
        "event_type": TaskEvent.PAYLOAD_START,
        "run_id": "run-1",
        "source": Source.WORKER,
        "schema_version": 2,
        "host": "node042",
        "pid": 4242,
        "clock_id": "node042:boot-2c",
        "counter": 0,
        "t_mono": 9_100_000_000,
        "t_utc": datetime(2026, 11, 28, 10, 0, tzinfo=UTC),
        "t_received": None,
        "task_id": "t-dock-dock1-03",
        "attempt_id": "t-dock-dock1-03-a1",
        "attrs": {"outcome": "completed"},
    }
    base.update(stage="fold", sub_stage="fold")  # what a created event must carry
    base.update(over)
    return Event(**base)


@pytest.mark.parametrize(
    "etype", [t for group in (RunEvent, TaskEvent, ObservationEvent) for t in group]
)
def test_json_round_trip_every_implemented_type(etype: EventType) -> None:
    event = make(event_type=etype)
    assert load_event(dump_event(event)) == event


def test_shared_fields_and_list_attrs_round_trip() -> None:
    event = make(
        task_id="task.000007",
        backend="dragon",
        node="node042",
        stage="fold",
        sub_stage="fold_oligomer",
        attrs={"af.depends_on": ["a", "b"], "af.duration_seconds": 41.2, "ok": True, "x": None},
    )
    assert load_event(dump_event(event)) == event


def test_dump_is_a_single_line() -> None:
    assert "\n" not in dump_event(make())


def test_frozen() -> None:
    with pytest.raises(FrozenInstanceError):
        make().counter = 5  # type: ignore[misc]


def test_asyncflow_style_event_has_no_monotonic_clock() -> None:
    event = make(source=Source.ASYNCFLOW, clock_id=None, t_mono=None)
    assert load_event(dump_event(event)) == event


def test_clock_fields_must_be_set_together() -> None:
    with pytest.raises(ValidationError):
        make(clock_id=None)
    with pytest.raises(ValidationError):
        make(t_mono=None)


@pytest.mark.parametrize("etype", sorted(RESERVED))
def test_reserved_types_cannot_be_emitted(etype: EventType) -> None:
    with pytest.raises(NotImplementedError):
        make(event_type=etype)


def test_reserved_set_is_registered_in_the_enum() -> None:
    assert {t.value for t in RESERVED} == {
        "proposal_received",
        "proposal_decided",
        "proposal_enacted",
        "result_delivered",
        "superseded",
    }


@pytest.mark.parametrize("missing", ["task_id", "attempt_id"])
def test_aeh_task_events_need_task_and_attempt(missing: str) -> None:
    with pytest.raises(ValidationError, match="needs task_id and attempt_id"):
        make(**{missing: None})


def test_foreign_sources_need_no_aeh_identity() -> None:
    event = make(source=Source.ASYNCFLOW, task_id="task.000042", attempt_id=None)
    assert event.attempt_id is None


def test_non_task_events_need_no_identity() -> None:
    make(event_type=ObservationEvent.RESOURCE_SAMPLE, task_id=None, attempt_id=None, attrs={})


@pytest.mark.parametrize("etype", [TaskEvent.TERMINAL, RunEvent.RUN_ENDED])
def test_outcome_is_required_and_checked(etype: EventType) -> None:
    assert make(event_type=etype, attrs={"outcome": "cancelled"}).attrs["outcome"] == "cancelled"
    with pytest.raises(ValidationError, match="outcome"):
        make(event_type=etype, attrs={})
    with pytest.raises(ValidationError, match="outcome"):
        make(event_type=etype, attrs={"outcome": "canceled"})


def test_aeh_failed_terminal_needs_failure_kind() -> None:
    failed = {"outcome": "failed"}
    with pytest.raises(ValidationError, match="failure_kind"):
        make(event_type=TaskEvent.TERMINAL, attrs=failed)
    with pytest.raises(ValidationError, match="failure_kind"):
        make(event_type=TaskEvent.TERMINAL, attrs={**failed, "failure_kind": "oom"})
    for kind in ("system", "stage_error", "upstream"):
        ok = make(event_type=TaskEvent.TERMINAL, attrs={**failed, "failure_kind": kind})
        assert ok.attrs["failure_kind"] == kind
    # AsyncFlow cannot say why, so its failed terminal needs none
    make(event_type=TaskEvent.TERMINAL, source=Source.ASYNCFLOW, attempt_id=None, attrs=failed)


def test_rejects_other_schema_versions_and_negative_fields() -> None:
    with pytest.raises(ValidationError):
        make(schema_version=1)  # a v1 file: the old schema is not read as the new one
    with pytest.raises(ValidationError):
        make(schema_version=3)
    with pytest.raises(ValidationError):
        make(counter=-1)
    with pytest.raises(ValidationError):
        make(pid=-1)


def test_strict_rejects_string_pid_and_unknown_type_string() -> None:
    with pytest.raises(ValidationError):
        make(pid="12")
    with pytest.raises(ValidationError):
        make(event_type="created")
    with pytest.raises(ValidationError):
        make(source="hadle")


def test_attrs_hold_scalars_and_lists_of_scalars_only() -> None:
    assert make(attrs={"x": [1, "a", None]}).attrs["x"] == [1, "a", None]
    with pytest.raises(ValidationError):
        make(attrs={"x": [[1], [2]]})
    with pytest.raises(ValidationError):
        make(attrs={"x": {"nested": 1}})
    assert make(attrs={"n": 0, "ok": False, "none": None}).attrs["n"] == 0


def test_replace_keeps_validation() -> None:
    with pytest.raises(ValidationError):
        replace(make(), counter=-5)


@pytest.mark.parametrize("missing", ["stage", "sub_stage"])
def test_an_aeh_created_event_must_say_its_stage_and_sub_stage(missing: str) -> None:
    with pytest.raises(ValidationError, match="needs stage and sub_stage"):
        make(event_type=TaskEvent.CREATED, **{missing: None})
    make(event_type=TaskEvent.CREATED, source=Source.ASYNCFLOW, attempt_id=None, **{missing: None})
