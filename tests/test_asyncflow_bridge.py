"""Tests for the AsyncFlow bridge and the JSONL sink, using fake telemetry events."""

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from aeh.observe.asyncflow_bridge import AsyncFlowBridge, attach
from aeh.observe.events import Event, EventType, Outcome, load_event
from aeh.observe.sink import JsonlSink


@dataclass
class FakeEvent:
    event_type: str
    task_id: str | None = "task.000007"
    event_time: float | None = 1764333600.5
    backend: str | None = "dragon"
    node_id: str | None = None
    attributes: dict[str, Any] | None = field(default_factory=dict)


def collect() -> tuple[AsyncFlowBridge, list[Event]]:
    out: list[Event] = []
    return AsyncFlowBridge("run-1", out.append), out


@pytest.mark.parametrize(
    ("name", "etype", "outcome"),
    [
        ("TaskCreated", EventType.CREATED, None),
        ("asyncflow.TaskResolved", EventType.READY, None),
        ("TaskSubmitted", EventType.SUBMITTED, None),
        ("TaskStarted", EventType.BACKEND_STARTED, None),
        ("TaskCompleted", EventType.TERMINAL, Outcome.COMPLETED),
        ("TaskFailed", EventType.TERMINAL, Outcome.FAILED),
        ("TaskCanceled", EventType.TERMINAL, Outcome.CANCELED),
    ],
)
def test_mapping(name: str, etype: EventType, outcome: Outcome | None) -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent(name))
    (event,) = out
    assert event.event_type is etype
    assert event.attrs.get("outcome") == outcome
    assert event.attrs["asyncflow_uid"] == "task.000007"
    assert event.source == "asyncflow"


def test_bridge_never_emits_attempt_failed() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskFailed"))
    assert [e.event_type for e in out] == [EventType.TERMINAL]


def test_unmapped_types_are_ignored() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskQueued"))
    bridge.on_event(FakeEvent("ResourceUpdate", task_id=None))
    assert out == []


def test_no_monotonic_clock_and_utc_from_event_time() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskStarted", event_time=1764333600.5))
    (event,) = out
    assert event.clock_id is None
    assert event.t_mono is None
    assert event.t_utc is not None
    assert event.t_utc.timestamp() == 1764333600.5
    assert event.t_received is not None


def test_counter_increments_only_for_emitted_events() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskCreated"))
    bridge.on_event(FakeEvent("TaskQueued"))
    bridge.on_event(FakeEvent("TaskSubmitted"))
    assert [e.counter for e in out] == [0, 1]


def test_extra_fields_become_attrs() -> None:
    bridge, out = collect()
    bridge.on_event(
        FakeEvent(
            "TaskStarted",
            node_id="node042",
            attributes={"asyncflow.workflow_id": "wf-1", "depends_on": ["task.000001"]},
        )
    )
    attrs = out[0].attrs
    assert attrs["node_id"] == "node042"
    assert attrs["backend"] == "dragon"
    assert attrs["workflow_id"] == "wf-1"
    assert "depends_on" not in attrs


def test_missing_optional_fields_are_tolerated() -> None:
    bridge, out = collect()
    bridge.on_event(
        FakeEvent("TaskCreated", task_id=None, event_time=None, backend=None, attributes=None)
    )
    assert out[0].t_utc is None
    assert "asyncflow_uid" not in out[0].attrs


def test_sink_writes_jsonl_that_loads_back(tmp_path: Path) -> None:
    sink = JsonlSink(tmp_path / "events" / "asyncflow.jsonl")
    bridge = AsyncFlowBridge("run-1", sink.write)
    bridge.on_event(FakeEvent("TaskCreated"))
    bridge.on_event(FakeEvent("TaskSubmitted"))
    sink.close()
    lines = (tmp_path / "events" / "asyncflow.jsonl").read_text().splitlines()
    assert [load_event(line).event_type for line in lines] == [
        EventType.CREATED,
        EventType.SUBMITTED,
    ]


def test_sink_counts_writes_after_close(tmp_path: Path) -> None:
    sink = JsonlSink(tmp_path / "a.jsonl")
    sink.close()
    bridge = AsyncFlowBridge("run-1", sink.write)
    bridge.on_event(FakeEvent("TaskCreated"))
    assert sink.dropped == 1


class FakeTelemetry:
    def __init__(self) -> None:
        self.callbacks: list[Any] = []

    def subscribe(self, callback: Any) -> None:
        self.callbacks.append(callback)


class FakeFlow:
    def __init__(self) -> None:
        self.telemetry = FakeTelemetry()
        self.kwargs: dict[str, Any] = {}

    async def start_telemetry(self, **kwargs: Any) -> FakeTelemetry:
        self.kwargs = kwargs
        return self.telemetry


def test_attach_starts_telemetry_and_subscribes() -> None:
    flow = FakeFlow()
    bridge, out = collect()
    result = asyncio.run(attach(flow, bridge, resource_poll_interval=45.0))
    assert result is flow.telemetry
    assert flow.kwargs == {"resource_poll_interval": 45.0}
    flow.telemetry.callbacks[0](FakeEvent("TaskStarted"))
    assert len(out) == 1
