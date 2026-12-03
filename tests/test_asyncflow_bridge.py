"""Tests for the AsyncFlow bridge and the JSONL sink, using fake telemetry events."""

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import (
    Event,
    EventType,
    ObservationEvent,
    Outcome,
    TaskEvent,
    load_event,
)
from aeh.observe.events.sink import JsonlSink
from aeh.observe.sources.asyncflow import AsyncFlowBridge, attach


@dataclass
class FakeEvent:
    event_type: str
    task_id: str | None = "task.000007"
    event_time: float | None = 1764333600.5
    backend: str | None = "dragon"
    node_id: str | None = None
    attributes: dict[str, Any] | None = field(default_factory=dict)
    duration_seconds: float | None = None
    error_type: str | None = None
    cpu_percent: float | None = None
    gpu_percent: float | None = None
    gpu_id: int | None = None


def collect() -> tuple[AsyncFlowBridge, list[Event]]:
    out: list[Event] = []
    return AsyncFlowBridge(Emitter("run-1", out.append)), out


@pytest.mark.parametrize(
    ("name", "etype", "outcome"),
    [
        ("TaskCreated", TaskEvent.CREATED, None),
        ("asyncflow.TaskResolved", TaskEvent.READY, None),
        ("TaskQueued", TaskEvent.QUEUED, None),
        ("TaskSubmitted", TaskEvent.SUBMITTED, None),
        ("TaskStarted", TaskEvent.BACKEND_STARTED, None),
        ("TaskCompleted", TaskEvent.TERMINAL, Outcome.COMPLETED),
        ("TaskFailed", TaskEvent.TERMINAL, Outcome.FAILED),
        ("TaskCanceled", TaskEvent.TERMINAL, Outcome.CANCELLED),
        ("ResourceUpdate", ObservationEvent.RESOURCE_SAMPLE, None),
    ],
)
def test_mapping(name: str, etype: EventType, outcome: Outcome | None) -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent(name))
    (event,) = out
    assert event.event_type is etype
    assert event.attrs.get("outcome") == outcome
    assert event.task_id == "task.000007"
    assert event.source == "asyncflow"


def test_asyncflow_failure_needs_no_failure_kind() -> None:
    # AsyncFlow cannot tell a killed worker from a raising payload; only AEH must say why.
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskFailed"))
    (event,) = out
    assert event.attrs["outcome"] == "failed"
    assert "failure_kind" not in event.attrs


def test_unmapped_type_is_kept_as_source_event() -> None:
    bridge, out = collect()
    bridge.on_event(
        FakeEvent("asyncflow.DataQualityChecked", attributes={"score": 0.97, "rows": 1000})
    )
    (event,) = out
    assert event.event_type is ObservationEvent.SOURCE_EVENT
    assert event.attrs["af.event_type"] == "asyncflow.DataQualityChecked"
    assert event.attrs["af.score"] == 0.97
    assert event.attrs["af.rows"] == 1000


def test_no_monotonic_clock_and_utc_from_event_time() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskStarted", event_time=1764333600.5))
    (event,) = out
    assert event.clock_id is None
    assert event.t_mono is None
    assert event.t_utc is not None
    assert event.t_utc.timestamp() == 1764333600.5
    assert event.t_received is not None


def test_counter_increments_for_every_event() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskCreated"))
    bridge.on_event(FakeEvent("SomethingNew"))
    bridge.on_event(FakeEvent("TaskSubmitted"))
    assert [e.counter for e in out] == [0, 1, 2]


def test_shared_fields_go_to_the_envelope_and_the_rest_to_af_attrs() -> None:
    bridge, out = collect()
    bridge.on_event(
        FakeEvent(
            "TaskCompleted",
            node_id="node042",
            duration_seconds=41.2,
            attributes={
                "asyncflow.workflow_id": "wf-1",
                "executable": "fold",
                "depends_on": ["task.000001", "task.000002"],
            },
        )
    )
    event = out[0]
    assert (event.task_id, event.backend, event.node) == ("task.000007", "dragon", "node042")
    assert event.sub_stage == "fold"
    assert event.attrs == {
        "outcome": "completed",
        "af.duration_seconds": 41.2,
        "af.workflow_id": "wf-1",
        "af.depends_on": ["task.000001", "task.000002"],
    }


def test_empty_or_missing_executable_gives_no_kind() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskCreated", attributes={"executable": ""}))
    bridge.on_event(FakeEvent("ResourceUpdate", task_id=None, attributes=None))
    assert [e.sub_stage for e in out] == [None, None]
    assert all("af.executable" not in e.attrs for e in out)


def test_none_values_are_left_out() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("ResourceUpdate", gpu_id=1, gpu_percent=97.0, cpu_percent=None))
    assert out[0].attrs == {"af.gpu_id": 1, "af.gpu_percent": 97.0}


def test_non_scalar_values_are_stored_as_json_text() -> None:
    bridge, out = collect()
    bridge.on_event(FakeEvent("TaskCreated", attributes={"nodes": [{"id": "n1", "gpus": 2}]}))
    assert out[0].attrs["af.nodes"] == '[{"id": "n1", "gpus": 2}]'


def test_missing_optional_fields_are_tolerated() -> None:
    bridge, out = collect()
    bridge.on_event(
        FakeEvent("TaskCreated", task_id=None, event_time=None, backend=None, attributes=None)
    )
    assert out[0].t_utc is None
    assert out[0].task_id is None
    assert out[0].attrs == {}


def test_sink_writes_jsonl_that_loads_back(tmp_path: Path) -> None:
    sink = JsonlSink(tmp_path / "events" / "asyncflow.jsonl")
    bridge = AsyncFlowBridge(Emitter("run-1", sink.write))
    bridge.on_event(FakeEvent("TaskCreated"))
    bridge.on_event(FakeEvent("TaskSubmitted"))
    sink.close()
    lines = (tmp_path / "events" / "asyncflow.jsonl").read_text().splitlines()
    assert [load_event(line).event_type for line in lines] == [
        TaskEvent.CREATED,
        TaskEvent.SUBMITTED,
    ]


def test_sink_counts_writes_after_close(tmp_path: Path) -> None:
    sink = JsonlSink(tmp_path / "a.jsonl")
    sink.close()
    bridge = AsyncFlowBridge(Emitter("run-1", sink.write))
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


@pytest.mark.parametrize(
    ("label", "attempt_id"),
    [
        ("t-fold-dock1-3-a1", "t-fold-dock1-3-a1"),  # set by the Handle
        (None, None),  # no label: a block, or a call outside the Handle
        ("wf-1a2b3c4d", None),  # AsyncFlow's own workflow name, not an attempt id
    ],
)
def test_attempt_id_comes_from_the_call_label(label: str | None, attempt_id: str | None) -> None:
    bridge, out = collect()
    attrs = {} if label is None else {"asyncflow.workflow_id": label}
    bridge.on_event(FakeEvent("TaskSubmitted", attributes=attrs))
    (event,) = out
    assert event.attempt_id == attempt_id
    assert event.task_id == "task.000007"  # AsyncFlow's uid stays the task_id
