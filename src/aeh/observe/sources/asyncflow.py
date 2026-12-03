"""Bridge from AsyncFlow's telemetry stream to AEH events.

A supplement to AEH's own writers (the Handle and worker instrumentation), which stamp monotonic
clocks. In S and A, AsyncFlow is the only source for ready, queued and submitted; it carries
wall-clock time only. Duck-typed on the event attributes, so nothing here imports AsyncFlow or
RHAPSODY. The Handle passes each call's AEH attempt id as AsyncFlow's ``workflow_id`` label; the
bridge turns it into the event's ``attempt_id``. Every source field survives, under the ``af.``
key prefix, and an event type with no mapping is kept as ``source_event`` rather than dropped.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any, Protocol

from aeh.contract.ids import AttemptId
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import (
    AttrValue,
    Event,
    EventType,
    ObservationEvent,
    Outcome,
    Source,
    TaskEvent,
)
from aeh.observe.timing.clock import Stamp

SOURCE = Source.ASYNCFLOW
PREFIX = "af."

# AsyncFlow or RHAPSODY event name -> (our type, extra attrs).
_MAP: dict[str, tuple[EventType, dict[str, AttrValue]]] = {
    "TaskCreated": (TaskEvent.CREATED, {}),
    "asyncflow.TaskResolved": (TaskEvent.READY, {}),
    "TaskQueued": (TaskEvent.QUEUED, {}),
    "TaskSubmitted": (TaskEvent.SUBMITTED, {}),
    "TaskStarted": (TaskEvent.BACKEND_STARTED, {}),
    "TaskCompleted": (TaskEvent.TERMINAL, {"outcome": Outcome.COMPLETED.value}),
    "TaskFailed": (TaskEvent.TERMINAL, {"outcome": Outcome.FAILED.value}),
    "TaskCanceled": (TaskEvent.TERMINAL, {"outcome": Outcome.CANCELLED.value}),
    "ResourceUpdate": (ObservationEvent.RESOURCE_SAMPLE, {}),
}

# Key in the source's ``attributes`` that names the task's function. It becomes ``sub_stage``.
_SUB_STAGE_KEY = "executable"

# Key in the source's ``attributes`` holding the call's label. The Handle sets it to the attempt id.
_LABEL_KEY = "asyncflow.workflow_id"

# Source fields that land in the envelope instead of attrs.
_ENVELOPE = frozenset(
    {"event_type", "event_time", "task_id", "backend", "node_id", "attributes", "attrs"}
)


class TelemetryEvent(Protocol):
    """The attributes of an AsyncFlow or RHAPSODY telemetry event that the bridge reads."""

    event_type: str
    task_id: str | None
    event_time: float | None
    backend: str | None
    node_id: str | None
    attributes: dict[str, Any] | None


def _attr(value: Any) -> AttrValue:
    """Coerce a source value into something the schema can hold.

    Args:
        value: Any value from a source event.

    Returns:
        The value itself when it is a scalar or a list of scalars, else its JSON text.
    """
    scalar = (str, int, float, bool)
    if value is None or isinstance(value, scalar):
        return value
    if isinstance(value, list | tuple) and all(v is None or isinstance(v, scalar) for v in value):
        return list(value)
    return json.dumps(value, default=str)


def _key(name: str) -> str:
    """Prefix a source field name, dropping a redundant ``asyncflow.`` namespace.

    Args:
        name: Field or attribute name as the source spells it.

    Returns:
        The ``af.``-prefixed key.
    """
    return PREFIX + name.removeprefix("asyncflow.")


def _passthrough(ev: Any) -> dict[str, AttrValue]:
    """Collect every source field that has no envelope slot.

    Top-level fields (``duration_seconds``, ``cpu_percent``, ...) and the entries of the source's
    ``attributes`` dict both become ``af.*`` keys, except the one that becomes ``sub_stage``. Fields
    whose value is None are left out.

    Args:
        ev: A source telemetry event.

    Returns:
        The ``af.*`` attrs.
    """
    out: dict[str, AttrValue] = {}
    for name, value in vars(ev).items():
        if name not in _ENVELOPE and value is not None:
            out[_key(name)] = _attr(value)
    source_attrs = getattr(ev, "attributes", None)
    if isinstance(source_attrs, dict):
        for name, value in source_attrs.items():
            if value is not None and name != _SUB_STAGE_KEY:
                out[_key(str(name))] = _attr(value)
    return out


def _sub_stage(ev: Any) -> str | None:
    """Read the task's stage or function name from a source event.

    Args:
        ev: A source telemetry event.

    Returns:
        The name, or None when the event has none (an empty name counts as none).
    """
    source_attrs = getattr(ev, "attributes", None)
    if not isinstance(source_attrs, dict):
        return None
    name = source_attrs.get(_SUB_STAGE_KEY)
    return name if isinstance(name, str) and name else None


def _attempt_id(ev: Any) -> str | None:
    """Read the AEH attempt id from the call's label.

    Examples:
        label ``"t-fold-dock1-3-a1"`` -> ``"t-fold-dock1-3-a1"``
        no label (a block, or a call that did not go through the Handle) -> None
        label ``"wf-1a2b3c4d"`` (an AsyncFlow workflow name, not an attempt id) -> None

    Args:
        ev: A source telemetry event.

    Returns:
        The attempt id, or None when the label is missing or is not an AEH attempt id.
    """
    source_attrs = getattr(ev, "attributes", None)
    label = source_attrs.get(_LABEL_KEY) if isinstance(source_attrs, dict) else None
    if not isinstance(label, str):
        return None
    try:
        AttemptId.parse(label)
    except ValueError:
        return None
    return label


class AsyncFlowBridge:
    """Translate AsyncFlow telemetry events into AEH events, written through the process's Emitter.

    AsyncFlow gives wall-clock time only, so ``clock_id`` and ``t_mono`` stay None and ``t_utc``
    is the event's own time; the receipt time goes to ``t_received``. ``task_id`` is AsyncFlow's
    uid, ``attempt_id`` the AEH attempt from the call's label, and ``sub_stage`` the function name
    AsyncFlow reports as ``executable``.
    """

    def __init__(self, emitter: Emitter) -> None:
        """Create the bridge.

        Args:
            emitter: The process's emitter, shared with any other writer in this process.
        """
        self._emitter = emitter

    def on_event(self, ev: TelemetryEvent) -> Event:
        """Telemetry callback: translate one event and emit it.

        An unmapped event type becomes ``source_event`` with its name in
        ``attrs["af.event_type"]``.

        Args:
            ev: An AsyncFlow or RHAPSODY telemetry event.

        Returns:
            The AEH event written.
        """
        mapped = _MAP.get(ev.event_type)
        if mapped is None:
            etype: EventType = ObservationEvent.SOURCE_EVENT
            attrs: dict[str, AttrValue] = {PREFIX + "event_type": ev.event_type}
        else:
            etype, extra = mapped
            attrs = dict(extra)
        attrs.update(_passthrough(ev))
        t_utc = None if ev.event_time is None else datetime.fromtimestamp(ev.event_time, UTC)
        return self._emitter.emit(
            event_type=etype,
            source=SOURCE,
            stamp=Stamp(clock_id=None, t_mono=None, t_utc=t_utc),
            t_received=datetime.now(UTC),
            task_id=ev.task_id,
            attempt_id=_attempt_id(ev),
            backend=ev.backend,
            node=ev.node_id,
            sub_stage=_sub_stage(ev),
            attrs=attrs,
        )


async def attach(flow: Any, bridge: AsyncFlowBridge, resource_poll_interval: float = 30.0) -> Any:
    """Start AsyncFlow telemetry on ``flow`` and subscribe the bridge to it.

    Args:
        flow: An AsyncFlow ``WorkflowEngine`` (anything with ``start_telemetry``).
        bridge: The bridge whose ``on_event`` receives every event.
        resource_poll_interval: Seconds between AsyncFlow's resource polls. Each poll adds one
            ``resource_sample`` per node and per GPU to the log.

    Returns:
        The telemetry manager, so the caller can stop it.
    """
    telemetry = await flow.start_telemetry(resource_poll_interval=resource_poll_interval)
    telemetry.subscribe(bridge.on_event)
    return telemetry
