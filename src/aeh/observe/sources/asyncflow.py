"""Bridge from AsyncFlow's telemetry stream to AEH events.

A supplement to AEH's own writers (the Handle, AEH's RHAPSODY callback, worker instrumentation),
which stamp monotonic clocks. In S and A, AsyncFlow is the only source for ready, queued and
submitted; it carries wall-clock time only. Duck-typed on the event attributes, so nothing
here imports AsyncFlow or RHAPSODY. Every source field survives, under the ``af.`` key prefix,
and an event type with no mapping is kept as ``source_event`` rather than dropped.
"""

from __future__ import annotations

import json
import os
import socket
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Protocol

from aeh.observe.events.schema import (
    SCHEMA_VERSION,
    AttrValue,
    Event,
    EventType,
    ObservationEvent,
    Outcome,
    TaskEvent,
)

SOURCE = "asyncflow"
PREFIX = "af."

# AsyncFlow or RHAPSODY event name -> (our type, extra attrs).
_MAP: dict[str, tuple[EventType, dict[str, AttrValue]]] = {
    "TaskCreated": (TaskEvent.CREATED, {}),
    "asyncflow.TaskResolved": (TaskEvent.READY, {}),
    "TaskQueued": (TaskEvent.QUEUED, {}),
    "TaskSubmitted": (TaskEvent.SUBMITTED, {}),
    "TaskStarted": (TaskEvent.BACKEND_STARTED, {}),
    "TaskCompleted": (TaskEvent.TERMINAL_LOGICAL, {"outcome": Outcome.COMPLETED.value}),
    "TaskFailed": (TaskEvent.TERMINAL_LOGICAL, {"outcome": Outcome.FAILED.value}),
    "TaskCanceled": (TaskEvent.TERMINAL_LOGICAL, {"outcome": Outcome.CANCELLED.value}),
    "ResourceUpdate": (ObservationEvent.RESOURCE_SAMPLE, {}),
}

# Key in the source's ``attributes`` that names the task's stage or function. It becomes ``kind``.
_KIND_KEY = "executable"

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
    ``attributes`` dict both become ``af.*`` keys, except the one that becomes ``kind``. Fields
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
            if value is not None and name != _KIND_KEY:
                out[_key(str(name))] = _attr(value)
    return out


def _kind(ev: Any) -> str | None:
    """Read the task's stage or function name from a source event.

    Args:
        ev: A source telemetry event.

    Returns:
        The name, or None when the event has none (an empty name counts as none).
    """
    source_attrs = getattr(ev, "attributes", None)
    if not isinstance(source_attrs, dict):
        return None
    name = source_attrs.get(_KIND_KEY)
    return name if isinstance(name, str) and name else None


class AsyncFlowBridge:
    """Translate AsyncFlow telemetry events into AEH events and hand them to a sink.

    The events carry only wall-clock time, so ``clock_id`` and ``t_mono`` stay None and ``t_utc``
    comes from the event's own time. ``task_id`` is AsyncFlow's uid, to be joined to an AEH
    ``TaskId`` later, and ``kind`` is the function name AsyncFlow reports as ``executable``.
    """

    def __init__(self, run_id: str, emit: Callable[[Event], None]) -> None:
        """Create the bridge.

        Args:
            run_id: Run these events belong to.
            emit: Receives each translated event, e.g. ``JsonlSink.write``.
        """
        self._run_id = run_id
        self._emit = emit
        self._host = socket.gethostname()
        self._seq = 0

    def translate(self, ev: TelemetryEvent) -> Event:
        """Translate one telemetry event.

        Args:
            ev: An AsyncFlow or RHAPSODY telemetry event.

        Returns:
            The AEH event. An unmapped event type becomes ``source_event`` with its name in
            ``attrs["af.event_type"]``.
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
        event = Event(
            event_id=uuid.uuid4().hex,
            event_type=etype,
            run_id=self._run_id,
            source=SOURCE,
            schema_version=SCHEMA_VERSION,
            host=self._host,
            pid=os.getpid(),
            clock_id=None,
            counter=self._seq,
            t_mono=None,
            t_utc=t_utc,
            t_received=datetime.now(UTC),
            task_id=ev.task_id,
            backend=ev.backend,
            node=ev.node_id,
            kind=_kind(ev),
            attrs=attrs,
        )
        self._seq += 1
        return event

    def on_event(self, ev: TelemetryEvent) -> None:
        """Telemetry callback: translate the event and pass it on.

        Args:
            ev: An AsyncFlow or RHAPSODY telemetry event.
        """
        self._emit(self.translate(ev))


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
