"""Bridge from AsyncFlow's telemetry stream to AEH events.

Needed in S and A, where no AEH core exists and only AsyncFlow knows when a task became ready,
was submitted, or started on the backend. Duck-typed on the event attributes, so nothing here
imports AsyncFlow or RHAPSODY.
"""

from __future__ import annotations

import os
import socket
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Protocol

from aeh.observe.events import SCHEMA_VERSION, AttrValue, Event, EventType, Outcome

SOURCE = "asyncflow"

# AsyncFlow event name -> (our type, extra attrs). TaskQueued and ResourceUpdate are not mapped.
_MAP: dict[str, tuple[EventType, dict[str, AttrValue]]] = {
    "TaskCreated": (EventType.CREATED, {}),
    "asyncflow.TaskResolved": (EventType.READY, {}),
    "TaskSubmitted": (EventType.SUBMITTED, {}),
    "TaskStarted": (EventType.BACKEND_STARTED, {}),
    "TaskCompleted": (EventType.TERMINAL, {"outcome": Outcome.COMPLETED.value}),
    "TaskFailed": (EventType.TERMINAL, {"outcome": Outcome.FAILED.value}),
    "TaskCanceled": (EventType.TERMINAL, {"outcome": Outcome.CANCELED.value}),
}


class TelemetryEvent(Protocol):
    """The attributes of an AsyncFlow or RHAPSODY telemetry event that the bridge reads."""

    event_type: str
    task_id: str | None
    event_time: float | None
    backend: str | None
    node_id: str | None
    attributes: dict[str, Any] | None


class AsyncFlowBridge:
    """Translate AsyncFlow telemetry events into AEH events and hand them to a sink.

    The events carry only wall-clock time, so ``clock_id`` and ``t_mono`` stay None and ``t_utc``
    comes from the event's own time. Tasks are identified by AsyncFlow's uid in
    ``attrs["asyncflow_uid"]``, to be joined to a ``TaskId`` later.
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
        self._counter = 0

    def translate(self, ev: TelemetryEvent) -> Event | None:
        """Translate one telemetry event.

        Args:
            ev: An AsyncFlow telemetry event.

        Returns:
            The AEH event, or None when this event type is not mapped.
        """
        mapped = _MAP.get(ev.event_type)
        if mapped is None:
            return None
        etype, extra = mapped
        attrs: dict[str, AttrValue] = dict(extra)
        if ev.task_id is not None:
            attrs["asyncflow_uid"] = ev.task_id
        if ev.backend is not None:
            attrs["backend"] = ev.backend
        if ev.node_id is not None:
            attrs["node_id"] = ev.node_id
        source_attrs = ev.attributes if isinstance(ev.attributes, dict) else {}
        workflow = source_attrs.get("asyncflow.workflow_id")
        if isinstance(workflow, str):
            attrs["workflow_id"] = workflow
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
            counter=self._counter,
            t_mono=None,
            t_utc=t_utc,
            t_received=datetime.now(UTC),
            attrs=attrs,
        )
        self._counter += 1
        return event

    def on_event(self, ev: TelemetryEvent) -> None:
        """Telemetry callback: translate the event and pass it on if it is mapped.

        Args:
            ev: An AsyncFlow telemetry event.
        """
        event = self.translate(ev)
        if event is not None:
            self._emit(event)


async def attach(flow: Any, bridge: AsyncFlowBridge, resource_poll_interval: float = 30.0) -> Any:
    """Start AsyncFlow telemetry on ``flow`` and subscribe the bridge to it.

    Args:
        flow: An AsyncFlow ``WorkflowEngine`` (anything with ``start_telemetry``).
        bridge: The bridge whose ``on_event`` receives every event.
        resource_poll_interval: Seconds between AsyncFlow's resource polls. The bridge ignores
            those events, so keep this long to limit overhead.

    Returns:
        The telemetry manager, so the caller can stop it.
    """
    telemetry = await flow.start_telemetry(resource_poll_interval=resource_poll_interval)
    telemetry.subscribe(bridge.on_event)
    return telemetry
