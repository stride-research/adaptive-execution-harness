"""Event schema v1: the envelope every observed event carries, and the registered event types."""

from __future__ import annotations

from dataclasses import field
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import ConfigDict, Field, TypeAdapter, model_validator
from pydantic.dataclasses import dataclass

SCHEMA_VERSION: Literal[1] = 1

Scalar = str | int | float | bool | None
AttrValue = Scalar | list[Scalar]


class EventType(StrEnum):
    """Every registered event type. Reserved ones are named but cannot be emitted yet."""

    CREATED = "created"  # task registered in the work graph
    READY = "ready"  # all dependencies done
    QUEUED = "queued"  # ready and about to be submitted (AsyncFlow run loop)
    ADMITTED = "admitted"  # admission control allowed it to start (core only)
    SUBMITTED = "submitted"  # handed to the execution backend
    BACKEND_STARTED = "backend_started"  # backend reports it running (parent clock)
    PAYLOAD_START = "payload_start"  # science function begins, inside the worker
    PAYLOAD_FINISH = "payload_finish"  # science function ends, inside the worker
    RESULT_AVAILABLE = "result_available"  # result reached the parent
    TERMINAL = "terminal"  # how an attempt ended, once per attempt (attrs["outcome"])
    ATTEMPT_FAILED = "attempt_failed"  # AEH only, extra to terminal(failed): failure_kind, reason
    STAGE_EVENT = "stage_event"  # inline, stage-defined (name and details in attrs)
    RESOURCE_SAMPLE = "resource_sample"  # periodic node or GPU utilization reading
    SOURCE_EVENT = "source_event"  # a source's event with no mapping yet, kept raw in attrs
    # Registered, not implemented. Names are placeholders until the controller contract fixes them.
    PROPOSAL_DECIDED = "proposal_decided"
    PROPOSAL_ENACTED = "proposal_enacted"
    CANCEL_REQUESTED = "cancel_requested"
    CANCEL_EFFECTIVE = "cancel_effective"


class Outcome(StrEnum):
    """How an attempt ended; the value of ``attrs["outcome"]`` on a terminal event."""

    COMPLETED = "completed"
    FAILED = "failed"
    CANCELED = "canceled"


RESERVED: frozenset[EventType] = frozenset(
    {
        EventType.PROPOSAL_DECIDED,
        EventType.PROPOSAL_ENACTED,
        EventType.CANCEL_REQUESTED,
        EventType.CANCEL_EFFECTIVE,
    }
)


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Event:
    """One immutable observed event.

    Not hashable, because ``attrs`` is a dict.

    Attributes:
        event_id: Unique id of this event.
        event_type: Registered type.
        run_id: Run this event belongs to.
        source: Which writer emitted it, e.g. ``handle``, ``worker`` or ``asyncflow``.
        schema_version: Schema version, 1 for this module.
        host: Host name of the emitting process.
        pid: Process id of the emitting process.
        clock_id: Identity of the monotonic clock behind ``t_mono``; None if the source has none.
        counter: This source's running event count, to detect lost events.
        t_mono: Monotonic nanoseconds; compare only within one ``clock_id``. None if no clock.
        t_utc: Wall-clock time, when available.
        t_received: Collector receipt time; None at emission.
        task_id: The emitting source's own task identifier, when the event concerns one task.
        backend: Execution backend the event concerns, when known.
        node: Node the event concerns, when known.
        kind: What sort of task it is, i.e. the stage or function name (``fold``, ``dock``).
        attrs: Writer-specific details, as scalars or lists of scalars. Source fields keep their
            origin as a key prefix, e.g. ``af.`` for AsyncFlow.
    """

    event_id: str
    event_type: EventType
    run_id: str
    source: str
    schema_version: Literal[1]
    host: str
    pid: Annotated[int, Field(ge=0)]
    clock_id: str | None
    counter: Annotated[int, Field(ge=0)]
    t_mono: Annotated[int, Field(ge=0)] | None
    t_utc: datetime | None
    t_received: datetime | None
    task_id: str | None = None
    backend: str | None = None
    node: str | None = None
    kind: str | None = None
    attrs: dict[str, AttrValue] = field(default_factory=dict)

    @model_validator(mode="after")
    def _check_rules(self) -> Self:
        if self.event_type in RESERVED:
            raise NotImplementedError(f"event type {self.event_type.value} is reserved")
        if (self.clock_id is None) != (self.t_mono is None):
            raise ValueError("clock_id and t_mono must be set together or both None")
        return self


_ADAPTER: TypeAdapter[Event] = TypeAdapter(Event)


def dump_event(event: Event) -> str:
    """Serialize an event as one JSON object, ready to be one JSONL line.

    Args:
        event: The event to serialize.

    Returns:
        A single-line JSON string.
    """
    return _ADAPTER.dump_json(event).decode()


def load_event(text: str) -> Event:
    """Parse one JSON object into an event.

    Args:
        text: A JSON string produced by ``dump_event``.

    Returns:
        The validated event.

    Raises:
        pydantic.ValidationError: If the text is not a valid event.
    """
    return _ADAPTER.validate_json(text)
