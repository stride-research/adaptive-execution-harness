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

    # Run
    RUN_STARTED = "run_started"  # the driver starts one job attempt of the pipeline
    RUN_ENDED = "run_ended"  # the driver finishes; attrs["outcome"]
    # Task lifecycle, in order
    CREATED = "created"  # task registered in the work graph
    READY = "ready"  # all dependencies done
    QUEUED = "queued"  # ready and about to be submitted (AsyncFlow run loop)
    ADMITTED = "admitted"  # admission control allowed it to start (core only)
    SUBMITTED = "submitted"  # handed to the execution backend
    BACKEND_STARTED = "backend_started"  # backend reports it running (parent clock)
    PAYLOAD_START = "payload_start"  # science function begins, inside the worker
    PAYLOAD_FINISH = "payload_finish"  # science function ends, inside the worker
    RESULT_AVAILABLE = "result_available"  # the parent can use the validated result
    TERMINAL = "terminal"  # logical end: the runtime reports the outcome (attrs["outcome"])
    TERMINAL_PHYSICAL = "terminal_physical"  # confirmed: the process really ended
    RESOURCES_RELEASED = "resources_released"  # the held resource is free again
    ATTEMPT_FAILED = "attempt_failed"  # AEH only, extra to terminal(failed): failure_kind, reason
    # Other observations
    STAGE_EVENT = "stage_event"  # inline, stage-defined (name and details in attrs)
    RESOURCE_SAMPLE = "resource_sample"  # periodic node or GPU utilization reading
    SOURCE_EVENT = "source_event"  # a source's event with no mapping yet, kept raw in attrs
    # Reserved: H and D only (no controller or Coordinator in S and A). Names may change once
    # the controller contract is agreed.
    PROPOSAL_RECEIVED = "proposal_received"  # proposal read by the harness
    PROPOSAL_DECIDED = "proposal_decided"  # response: accepted, deferred, rejected, duplicated
    PROPOSAL_ENACTED = "proposal_enacted"  # applied: the version changed
    RESULT_DELIVERED = "result_delivered"  # result released to the controller
    SUPERSEDED = "superseded"  # a task's lineage was dropped by an applied proposal
    CANCEL_REQUESTED = "cancel_requested"  # cancellation asked for
    CANCEL_ACKNOWLEDGED = "cancel_acknowledged"  # the runtime accepted it (logical)
    CANCEL_UNSUPPORTED = "cancel_unsupported"  # the backend cannot cancel; the task runs on


class Outcome(StrEnum):
    """How an attempt or run ended; the value of ``attrs["outcome"]`` on terminal and run_ended."""

    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


RESERVED: frozenset[EventType] = frozenset(
    {
        EventType.PROPOSAL_RECEIVED,
        EventType.PROPOSAL_DECIDED,
        EventType.PROPOSAL_ENACTED,
        EventType.RESULT_DELIVERED,
        EventType.SUPERSEDED,
        EventType.CANCEL_REQUESTED,
        EventType.CANCEL_ACKNOWLEDGED,
        EventType.CANCEL_UNSUPPORTED,
    }
)

# Events about one attempt of one task. AEH's own writers must name both the task and the attempt.
TASK_EVENTS: frozenset[EventType] = frozenset(
    {
        EventType.CREATED,
        EventType.READY,
        EventType.QUEUED,
        EventType.ADMITTED,
        EventType.SUBMITTED,
        EventType.BACKEND_STARTED,
        EventType.PAYLOAD_START,
        EventType.PAYLOAD_FINISH,
        EventType.RESULT_AVAILABLE,
        EventType.TERMINAL,
        EventType.TERMINAL_PHYSICAL,
        EventType.RESOURCES_RELEASED,
        EventType.ATTEMPT_FAILED,
    }
)

# Writers that are not AEH and do not know AEH's ids. Their task_id is their own (AsyncFlow's uid,
# one per attempt), joined to an AEH attempt later, so the identity rule does not apply to them.
FOREIGN_SOURCES: frozenset[str] = frozenset({"asyncflow"})

# Events that must say how something ended.
_OUTCOME_EVENTS = frozenset({EventType.TERMINAL, EventType.RUN_ENDED})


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
        local_seq: This writer's running event number from 0, to detect lost events.
        t_mono: Monotonic nanoseconds; compare only within one ``clock_id``. None if no clock.
        t_utc: Wall-clock time, when available.
        t_received: Collector receipt time; None at emission.
        task_id: The task the event concerns. AEH's ``TaskId`` for AEH writers, the runtime's
            own id for a foreign source.
        attempt_id: Which try of that task. Required with ``task_id`` on task events from AEH
            writers; foreign sources do not know it.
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
    local_seq: Annotated[int, Field(ge=0)]
    t_mono: Annotated[int, Field(ge=0)] | None
    t_utc: datetime | None
    t_received: datetime | None
    task_id: str | None = None
    attempt_id: str | None = None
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
        aeh_task_event = self.event_type in TASK_EVENTS and self.source not in FOREIGN_SOURCES
        if aeh_task_event and (self.task_id is None or self.attempt_id is None):
            raise ValueError(
                f"{self.event_type.value} from {self.source} needs task_id and attempt_id"
            )
        if self.event_type in _OUTCOME_EVENTS and self.attrs.get("outcome") not in set(Outcome):
            raise ValueError(
                f"{self.event_type.value} needs attrs['outcome'] in {[o.value for o in Outcome]}"
            )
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
