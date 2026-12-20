"""Event schema v2: the envelope every observed event carries, and the registered event types.

Version history:

* v1: first schema. ``kind`` held the worker's name, or the stage on a ``stage_event``.
* v2: ``kind`` is replaced by two fields, ``stage`` (the pipeline stage) and ``sub_stage`` (the
  worker's name). A v1 file is rejected on its ``schema_version``.
"""

from __future__ import annotations

from dataclasses import field
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import ConfigDict, Field, TypeAdapter, model_validator
from pydantic.dataclasses import dataclass

SCHEMA_VERSION: Literal[2] = 2

Scalar = str | int | float | bool | None
AttrValue = Scalar | list[Scalar]


# Event types are grouped into four enums, one per kind of thing an event is about. A field typed
# ``EventType`` accepts a member of any of them. Each value is unique across all four.
#
# Writers, named in the comments below:
#   AF = AsyncFlow bridge (aeh.observe.sources.asyncflow). Foreign source, wall clock only.
#        The only writer implemented today.
#   HD = AEH Handle, in the parent process (monotonic clock). Planned.
#   WK = worker instrumentation, inside the task process (monotonic clock). Planned.
#   CO = Coordinator, H and D only (monotonic clock). Planned.
#   DR = the driver that runs the pipeline, e.g. cnio_usecase's main.py. Planned.


# ---------------------------------------------------------------------------------------------
# Run: one job attempt of the whole pipeline
# ---------------------------------------------------------------------------------------------
class RunEvent(StrEnum):
    """Start and end of a run."""

    RUN_STARTED = "run_started"  # DR  the pipeline starts
    RUN_ENDED = "run_ended"  # DR  the pipeline ends; attrs["outcome"]


# ---------------------------------------------------------------------------------------------
# Task: one attempt of one task, in lifecycle order
# ---------------------------------------------------------------------------------------------
class TaskEvent(StrEnum):
    """Lifecycle of one attempt of one task, in order.

    ready, queued and submitted are AsyncFlow's points in every configuration. The Coordinator's
    own readiness, admission and dispatch are different points; dispatch to AsyncFlow is closer
    to ``created``. Its other points get their own types when the Coordinator is built.
    """

    CREATED = "created"  # AF HD  registered in the work graph
    READY = "ready"  # AF     AsyncFlow: all dependencies done
    QUEUED = "queued"  # AF     AsyncFlow's run loop picked it for submission
    ADMITTED = "admitted"  # CO     admission control allowed it to start
    SUBMITTED = "submitted"  # AF     AsyncFlow handed it to the execution backend
    BACKEND_STARTED = "backend_started"  # AF     the backend reports RUNNING
    PAYLOAD_START = "payload_start"  # WK     science function begins
    PAYLOAD_FINISH = "payload_finish"  # WK     science function ends
    RESULT_AVAILABLE = "result_available"  # CO     result validated, ready to release (H and D)
    TERMINAL = "terminal"  # AF HD  how the attempt ended: attrs["outcome"]; AEH adds failure_kind


# ---------------------------------------------------------------------------------------------
# Observation: things measured alongside tasks
# ---------------------------------------------------------------------------------------------
class ObservationEvent(StrEnum):
    """Measurements and records that are not task lifecycle points."""

    STAGE_EVENT = "stage_event"  # HD DR  stage boundary or stage-defined event (details in attrs)
    RESOURCE_SAMPLE = "resource_sample"  # AF     periodic node or GPU utilization reading
    MEMORY_SAMPLE = "memory_sample"  # DR     the job cgroup's memory, every memory_poll_s
    SOURCE_EVENT = "source_event"  # AF     a source's event with no mapping yet, kept raw


# ---------------------------------------------------------------------------------------------
# Control: proposals, delivery and supersession. H and D only, all reserved:
# S and A have no controller or Coordinator, so their metrics are not_applicable there.
# Names may change once the controller contract is agreed.
# ---------------------------------------------------------------------------------------------
class ControlEvent(StrEnum):
    """Steering by the scientific controller and its consequences. Reserved.

    Cancellation, physical termination and resource release are left out on purpose (2026-11-30):
    neither AsyncFlow nor RHAPSODY's Dragon backends observe a task's process ending on a normal
    completion, and cancellation is not needed yet. Add them with the H/D cancellation work.
    """

    PROPOSAL_RECEIVED = "proposal_received"  # CO  proposal read by the harness
    PROPOSAL_DECIDED = "proposal_decided"  # CO  accepted, deferred, rejected or duplicated
    PROPOSAL_ENACTED = "proposal_enacted"  # CO  applied: the graph version changed
    RESULT_DELIVERED = "result_delivered"  # CO  result released to the controller
    SUPERSEDED = "superseded"  # CO  a task's lineage was dropped by an applied proposal


EventType = RunEvent | TaskEvent | ObservationEvent | ControlEvent
RESERVED: frozenset[EventType] = frozenset(ControlEvent)


class Outcome(StrEnum):
    """How an attempt or run ended: ``attrs["outcome"]`` on terminal and run_ended."""

    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class FailureKind(StrEnum):
    """Why an attempt failed: ``attrs["failure_kind"]`` on a failed terminal AEH writes.

    It decides retrying: AEH retries a system failure once, as a new attempt with the same seed,
    and never retries the others. ``attrs["reason"]`` may add free text.
    """

    SYSTEM = "system"  # the worker died or was killed before the payload reported an outcome
    STAGE_ERROR = "stage_error"  # the science function itself raised
    UPSTREAM = "upstream"  # a dependency failed, so this attempt never ran


class Source(StrEnum):
    """Which writer emitted an event: one value per writer in the legend above."""

    ASYNCFLOW = "asyncflow"  # AF
    HANDLE = "handle"  # HD
    WORKER = "worker"  # WK
    COORDINATOR = "coordinator"  # CO
    DRIVER = "driver"  # DR


# Writers that are not AEH. Their task_id is their own (AsyncFlow's uid, one per attempt), so the
# identity rule does not apply to them. The AsyncFlow bridge fills attempt_id from the label the
# Handle passes at the call (``workflow_id``), and leaves it None for calls without one.
FOREIGN_SOURCES: frozenset[Source] = frozenset({Source.ASYNCFLOW})

# Events that must say how something ended.
_OUTCOME_EVENTS: frozenset[EventType] = frozenset({TaskEvent.TERMINAL, RunEvent.RUN_ENDED})


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Event:
    """One immutable observed event.

    Not hashable, because ``attrs`` is a dict.

    Attributes:
        event_id: Unique id of this event.
        event_type: Registered type, from any of the four groups.
        run_id: Run this event belongs to.
        source: Which writer emitted it.
        schema_version: Schema version, 2 for this module.
        host: Host name of the emitting process.
        pid: Process id of the emitting process.
        clock_id: Identity of the monotonic clock behind ``t_mono``; None if the source has none.
        counter: This process's running event number from 0 (the spec's ``local_seq``), to detect
            lost events.
        t_mono: Monotonic nanoseconds; compare only within one ``clock_id``. None if no clock.
        t_utc: Wall-clock time, when available.
        t_received: Collector receipt time; None at emission.
        task_id: The task the event concerns. AEH's ``TaskId`` for AEH writers, the runtime's
            own id for a foreign source.
        attempt_id: Which try of that task, e.g. ``t-fold-dock1-3-a2``. Required with
            ``task_id`` on task events from AEH writers. On AsyncFlow events, the attempt named by
            the call's label, or None when the call had none.
        backend: Execution backend the event concerns, when known.
        node: Node the event concerns, when known.
        stage: The pipeline stage the event is about (``dock``, ``fold``); None when it has none.
        sub_stage: The part of the stage a task event is about, i.e. the worker's name
            (``prescore``, ``fold_oligomer``); None for events that are not about a task.
        attrs: Writer-specific details, as scalars or lists of scalars. Source fields keep their
            origin as a key prefix, e.g. ``af.`` for AsyncFlow.
    """

    event_id: str
    event_type: EventType
    run_id: str
    source: Source
    schema_version: Literal[2]
    host: str
    pid: Annotated[int, Field(ge=0)]
    clock_id: str | None
    counter: Annotated[int, Field(ge=0)]
    t_mono: Annotated[int, Field(ge=0)] | None
    t_utc: datetime | None
    t_received: datetime | None
    task_id: str | None = None
    attempt_id: str | None = None
    backend: str | None = None
    node: str | None = None
    stage: str | None = None
    sub_stage: str | None = None
    attrs: dict[str, AttrValue] = field(default_factory=dict)

    @model_validator(mode="after")
    def _check_rules(self) -> Self:
        if self.event_type in RESERVED:
            raise NotImplementedError(f"event type {self.event_type.value} is reserved")
        if (self.clock_id is None) != (self.t_mono is None):
            raise ValueError("clock_id and t_mono must be set together or both None")
        aeh_task_event = (
            isinstance(self.event_type, TaskEvent) and self.source not in FOREIGN_SOURCES
        )
        if (
            aeh_task_event
            and self.event_type is TaskEvent.CREATED
            and (self.stage is None or self.sub_stage is None)
        ):
            raise ValueError(f"created from {self.source} needs stage and sub_stage")
        if aeh_task_event and (self.task_id is None or self.attempt_id is None):
            raise ValueError(
                f"{self.event_type.value} from {self.source} needs task_id and attempt_id"
            )
        if self.event_type in _OUTCOME_EVENTS and self.attrs.get("outcome") not in set(Outcome):
            raise ValueError(
                f"{self.event_type.value} needs attrs['outcome'] in {[o.value for o in Outcome]}"
            )
        # AsyncFlow cannot tell a killed worker from a raising payload, so only AEH must say why.
        aeh_failure = (
            aeh_task_event
            and self.event_type is TaskEvent.TERMINAL
            and self.attrs["outcome"] == Outcome.FAILED
        )
        if aeh_failure and self.attrs.get("failure_kind") not in set(FailureKind):
            raise ValueError(
                f"a failed terminal from {self.source} needs attrs['failure_kind'] in "
                f"{[k.value for k in FailureKind]}"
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
