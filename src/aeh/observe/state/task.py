"""A task and its attempts, changed only by ``Task.apply(event)``.

Every task event names its attempt in ``attempt_id`` (AsyncFlow's through the bridge), and each
attempt keeps one lifecycle per writer:

* ``aeh_lifecycle``: points the Handle, worker and Coordinator wrote. They share one monotonic
  clock, so their order is trusted and checked against the rules in ``Task._check``. A break
  raises ``IllegalTransition``.
* ``af_lifecycle``: points AsyncFlow wrote. Wall clock only, and partly the same transitions seen
  by another observer, so their order proves nothing. Stored, never checked.
"""

from __future__ import annotations

from dataclasses import field

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.contract.ids import AttemptId, TaskId
from aeh.observe.events.schema import Event, FailureKind, Outcome, Source, TaskEvent

_STRICT = ConfigDict(strict=True)

# AEH retries a system failure once, so a task has at most two attempts.
MAX_ATTEMPTS = 2

# The points AEH writes for one attempt, in lifecycle order. Only attempt 1 has ``created``.
AEH_ORDER: tuple[TaskEvent, ...] = (
    TaskEvent.CREATED,
    TaskEvent.ADMITTED,
    TaskEvent.PAYLOAD_START,
    TaskEvent.PAYLOAD_FINISH,
    TaskEvent.RESULT_AVAILABLE,
    TaskEvent.TERMINAL,
)


class IllegalTransition(Exception):
    """An AEH-written event breaks the task lifecycle. Never repaired silently."""


def owner(ev: Event) -> AttemptId | None:
    """Name the AEH attempt an event belongs to.

    Examples:
        Handle event, ``attempt_id="t-fold-dock1-3-a1"``                -> t-fold-dock1-3, a1
        AsyncFlow event, ``attempt_id="t-fold-dock1-3-a1"`` (from label) -> t-fold-dock1-3, a1
        AsyncFlow event, ``attempt_id=None`` (call without a label)      -> None
        ``resource_sample`` or ``run_started``                           -> None

    Args:
        ev: Any event.

    Returns:
        The attempt, or None when the event is about no AEH attempt.

    Raises:
        ValueError: If ``attempt_id`` is malformed, or an AEH event's attempt names another task.
    """
    if not isinstance(ev.event_type, TaskEvent) or ev.attempt_id is None:
        return None
    attempt = AttemptId.parse(ev.attempt_id)
    # AsyncFlow's task_id is its own uid, so only AEH events can be checked against it.
    if ev.source is not Source.ASYNCFLOW and str(attempt.task) != ev.task_id:
        raise ValueError(f"attempt {ev.attempt_id} does not belong to task {ev.task_id}")
    return attempt


@dataclass(slots=True, config=_STRICT)
class Attempt:
    """One try of a task.

    Attributes:
        id: The attempt, e.g. ``t-fold-dock1-3-a1``.
        aeh_lifecycle: Points AEH wrote, by type, checked for order.
        af_lifecycle: Points AsyncFlow wrote, by type, the first report of each, never checked.
    """

    id: AttemptId
    aeh_lifecycle: dict[TaskEvent, Event] = field(default_factory=dict)
    af_lifecycle: dict[TaskEvent, Event] = field(default_factory=dict)

    @property
    def outcome(self) -> Outcome | None:
        """How the attempt ended by AEH's terminal, or None while it has none."""
        terminal = self.aeh_lifecycle.get(TaskEvent.TERMINAL)
        if terminal is None:
            return None
        value = terminal.attrs["outcome"]
        assert isinstance(value, str)  # the schema checks it is an Outcome value
        return Outcome(value)

    @property
    def failure_kind(self) -> FailureKind | None:
        """Why the attempt failed, by AEH's terminal; None unless it failed."""
        terminal = self.aeh_lifecycle.get(TaskEvent.TERMINAL)
        if terminal is None or self.outcome is not Outcome.FAILED:
            return None
        value = terminal.attrs["failure_kind"]
        assert isinstance(value, str)  # the schema requires it on a failed AEH terminal
        return FailureKind(value)


@dataclass(slots=True, config=_STRICT)
class Task:
    """One logical task, rebuilt from its events.

    Attributes:
        id: The task, e.g. ``t-fold-dock1-3``.
        attempts: Attempts by number, from 1.
    """

    id: TaskId
    attempts: dict[int, Attempt] = field(default_factory=dict)

    @property
    def stage(self) -> str:
        """The pipeline stage, from the task id."""
        return self.id.stage

    @property
    def pipeline_stage(self) -> str | None:
        """The pipeline stage the task was called from, as the Handle recorded it on ``created``.

        Unlike ``stage`` (the worker's name), this is the stage of the pipeline: ``dock`` for the
        workers ``dock_setup``, ``prescore`` and ``dock_oligomer``. None if none was recorded.
        """
        created = self.created
        stage = None if created is None else created.attrs.get("stage")
        return stage if isinstance(stage, str) else None

    @property
    def created(self) -> Event | None:
        """The AEH ``created`` event, which opens attempt 1."""
        first = self.attempts.get(1)
        return None if first is None else first.aeh_lifecycle.get(TaskEvent.CREATED)

    def apply(self, ev: Event) -> None:
        """Record one event on its attempt. Checks the rules before changing anything.

        Args:
            ev: A task event that belongs to this task (see ``owner``).

        Raises:
            ValueError: If the event does not belong to this task.
            IllegalTransition: If an AEH-written event breaks the lifecycle.
        """
        attempt_id = owner(ev)
        if attempt_id is None or attempt_id.task != self.id:
            raise ValueError(f"event {ev.event_id} does not belong to task {self.id}")
        etype = ev.event_type
        assert isinstance(etype, TaskEvent)  # owner() returns None for any other type
        k = attempt_id.k

        if ev.source is Source.ASYNCFLOW:
            if k not in self.attempts:
                self.attempts[k] = Attempt(id=attempt_id)
            if etype not in self.attempts[k].af_lifecycle:  # keep the first report of each point
                self.attempts[k].af_lifecycle[etype] = ev
            return

        self._check(etype, k)  # raises before anything below runs
        if k not in self.attempts:
            self.attempts[k] = Attempt(id=attempt_id)
        self.attempts[k].aeh_lifecycle[etype] = ev

    def _check(self, etype: TaskEvent, k: int) -> None:
        """Raise if AEH recording ``etype`` on attempt ``k`` now breaks a lifecycle rule.

        Args:
            etype: The point about to be recorded.
            k: The attempt number.

        Raises:
            IllegalTransition: Naming the rule that broke.
        """
        attempt = self.attempts.get(k)
        recorded = attempt.aeh_lifecycle if attempt is not None else {}
        prev = self.attempts.get(k - 1)
        is_first = not recorded  # this event would be the attempt's first AEH point
        name = f"{self.id}-a{k}"

        # 1. Only AEH's own points. ready, queued, submitted and backend_started are AsyncFlow's.
        if etype not in AEH_ORDER:
            raise IllegalTransition(f"{name}: {etype.value} is not a point AEH writes")

        # 2. AEH retries once, so there are at most two attempts.
        if k > MAX_ATTEMPTS:
            raise IllegalTransition(f"{name}: more than {MAX_ATTEMPTS} attempts")

        # 3. Each point at most once per attempt.
        if etype in recorded:
            raise IllegalTransition(f"{name}: {etype.value} twice")

        # 4. created opens attempt 1, and only attempt 1: a retry does not create the task again.
        if etype is TaskEvent.CREATED and k != 1:
            raise IllegalTransition(f"{name}: created on attempt {k}, only attempt 1 has it")
        if k == 1 and is_first and etype is not TaskEvent.CREATED:
            raise IllegalTransition(f"{name}: {etype.value} before created")

        # 5. A retry opens only after AEH recorded a system failure of the previous attempt. A stage
        #    error is never retried, and AsyncFlow's terminal does not count: it cannot say why.
        if k > 1 and is_first and (prev is None or prev.failure_kind is not FailureKind.SYSTEM):
            raise IllegalTransition(
                f"{name}: opened without a system failure of attempt {k - 1} recorded by AEH"
            )

        # 6. Forward only: not after a point that comes later in AEH_ORDER. Skipping is fine.
        #    terminal is last in AEH_ORDER, so this also means nothing after the terminal.
        later = AEH_ORDER[AEH_ORDER.index(etype) + 1 :]
        already = [p for p in later if p in recorded]
        if already:
            raise IllegalTransition(f"{name}: {etype.value} after {already[0].value}")
