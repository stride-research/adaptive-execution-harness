"""A task and its attempts, changed only by ``Task.apply(event)``.

Lifecycle order is checked only on points AEH writes, whose order can be trusted. AsyncFlow's
points carry wall-clock time only and describe some of the same transitions from another
observer, so they are stored on the attempt and never raise. An AsyncFlow event belongs to the
attempt named by its ``af.workflow_id`` label, which the Handle sets at the call.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from aeh.contract.ids import AttemptId, TaskId
from aeh.observe.events.schema import FOREIGN_SOURCES, Event, Outcome, TaskEvent

# AEH retries a system failure once, so a task has at most two attempts.
MAX_ATTEMPTS = 2

# The points AEH writes for one attempt, in lifecycle order. ``created`` belongs to the task and
# ``attempt_failed`` follows a failed terminal, so neither is in this list.
AEH_ORDER: tuple[TaskEvent, ...] = (
    TaskEvent.ADMITTED,
    TaskEvent.PAYLOAD_START,
    TaskEvent.PAYLOAD_FINISH,
    TaskEvent.RESULT_AVAILABLE,
    TaskEvent.TERMINAL,
)

# Label AsyncFlow copies onto every event of a call; the Handle sets it to the attempt id.
AF_ATTEMPT_KEY = "af.workflow_id"


class IllegalTransition(Exception):
    """An AEH-written event breaks the task lifecycle. Never repaired silently."""


def owner(ev: Event) -> AttemptId | None:
    """Name the attempt a task event belongs to.

    Args:
        ev: Any event.

    Returns:
        The attempt, or None when the event is not a task event, or is a foreign event without an
        AEH attempt label (a block, or a call that did not go through the Handle).

    Raises:
        ValueError: If an AEH task event's ``attempt_id`` is malformed or names another task.
    """
    if not isinstance(ev.event_type, TaskEvent):
        return None
    if ev.source in FOREIGN_SOURCES:
        tag = ev.attrs.get(AF_ATTEMPT_KEY)
        if not isinstance(tag, str):
            return None
        try:
            return AttemptId.parse(tag)
        except ValueError:
            return None  # some other label, e.g. an AsyncFlow workflow name
    assert ev.attempt_id is not None  # the schema requires it on AEH task events
    attempt = AttemptId.parse(ev.attempt_id)
    if str(attempt.task) != ev.task_id:
        raise ValueError(f"attempt {ev.attempt_id} does not belong to task {ev.task_id}")
    return attempt


@dataclass(slots=True)
class Attempt:
    """One try of a task.

    Attributes:
        id: The attempt, e.g. ``t-fold-dock1-3-a1``.
        points: Lifecycle points AEH wrote, checked for order.
        foreign: Points AsyncFlow wrote, stored as first seen and never checked.
    """

    id: AttemptId
    points: dict[TaskEvent, Event] = field(default_factory=dict)
    foreign: dict[TaskEvent, Event] = field(default_factory=dict)

    @property
    def outcome(self) -> Outcome | None:
        """How the attempt ended by AEH's terminal, or None while it has none."""
        terminal = self.points.get(TaskEvent.TERMINAL)
        if terminal is None:
            return None
        value = terminal.attrs["outcome"]
        assert isinstance(value, str)  # the schema checks it is an Outcome value
        return Outcome(value)

    def check(self, etype: TaskEvent) -> None:
        """Raise if AEH writing ``etype`` now would break this attempt's lifecycle.

        Args:
            etype: The point about to be recorded.

        Raises:
            IllegalTransition: If the point is not one AEH writes, was already recorded, comes
                after the terminal, or comes after a later point.
        """
        if etype in self.points:
            raise IllegalTransition(f"{self.id}: {etype.value} twice")
        if etype is TaskEvent.ATTEMPT_FAILED:
            if self.outcome is not Outcome.FAILED:
                raise IllegalTransition(f"{self.id}: attempt_failed without a failed terminal")
            return
        if etype not in AEH_ORDER:
            raise IllegalTransition(f"{self.id}: {etype.value} is not a point AEH writes")
        if TaskEvent.TERMINAL in self.points:
            raise IllegalTransition(f"{self.id}: {etype.value} after terminal")
        later_points = AEH_ORDER[AEH_ORDER.index(etype) + 1 :]
        already_later = [p for p in later_points if p in self.points]
        if already_later:
            raise IllegalTransition(f"{self.id}: {etype.value} after {already_later[0].value}")


@dataclass(slots=True)
class Task:
    """One logical task, folded from its events.

    Attributes:
        id: The task, e.g. ``t-fold-dock1-3``.
        created: The AEH ``created`` event; None until it arrives.
        attempts: Attempts by number, from 1.
    """

    id: TaskId
    created: Event | None = None
    attempts: dict[int, Attempt] = field(default_factory=dict)

    @property
    def stage(self) -> str:
        """The pipeline stage, from the task id."""
        return self.id.stage

    def apply(self, ev: Event) -> None:
        """Fold one event into the task. Checks everything before changing anything.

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
        attempt = self.attempts.get(attempt_id.k) or Attempt(attempt_id)

        if ev.source in FOREIGN_SOURCES:
            attempt.foreign.setdefault(etype, ev)
            self.attempts[attempt_id.k] = attempt
            return

        if etype is TaskEvent.CREATED:
            self._check_created(attempt_id)
            self.created = ev
            return
        if self.created is None:
            raise IllegalTransition(f"{self.id}: {etype.value} before created")
        if not attempt.points:
            self._check_opens(attempt_id)
        if etype is TaskEvent.ATTEMPT_FAILED:
            self._check_not_superseded(attempt_id)
        attempt.check(etype)
        attempt.points[etype] = ev
        self.attempts[attempt_id.k] = attempt

    def _check_created(self, attempt_id: AttemptId) -> None:
        if self.created is not None:
            raise IllegalTransition(f"{self.id}: created twice")
        if any(a.points for a in self.attempts.values()):
            raise IllegalTransition(f"{self.id}: created after the first attempt began")
        if attempt_id.k != 1:
            raise IllegalTransition(f"{self.id}: created names {attempt_id}, expected attempt 1")

    def _check_opens(self, attempt_id: AttemptId) -> None:
        k = attempt_id.k
        if k > MAX_ATTEMPTS:
            raise IllegalTransition(f"{attempt_id}: more than {MAX_ATTEMPTS} attempts")
        if k == 1:
            return
        prev = self.attempts.get(k - 1)
        if prev is None or prev.outcome is not Outcome.FAILED:
            raise IllegalTransition(f"{attempt_id}: opened before attempt {k - 1} failed")

    def _check_not_superseded(self, attempt_id: AttemptId) -> None:
        nxt = self.attempts.get(attempt_id.k + 1)
        if nxt is not None and nxt.points:
            raise IllegalTransition(f"{attempt_id}: attempt_failed after the retry began")
