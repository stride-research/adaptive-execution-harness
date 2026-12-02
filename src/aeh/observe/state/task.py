"""A task and its attempts, changed only by ``Task.apply(event)``.

Two kinds of events reach a task:

* AEH-written (Handle, worker, Coordinator). They share one monotonic clock, so their order is
  trusted and checked against the lifecycle rules in ``Task._check``. A break raises
  ``IllegalTransition``.
* AsyncFlow-written. Wall clock only, and partly the same transitions seen by another observer,
  so their order proves nothing. They are stored on their attempt and never raise. Each names its
  attempt through the ``af.workflow_id`` label, which the Handle sets at the call.
"""

from __future__ import annotations

from dataclasses import field

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.contract.ids import AttemptId, TaskId
from aeh.observe.events.schema import FOREIGN_SOURCES, AttrValue, Event, Outcome, TaskEvent

_STRICT = ConfigDict(strict=True)

# AEH retries a system failure once, so a task has at most two attempts.
MAX_ATTEMPTS = 2

# The points AEH writes for one attempt, in lifecycle order. Only attempt 1 has ``created``.
# ``attempt_failed`` is not in the list: it is a note written after a failed terminal.
AEH_ORDER: tuple[TaskEvent, ...] = (
    TaskEvent.CREATED,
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
    """Name the AEH attempt an event belongs to.

    Examples:
        handle event, ``attempt_id="t-fold-dock1-3-a1"``          -> t-fold-dock1-3, attempt 1
        AsyncFlow event, ``af.workflow_id="t-fold-dock1-3-a1"``   -> t-fold-dock1-3, attempt 1
        AsyncFlow event with no label (a block)                   -> None
        AsyncFlow event labelled ``"wf-1a2b3c4d"`` (its own name) -> None
        ``resource_sample`` or ``run_started``                    -> None

    Args:
        ev: Any event.

    Returns:
        The attempt, or None when the event is about no AEH attempt.

    Raises:
        ValueError: If an AEH event's ``attempt_id`` is malformed or names another task.
    """
    if not isinstance(ev.event_type, TaskEvent):
        return None
    if ev.source in FOREIGN_SOURCES:
        return _attempt_from_label(ev.attrs.get(AF_ATTEMPT_KEY))
    assert ev.attempt_id is not None  # the schema requires it on AEH task events
    attempt = AttemptId.parse(ev.attempt_id)
    if str(attempt.task) != ev.task_id:
        raise ValueError(f"attempt {ev.attempt_id} does not belong to task {ev.task_id}")
    return attempt


def _attempt_from_label(label: AttrValue) -> AttemptId | None:
    """Read an AEH attempt id from an AsyncFlow label, if it holds one.

    Args:
        label: The value of ``af.workflow_id``, or None when the event has none.

    Returns:
        The attempt, or None when the label is missing or is not an AEH attempt id.
    """
    if not isinstance(label, str):
        return None  # missing: the call did not go through the Handle
    try:
        return AttemptId.parse(label)
    except ValueError:
        return None  # text, but not ours, e.g. AsyncFlow's own workflow name


@dataclass(slots=True, config=_STRICT)
class Attempt:
    """One try of a task.

    Attributes:
        id: The attempt, e.g. ``t-fold-dock1-3-a1``.
        points: Lifecycle points AEH wrote, checked for order.
        foreign: Points AsyncFlow wrote, the first report of each, never checked.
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
    def created(self) -> Event | None:
        """The AEH ``created`` event, which opens attempt 1."""
        first = self.attempts.get(1)
        return None if first is None else first.points.get(TaskEvent.CREATED)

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

        if ev.source in FOREIGN_SOURCES:
            attempt = self.attempts.setdefault(k, Attempt(id=attempt_id))
            attempt.foreign.setdefault(etype, ev)  # keep the first report of each point
            return

        self._check(etype, k)  # raises before anything below runs
        self.attempts.setdefault(k, Attempt(id=attempt_id)).points[etype] = ev

    def _check(self, etype: TaskEvent, k: int) -> None:
        """Raise if AEH recording ``etype`` on attempt ``k`` now breaks a lifecycle rule.

        Args:
            etype: The point about to be recorded.
            k: The attempt number.

        Raises:
            IllegalTransition: Naming the rule that broke.
        """
        attempt = self.attempts.get(k)
        points = attempt.points if attempt is not None else {}
        outcome = attempt.outcome if attempt is not None else None
        prev = self.attempts.get(k - 1)
        is_first = not points  # this event would be the attempt's first AEH point
        name = f"{self.id}-a{k}"

        # 1. Only AEH's own points. ready, queued, submitted and backend_started are AsyncFlow's.
        if etype not in AEH_ORDER and etype is not TaskEvent.ATTEMPT_FAILED:
            raise IllegalTransition(f"{name}: {etype.value} is not a point AEH writes")

        # 2. AEH retries once, so there are at most two attempts.
        if k > MAX_ATTEMPTS:
            raise IllegalTransition(f"{name}: more than {MAX_ATTEMPTS} attempts")

        # 3. Each point at most once per attempt.
        if etype in points:
            raise IllegalTransition(f"{name}: {etype.value} twice")

        # 4. created opens attempt 1, and only attempt 1: a retry does not create the task again.
        if etype is TaskEvent.CREATED and k != 1:
            raise IllegalTransition(f"{name}: created on attempt {k}, only attempt 1 has it")
        if k == 1 and is_first and etype is not TaskEvent.CREATED:
            raise IllegalTransition(f"{name}: {etype.value} before created")

        # 5. A retry opens only after the previous attempt ended failed.
        if k > 1 and is_first and (prev is None or prev.outcome is not Outcome.FAILED):
            raise IllegalTransition(f"{name}: opened before attempt {k - 1} failed")

        # 6. attempt_failed is a note on a failed terminal, written before the retry begins.
        if etype is TaskEvent.ATTEMPT_FAILED:
            if outcome is not Outcome.FAILED:
                raise IllegalTransition(f"{name}: attempt_failed without a failed terminal")
            retry = self.attempts.get(k + 1)
            if retry is not None and retry.points:
                raise IllegalTransition(f"{name}: attempt_failed after the retry began")
            return

        # 7. Forward only: not after a point that comes later in AEH_ORDER. Skipping is fine.
        #    terminal is last in AEH_ORDER, so this also means nothing after the terminal.
        later = AEH_ORDER[AEH_ORDER.index(etype) + 1 :]
        already = [p for p in later if p in points]
        if already:
            raise IllegalTransition(f"{name}: {etype.value} after {already[0].value}")
