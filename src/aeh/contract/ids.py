"""Stable identifiers shared with the controller: task, attempt, result and proposal ids."""

from __future__ import annotations

import re
from typing import Annotated, Any, ClassVar

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Slug = Annotated[str, StringConstraints(pattern=r"^[a-z0-9_]+$")]

_TASK_RE = re.compile(r"^t-([a-z0-9_]+)-([a-z0-9_]+)-(\d{2,})$")
_ATTEMPT_RE = re.compile(r"^(t-.+)-a(\d+)$")


class _Id(BaseModel):
    """Immutable, hashable, strictly typed base with ordering by field order."""

    model_config = ConfigDict(frozen=True, strict=True)

    def _key(self) -> tuple[Any, ...]:
        """Return the tuple used for ordering.

        Returns:
            The field values in declaration order.
        """
        return tuple(getattr(self, name) for name in type(self).model_fields)

    def _check(self, other: object) -> tuple[Any, ...]:
        if type(other) is not type(self):
            raise TypeError(f"cannot order {type(self).__name__} against {type(other).__name__}")
        assert isinstance(other, _Id)
        return other._key()

    def __lt__(self, other: object) -> bool:
        return self._key() < self._check(other)

    def __le__(self, other: object) -> bool:
        return self._key() <= self._check(other)

    def __gt__(self, other: object) -> bool:
        return self._key() > self._check(other)

    def __ge__(self, other: object) -> bool:
        return self._key() >= self._check(other)


class TaskId(_Id):
    """Logical task identity, ``t-{stage}-{scope}-{nn}``.

    Attributes:
        stage: Pipeline stage, lowercase letters, digits and underscores.
        scope: Candidate, ``run`` or e.g. ``dock1``, same charset as ``stage``.
        n: Index taken from the data (sequence or chunk position), never completion order.
    """

    stage: Slug
    scope: Slug
    n: Annotated[int, Field(ge=0)]

    @classmethod
    def build(cls, stage: str, scope: str, n: int) -> TaskId:
        """Build a validated task id.

        Args:
            stage: Pipeline stage name.
            scope: Candidate or scope name.
            n: Non-negative index from the data.

        Returns:
            The task id.

        Raises:
            pydantic.ValidationError: If a field breaks its charset or range.
        """
        return cls(stage=stage, scope=scope, n=n)

    @classmethod
    def parse(cls, text: str) -> TaskId:
        """Parse the canonical string form.

        Args:
            text: A string such as ``t-dock-dock1-03``.

        Returns:
            The task id.

        Raises:
            ValueError: If the text is not a task id.
        """
        match = _TASK_RE.match(text)
        if match is None:
            raise ValueError(f"not a task id: {text!r}")
        return cls(stage=match[1], scope=match[2], n=int(match[3]))

    def __str__(self) -> str:
        return f"t-{self.stage}-{self.scope}-{self.n:02d}"


class AttemptId(_Id):
    """One execution attempt of a task, ``{task}-a{k}``.

    Attributes:
        task: The logical task.
        k: 1-based attempt number; a retry is ``a2``.
    """

    task: TaskId
    k: Annotated[int, Field(ge=1)]

    @classmethod
    def parse(cls, text: str) -> AttemptId:
        """Parse the canonical string form.

        Args:
            text: A string such as ``t-dock-dock1-03-a2``.

        Returns:
            The attempt id.

        Raises:
            ValueError: If the text is not an attempt id.
        """
        match = _ATTEMPT_RE.match(text)
        if match is None:
            raise ValueError(f"not an attempt id: {text!r}")
        return cls(task=TaskId.parse(match[1]), k=int(match[2]))

    def __str__(self) -> str:
        return f"{self.task}-a{self.k}"


class ResultId(_Id):
    """Final resolution of one attempt after it was enacted and dispatched, ``r-...-a{k}``.

    Attributes:
        attempt: The attempt this result resolves.
    """

    _PREFIX: ClassVar[str] = "r-"

    attempt: AttemptId

    @classmethod
    def parse(cls, text: str) -> ResultId:
        """Parse the canonical string form.

        Args:
            text: A string such as ``r-dock-dock1-03-a2``.

        Returns:
            The result id.

        Raises:
            ValueError: If the text is not a result id.
        """
        if not text.startswith(cls._PREFIX):
            raise ValueError(f"not a result id: {text!r}")
        return cls(attempt=AttemptId.parse("t-" + text[len(cls._PREFIX) :]))

    def __str__(self) -> str:
        return self._PREFIX + str(self.attempt)[len("t-") :]


class ProposalId(_Id):
    """Controller-minted proposal id. AEH only wraps it and never inspects its format.

    Attributes:
        value: The opaque id string, non-empty.
    """

    value: Annotated[str, Field(min_length=1)]

    def __str__(self) -> str:
        return self.value
