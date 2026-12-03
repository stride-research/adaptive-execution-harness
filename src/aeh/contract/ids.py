"""Stable identifiers shared with the controller: task, attempt, result and proposal ids."""

from __future__ import annotations

import re
from typing import Annotated, ClassVar

from pydantic import ConfigDict, Field, StringConstraints
from pydantic.dataclasses import dataclass

# A "slug" is a name limited to lowercase letters, digits and underscores. No hyphens, so
# "-" can safely separate the parts of an id.
Slug = Annotated[str, StringConstraints(pattern=r"^[a-z0-9_]+$")]

_STRICT = ConfigDict(strict=True)  # no silent conversion, e.g. n="3" is rejected
_TASK_RE = re.compile(r"^t-([a-z0-9_]+)-([a-z0-9_]+)-(\d+)$")
_ATTEMPT_RE = re.compile(r"^(t-.+)-a(\d+)$")


@dataclass(frozen=True, order=True, config=_STRICT)
class TaskId:
    """Logical task identity, ``t-{sub_stage}-{scope}-{n}``.

    ``order=True`` compares fields in declaration order: sub-stage and scope as text, ``n`` as a
    number.

    Attributes:
        sub_stage: The part of a pipeline stage the task belongs to, which is the worker's name
            (``prescore`` in the ``dock`` stage). Lowercase letters, digits and underscores.
        scope: The candidate (e.g. ``dock1``), or ``all`` for a task about the whole run; same
            charset as ``sub_stage``.
        n: Index taken from the data (sequence or chunk position), never completion order.
    """

    sub_stage: Slug
    scope: Slug
    n: Annotated[int, Field(ge=0)]

    @classmethod
    def build(cls, sub_stage: str, scope: str, n: int) -> TaskId:
        """Build a validated task id.

        Args:
            sub_stage: The worker's name.
            scope: Candidate or scope name.
            n: Non-negative index from the data.

        Returns:
            The task id.

        Raises:
            pydantic.ValidationError: If a field breaks its charset or range.
        """
        return cls(sub_stage=sub_stage, scope=scope, n=n)

    @classmethod
    def parse(cls, text: str) -> TaskId:
        """Parse the canonical string form.

        Args:
            text: A string such as ``t-dock-dock1-3``.

        Returns:
            The task id.

        Raises:
            ValueError: If the text is not a task id.
        """
        match = _TASK_RE.match(text)
        if match is None:
            raise ValueError(f"not a task id: {text!r}")
        return cls(sub_stage=match[1], scope=match[2], n=int(match[3]))

    def __str__(self) -> str:
        return f"t-{self.sub_stage}-{self.scope}-{self.n}"


@dataclass(frozen=True, order=True, config=_STRICT)
class AttemptId:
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
            text: A string such as ``t-dock-dock1-3-a2``.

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


@dataclass(frozen=True, order=True, config=_STRICT)
class ResultId:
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
            text: A string such as ``r-dock-dock1-3-a2``.

        Returns:
            The result id.

        Raises:
            ValueError: If the text is not a result id.
        """
        if not text.startswith(cls._PREFIX):
            raise ValueError(f"not a result id: {text!r}")
        return cls(attempt=AttemptId.parse("t-" + text.removeprefix(cls._PREFIX)))

    def __str__(self) -> str:
        return self._PREFIX + str(self.attempt).removeprefix("t-")


@dataclass(frozen=True, order=True, config=_STRICT)
class ProposalId:
    """Controller-minted proposal id. AEH only wraps it and never inspects its format.

    Attributes:
        value: The opaque id string, non-empty.
    """

    value: Annotated[str, Field(min_length=1)]

    def __str__(self) -> str:
        return self.value
