"""Tests for the contract identifiers: forms, round trips, hashing, ordering, validation."""

from dataclasses import FrozenInstanceError

import pytest
from pydantic import ValidationError

from aeh.contract.ids import AttemptId, ProposalId, ResultId, TaskId


def test_task_id_form_and_round_trip() -> None:
    tid = TaskId.build("dock", "dock1", 3)
    assert str(tid) == "t-dock-dock1-3"
    assert TaskId.parse(str(tid)) == tid


def test_wide_index_round_trip() -> None:
    tid = TaskId.build("fold", "run", 123)
    assert str(tid) == "t-fold-run-123"
    assert TaskId.parse(str(tid)) == tid


def test_attempt_id_form_and_round_trip() -> None:
    aid = AttemptId(task=TaskId.build("dock", "dock1", 3), k=2)
    assert str(aid) == "t-dock-dock1-3-a2"
    assert AttemptId.parse(str(aid)) == aid


def test_result_id_form_and_round_trip() -> None:
    rid = ResultId(attempt=AttemptId(task=TaskId.build("dock", "dock1", 3), k=2))
    assert str(rid) == "r-dock-dock1-3-a2"
    assert ResultId.parse(str(rid)) == rid


def test_proposal_id_wraps_opaque_value() -> None:
    pid = ProposalId(value="Prop/Any thing 7")
    assert str(pid) == "Prop/Any thing 7"
    assert pid == ProposalId(value="Prop/Any thing 7")


def test_hashable() -> None:
    a, b = TaskId.build("dock", "run", 1), TaskId.build("dock", "run", 1)
    assert {a: 1}[b] == 1
    assert len({a, b, TaskId.build("dock", "run", 2)}) == 2


def test_ordering_is_numeric_on_n_and_lexicographic_on_names() -> None:
    ids = [
        TaskId.build("fold", "run", 1),
        TaskId.build("dock", "run", 10),
        TaskId.build("dock", "run", 2),
        TaskId.build("dock", "dock1", 5),
    ]
    assert [str(i) for i in sorted(ids)] == [
        "t-dock-dock1-5",
        "t-dock-run-2",
        "t-dock-run-10",
        "t-fold-run-1",
    ]


def test_attempts_sort_by_task_then_k() -> None:
    task = TaskId.build("dock", "run", 1)
    attempts = [AttemptId(task=task, k=2), AttemptId(task=task, k=1)]
    assert [a.k for a in sorted(attempts)] == [1, 2]


def test_ordering_across_types_raises() -> None:
    with pytest.raises(TypeError):
        _ = TaskId.build("dock", "run", 1) < ProposalId(value="x")  # type: ignore[operator]


def test_frozen() -> None:
    tid = TaskId.build("dock", "run", 1)
    with pytest.raises(FrozenInstanceError):
        tid.n = 2  # type: ignore[misc]


@pytest.mark.parametrize(
    ("sub_stage", "scope", "n"),
    [("Dock", "run", 1), ("dock", "a-b", 1), ("dock", "", 1), ("dock", "run", -1)],
)
def test_task_id_rejects_bad_fields(sub_stage: str, scope: str, n: int) -> None:
    with pytest.raises(ValidationError):
        TaskId.build(sub_stage, scope, n)


def test_strict_int_rejects_string_index() -> None:
    with pytest.raises(ValidationError):
        TaskId(sub_stage="dock", scope="run", n="3")  # type: ignore[arg-type]


@pytest.mark.parametrize("text", ["t-dock-03", "dock-run-1", "t-dock-run-x", "t-Dock-run-1", ""])
def test_task_parse_rejects_malformed(text: str) -> None:
    with pytest.raises(ValueError):
        TaskId.parse(text)


def test_attempt_rejects_zero_and_malformed() -> None:
    with pytest.raises(ValidationError):
        AttemptId(task=TaskId.build("dock", "run", 1), k=0)
    with pytest.raises(ValueError):
        AttemptId.parse("t-dock-run-1")
    with pytest.raises(ValueError):
        ResultId.parse("t-dock-run-1-a1")


def test_proposal_rejects_empty() -> None:
    with pytest.raises(ValidationError):
        ProposalId(value="")
