"""Tests for stage_task_seconds and stage_retry_task_seconds."""

import pytest

from aeh.contract.ids import TaskId
from aeh.observe.measures.stage.task_seconds import stage_retry_task_seconds, stage_task_seconds
from aeh.observe.measures.status import Status
from aeh.observe.state.task import Task
from stage_builders import af_event, task_of


def test_two_concurrent_10_second_tasks_are_20_task_seconds() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, 10))]
    m = stage_task_seconds(tasks, "fold")
    assert (m.status, m.value, m.unit, m.scope) == (Status.MEASURED, 20.0, "s", "stage")


def test_only_the_named_stage_is_counted() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("rosetta", 0, (0, 99))]
    assert stage_task_seconds(tasks, "fold").value == 10.0


def test_a_failed_then_retried_attempt_keeps_both_costs() -> None:
    tasks = [task_of("fold", 0, (0, 6), (7, 17))]  # a1 failed after 6 s, a2 ran 10 s
    assert stage_task_seconds(tasks, "fold").value == 16.0
    assert stage_retry_task_seconds(tasks, "fold").value == 10.0


def test_with_no_retry_the_retry_cost_is_a_real_zero() -> None:
    m = stage_retry_task_seconds([task_of("fold", 0, (0, 10))], "fold")
    assert (m.status, m.value) == (Status.MEASURED, 0.0)


def test_an_attempt_that_never_finished_makes_the_sum_a_lower_bound() -> None:
    tasks = [
        task_of("fold", 0, (0, 10)),
        task_of("fold", 1, (0, 10)),
        task_of("fold", 2, (0, None)),
    ]
    m = stage_task_seconds(tasks, "fold")
    assert (m.status, m.value) == (Status.INCOMPLETE, 20.0)
    assert "1 of 3" in (m.reason or "")


def test_an_unknown_stage_is_not_collected() -> None:
    m = stage_task_seconds([task_of("fold", 0, (0, 10))], "export_af3_jobs")
    assert m.status is Status.NOT_COLLECTED and "export_af3_jobs" in (m.reason or "")


def test_no_tasks_at_all_is_not_collected() -> None:
    assert stage_task_seconds([], "fold").status is Status.NOT_COLLECTED
    assert stage_retry_task_seconds([], "fold").status is Status.NOT_COLLECTED


def test_workers_of_one_pipeline_stage_are_counted_together() -> None:
    tasks = [
        task_of("dock_setup", 0, (0, 4), pipeline="dock"),
        task_of("prescore", 0, (4, 9), pipeline="dock"),
        task_of("prescore", 1, (4, 8), pipeline="dock"),
        task_of("fold_oligomer", 0, (9, 30), pipeline="fold"),
    ]
    assert stage_task_seconds(tasks, "dock").value == 13.0  # 4 + 5 + 4
    assert stage_task_seconds(tasks, "fold").value == 21.0


def test_by_sub_stage_counts_each_worker_separately() -> None:
    tasks = [
        task_of("dock_setup", 0, (0, 4), pipeline="dock"),
        task_of("prescore", 0, (4, 9), pipeline="dock"),
        task_of("prescore", 1, (4, 8), pipeline="dock"),
    ]
    assert stage_task_seconds(tasks, "prescore", by="sub_stage").value == 9.0
    assert stage_task_seconds(tasks, "dock_setup", by="sub_stage").value == 4.0
    assert stage_task_seconds(tasks, "prescore").status is Status.NOT_COLLECTED  # not a stage


def test_a_task_without_a_stage_is_an_error_not_a_guess() -> None:
    tid = TaskId.build("prescore", "all", 0)
    orphan = Task(tid)  # only AsyncFlow saw it: no created event, so no stage
    orphan.apply(af_event(tid))
    with pytest.raises(ValueError, match="has no stage"):
        stage_task_seconds([orphan], "dock")
    assert stage_task_seconds([orphan], "prescore", by="sub_stage").status is Status.NOT_COLLECTED
