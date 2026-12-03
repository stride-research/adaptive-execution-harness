"""Tests for stage_task_seconds and stage_retry_task_seconds."""

from aeh.observe.measures.stage.task_seconds import stage_retry_task_seconds, stage_task_seconds
from aeh.observe.measures.status import Status
from stage_builders import task_of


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
