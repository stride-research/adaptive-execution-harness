"""Tests for cross_stage_overlap_s."""

from aeh.observe.measures.stage.overlap import cross_stage_overlap_s
from aeh.observe.measures.status import Status
from stage_builders import task_of


def test_stages_that_run_one_after_the_other_overlap_zero_seconds() -> None:
    tasks = [
        task_of("fold", 0, (0, 10)),
        task_of("rosetta", 0, (10, 20)),
    ]  # touching, not overlapping
    m = cross_stage_overlap_s(tasks)
    assert (m.status, m.value, m.basis, m.scope) == (Status.MEASURED, 0.0, "monotonic", "run")


def test_two_stages_running_together_for_5_seconds() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("rosetta", 0, (5, 15))]
    assert cross_stage_overlap_s(tasks).value == 5.0


def test_time_with_at_least_two_stages_active_is_counted_once() -> None:
    # fold 0-10, rosetta 5-15, design 8-12: two or more stages run during 5 to 12
    tasks = [
        task_of("fold", 0, (0, 10)),
        task_of("rosetta", 0, (5, 15)),
        task_of("design", 0, (8, 12)),
    ]
    assert cross_stage_overlap_s(tasks).value == 7.0


def test_tasks_of_one_stage_running_together_are_not_cross_stage() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, 10))]
    assert cross_stage_overlap_s(tasks).value == 0.0


def test_an_unfinished_payload_makes_the_overlap_a_lower_bound() -> None:
    tasks = [
        task_of("fold", 0, (0, 10)),
        task_of("rosetta", 0, (5, 15)),
        task_of("design", 0, (2, None)),
    ]
    m = cross_stage_overlap_s(tasks)
    assert (m.status, m.value) == (Status.INCOMPLETE, 5.0)


def test_payloads_on_two_clocks_are_invalid() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("rosetta", 0, (5, 15), clock_id="node2:boot-b")]
    assert cross_stage_overlap_s(tasks).status is Status.INVALID


def test_no_payloads_at_all_is_not_collected() -> None:
    assert cross_stage_overlap_s([]).status is Status.NOT_COLLECTED


def test_workers_of_one_stage_overlap_between_sub_stages_but_not_between_stages() -> None:
    tasks = [
        task_of("dock_setup", 0, (0, 6), pipeline="dock"),
        task_of("prescore", 0, (4, 9), pipeline="dock"),
    ]
    assert cross_stage_overlap_s(tasks).value == 0.0
    assert cross_stage_overlap_s(tasks, by="sub_stage").value == 2.0
