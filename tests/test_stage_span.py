"""Tests for stage_execution_span_s."""

from aeh.observe.measures.stage.span import stage_execution_span_s
from aeh.observe.measures.status import Status
from stage_builders import task_of


def test_two_concurrent_10_second_tasks_span_10_seconds() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, 10))]
    m = stage_execution_span_s(tasks, "fold")
    assert (m.status, m.value, m.basis, m.scope) == (Status.MEASURED, 10.0, "monotonic", "stage")


def test_the_span_includes_the_gaps_between_tasks() -> None:
    tasks = [task_of("fold", 0, (0, 2)), task_of("fold", 1, (8, 10))]  # 4 task-seconds
    assert stage_execution_span_s(tasks, "fold").value == 10.0


def test_a_retry_extends_the_span() -> None:
    assert stage_execution_span_s([task_of("fold", 0, (0, 6), (7, 17))], "fold").value == 17.0


def test_an_attempt_that_never_finished_makes_the_span_a_lower_bound() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (4, None))]
    m = stage_execution_span_s(tasks, "fold")
    assert (m.status, m.value) == (Status.INCOMPLETE, 10.0)


def test_a_stage_with_only_unfinished_attempts_has_no_span() -> None:
    m = stage_execution_span_s([task_of("fold", 0, (0, None))], "fold")
    assert m.status is Status.INCOMPLETE and m.value is None


def test_payloads_on_two_clocks_are_invalid() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, 10), clock_id="node2:boot-b")]
    assert stage_execution_span_s(tasks, "fold").status is Status.INVALID


def test_an_unknown_stage_is_not_collected() -> None:
    assert stage_execution_span_s([task_of("fold", 0, (0, 10))], "dock").status is (
        Status.NOT_COLLECTED
    )


def test_by_sub_stage_spans_one_worker() -> None:
    tasks = [
        task_of("dock_setup", 0, (0, 4), pipeline="dock"),
        task_of("prescore", 0, (4, 9), pipeline="dock"),
    ]
    assert stage_execution_span_s(tasks, "dock").value == 9.0
    assert stage_execution_span_s(tasks, "prescore", by="sub_stage").value == 5.0


# ---- stage_busy_s: the union of the stage's payload intervals
def test_busy_time_leaves_out_the_gaps_between_tasks() -> None:
    from aeh.observe.measures.stage.span import stage_busy_s

    tasks = [task_of("fold", 0, (0, 2)), task_of("fold", 1, (8, 10))]  # span 10 s
    m = stage_busy_s(tasks, "fold")
    assert (m.status, m.value, m.basis, m.scope) == (Status.MEASURED, 4.0, "monotonic", "stage")


def test_busy_time_counts_overlapping_tasks_once() -> None:
    from aeh.observe.measures.stage.span import stage_busy_s

    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, 10)), task_of("fold", 2, (5, 12))]
    assert stage_busy_s(tasks, "fold").value == 12.0  # 0 to 12, whatever runs together


def test_busy_time_with_an_unfinished_attempt_is_a_lower_bound() -> None:
    from aeh.observe.measures.stage.span import stage_busy_s

    m = stage_busy_s([task_of("fold", 0, (0, 4)), task_of("fold", 1, (6, None))], "fold")
    assert (m.status, m.value) == (Status.INCOMPLETE, 4.0)


def test_busy_time_on_two_clocks_is_invalid() -> None:
    from aeh.observe.measures.stage.span import stage_busy_s

    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, 10), clock_id="node2:boot-b")]
    assert stage_busy_s(tasks, "fold").status is Status.INVALID
