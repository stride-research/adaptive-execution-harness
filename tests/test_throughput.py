"""Tests for evaluation_counts and throughput_per_s."""

from aeh.observe.measures.stage.task_seconds import stage_task_seconds  # noqa: F401  (stage exists)
from aeh.observe.measures.stage.throughput import evaluation_counts, throughput_per_s
from aeh.observe.measures.status import Measurement, Status
from stage_builders import task_of

WINDOW = Measurement(Status.MEASURED, 100.0, "s", basis="monotonic", scope="stage")


def mixed_stage() -> list:
    return [
        task_of("fold", 0, (0, 10)),  # completed on the first attempt
        task_of("fold", 1, (0, 6), (7, 17)),  # failed once, then completed: ONE evaluation
        task_of("fold", 2, (0, 5), final="stage_error"),  # the payload raised
        task_of("fold", 3, (0, None)),  # still running, or killed
        task_of("rosetta", 0, (0, 10)),  # another stage
    ]


def test_a_retried_evaluation_counts_once_and_its_attempts_are_reported_separately() -> None:
    c = evaluation_counts(mixed_stage(), "fold")
    assert (c.evaluations, c.completed, c.failed, c.unfinished) == (4, 2, 1, 1)
    assert (c.attempts, c.failed_attempts) == (5, 2)  # a1 of task 1 and the stage error


def test_counts_of_an_unknown_stage_are_zero_evaluations() -> None:
    assert evaluation_counts(mixed_stage(), "dock").evaluations == 0


def test_throughput_counts_unique_completed_evaluations_over_the_window() -> None:
    m = throughput_per_s(mixed_stage(), "fold", WINDOW)
    assert (m.status, m.value, m.unit, m.scope) == (Status.MEASURED, 0.02, "evaluations/s", "stage")
    assert m.basis == "monotonic"


def test_no_completed_evaluation_is_a_real_zero() -> None:
    tasks = [task_of("fold", 0, (0, 5), final="stage_error")]
    assert throughput_per_s(tasks, "fold", WINDOW).value == 0.0


def test_an_unavailable_window_makes_throughput_unavailable() -> None:
    window = Measurement(Status.NOT_COLLECTED, reason="no run events", scope="run")
    m = throughput_per_s(mixed_stage(), "fold", window)
    assert m.status is Status.NOT_COLLECTED and "no run events" in (m.reason or "")


def test_a_stage_with_no_tasks_is_not_collected() -> None:
    assert throughput_per_s([], "fold", WINDOW).status is Status.NOT_COLLECTED


def test_a_zero_window_is_invalid() -> None:
    window = Measurement(Status.MEASURED, 0.0, "s", basis="monotonic", scope="stage")
    assert throughput_per_s(mixed_stage(), "fold", window).status is Status.INVALID


def test_by_sub_stage_counts_one_worker() -> None:
    tasks = [
        task_of("prescore", 0, (0, 5), pipeline="dock"),
        task_of("dock_setup", 0, (0, 4), pipeline="dock"),
    ]
    assert evaluation_counts(tasks, "prescore", by="sub_stage").evaluations == 1
    assert evaluation_counts(tasks, "dock").evaluations == 2
