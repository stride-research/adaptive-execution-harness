"""Tests for worker_slot_occupancy, from the measurement spec's worked example."""

import pytest

from aeh.observe.measures.capacity.occupancy import worker_slot_occupancy
from aeh.observe.measures.status import Status
from stage_builders import task_of

TWO_TEN_SECOND_TASKS = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, 10))]  # 20 slot-seconds


def test_four_slots_provisioned_ten_seconds_give_one_half() -> None:
    m = worker_slot_occupancy(TWO_TEN_SECOND_TASKS, slots=4, provisioned_s=10)
    assert (m.status, m.value, m.unit, m.scope) == (Status.MEASURED, 0.5, "ratio", "run")


def test_provisioned_thirty_seconds_gives_one_sixth() -> None:
    m = worker_slot_occupancy(TWO_TEN_SECOND_TASKS, slots=4, provisioned_s=30)
    assert m.value == pytest.approx(1 / 6)


def test_a_known_sixteen_slot_pool_stays_sixteen_with_one_task_running() -> None:
    m = worker_slot_occupancy([task_of("fold", 0, (0, 10))], slots=16, provisioned_s=10)
    assert m.value == pytest.approx(10 / 160)


@pytest.mark.parametrize(("slots", "provisioned_s"), [(None, 10), (4, None), (None, None)])
def test_unknown_capacity_is_unavailable_never_the_observed_peak(
    slots: int | None, provisioned_s: float | None
) -> None:
    m = worker_slot_occupancy(TWO_TEN_SECOND_TASKS, slots=slots, provisioned_s=provisioned_s)
    assert m.status is Status.NOT_COLLECTED and m.value is None


def test_more_occupied_than_provisioned_is_invalid() -> None:
    m = worker_slot_occupancy(TWO_TEN_SECOND_TASKS, slots=2, provisioned_s=5)  # 20 > 2 x 5
    assert m.status is Status.INVALID


def test_a_non_positive_capacity_or_window_is_invalid() -> None:
    assert worker_slot_occupancy(TWO_TEN_SECOND_TASKS, slots=0, provisioned_s=10).status is (
        Status.INVALID
    )
    assert worker_slot_occupancy(TWO_TEN_SECOND_TASKS, slots=4, provisioned_s=0).status is (
        Status.INVALID
    )


def test_an_attempt_that_never_finished_makes_occupancy_a_lower_bound() -> None:
    tasks = [task_of("fold", 0, (0, 10)), task_of("fold", 1, (0, None))]
    m = worker_slot_occupancy(tasks, slots=4, provisioned_s=10)
    assert (m.status, m.value) == (Status.INCOMPLETE, 0.25)


def test_no_payloads_is_not_collected() -> None:
    assert worker_slot_occupancy([], slots=4, provisioned_s=10).status is Status.NOT_COLLECTED
