"""Tests for the Handle and its worker side, on a fake AsyncFlow engine that runs tasks in-process.

Each test writes a run's files (the parent's and the worker's) and checks what
``rebuild_tasks`` makes of them, the way the analysis will read a real run.
"""

import asyncio
import os
import socket
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from aeh.contract.ids import TaskId
from aeh.handle.handle import Handle, classify, once
from aeh.handle.worker import STAGE_ERROR_MARKER, StageError
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.reader import read_events
from aeh.observe.events.schema import Event, FailureKind, ObservationEvent, Outcome, TaskEvent
from aeh.observe.events.sink import JsonlSink
from aeh.observe.state.rebuild import rebuild_tasks
from aeh.observe.state.task import Task

T = TaskEvent


class DependencyFailureError(Exception):
    """Stands in for AsyncFlow's, which the Handle recognises by name."""


class FakeFlow:
    """Runs function tasks in-process, like a backend would in a child process.

    ``fail`` makes every call raise it instead of running the payload (a worker that died).
    ``as_text`` re-raises a payload's exception as plain text, the way DragonExecutionBackendV1
    hands it back.
    """

    def __init__(self, fail: BaseException | None = None, as_text: bool = False) -> None:
        self.fail = fail
        self.as_text = as_text
        self.labels: list[str | None] = []
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        self.remotes: list[Callable[..., Any]] = []

    def function_task(self, **_: Any) -> Callable[..., Any]:
        def decorate(fn: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
            self.remotes.append(fn)

            async def submit(*args: Any, workflow_id: str | None = None, **kwargs: Any) -> Any:
                self.labels.append(workflow_id)
                self.calls.append((args, kwargs))
                if self.fail is not None:
                    raise self.fail
                try:
                    return await fn(*args, **kwargs)
                except Exception as exc:
                    if self.as_text:
                        raise RuntimeError(str(exc)) from None
                    raise

            return submit

        return decorate

    def block(self, stage: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
        return stage


class Run:
    """One run's Handle, writing to a temporary events directory."""

    def __init__(self, tmp_path: Path, flow: FakeFlow, observe: bool = True) -> None:
        self.events_dir = tmp_path / "events"
        self.events_dir.mkdir()
        self.sink = JsonlSink(self.events_dir / f"{socket.gethostname()}-{os.getpid()}.jsonl")
        self.flow = flow
        self.handle = Handle(
            flow,
            {"seed": 7},
            tmp_path,
            emitter=Emitter("41100_r0", self.sink.write),
            events_dir=self.events_dir,
            observe=observe,
        )

    def events(self) -> list[Event]:
        self.sink.close()
        out: list[Event] = []
        for path in sorted(self.events_dir.glob("*.jsonl")):
            out += read_events(path).events
        return out

    def tasks(self) -> dict[TaskId, Task]:
        return rebuild_tasks(self.events())


def fold_id(dock_index: int, list_index: int, pre: dict[str, str]) -> tuple[str, int]:
    return f"dock{dock_index}", list_index


def test_a_call_is_named_from_its_data_and_fully_observed(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="fold_oligomer", resource="gpu", key=fold_id)
    async def task_fold(dock_index: int, list_index: int, pre: dict[str, str]) -> str:
        return f"folded {pre['seq']}"

    async def stage() -> list[str]:
        return await asyncio.gather(task_fold(1, 3, {"seq": "MKV"}), task_fold(2, 0, {"seq": "GG"}))

    assert asyncio.run(stage()) == ["folded MKV", "folded GG"]
    assert run.flow.labels == ["t-fold_oligomer-dock1-3-a1", "t-fold_oligomer-dock2-0-a1"]

    tasks = run.tasks()
    assert set(map(str, tasks)) == {"t-fold_oligomer-dock1-3", "t-fold_oligomer-dock2-0"}
    attempt = tasks[TaskId.parse("t-fold_oligomer-dock1-3")].attempts[1]
    assert list(attempt.aeh_lifecycle) == [
        T.CREATED,
        T.PAYLOAD_START,
        T.PAYLOAD_FINISH,
        T.TERMINAL,
    ]
    assert attempt.outcome is Outcome.COMPLETED
    assert attempt.aeh_lifecycle[T.CREATED].attrs == {"resource": "gpu", "stage": None}
    finish = attempt.aeh_lifecycle[T.PAYLOAD_FINISH].attrs
    assert finish["raised"] is None
    assert {
        "cpu_user_s",
        "cpu_sys_s",
        "cpu_children_s",
        "rss_peak_self_mb",
        "rss_peak_children_mb",
    } <= set(finish)
    assert "cores" in attempt.aeh_lifecycle[T.PAYLOAD_START].attrs


def test_asyncflow_sees_the_worker_name_not_the_python_function_name(tmp_path: Path) -> None:
    # AsyncFlow reports fn.__name__ as the task's `executable`, which becomes `kind`.
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="fold_oligomer", key=once)
    async def task_fold() -> None:
        return None

    assert [remote.__name__ for remote in run.flow.remotes] == ["fold_oligomer"]


def test_once_names_a_worker_called_once_per_run(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="dock_setup", key=once)
    async def task_dock_setup() -> int:
        return 3

    assert asyncio.run(task_dock_setup()) == 3
    assert list(map(str, run.tasks())) == ["t-dock_setup-all-0"]


def test_once_is_reachable_from_the_handle(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())
    assert run.handle.once() == ("all", 0)

    @run.handle.worker(name="dock_setup", key=run.handle.once)
    async def task_dock_setup() -> int:
        return 1

    assert asyncio.run(task_dock_setup()) == 1
    assert list(map(str, run.tasks())) == ["t-dock_setup-all-0"]


def test_a_worker_without_a_key_is_refused_at_registration(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())
    with pytest.raises(TypeError):
        run.handle.worker(name="dock_setup")  # type: ignore[call-arg]


def test_same_key_twice_is_refused(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="prescore", key=once)
    async def task_prescore(chunk: list[int]) -> int:
        return len(chunk)

    async def stage() -> None:
        await task_prescore([1])
        await task_prescore([2])

    with pytest.raises(ValueError, match="give the worker a key"):
        asyncio.run(stage())


def test_bad_worker_name_is_refused_at_registration(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())
    with pytest.raises(ValidationError):
        run.handle.worker(name="Fold-Oligomer", key=once)


def test_payload_error_is_a_stage_error(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="score_with_rosetta", key=fold_id)
    async def task_rosetta(dock_index: int, list_index: int, pre: dict[str, str]) -> None:
        raise ValueError("bad PDB")

    with pytest.raises(StageError, match="bad PDB"):
        asyncio.run(task_rosetta(1, 0, {}))
    (task,) = run.tasks().values()
    attempt = task.attempts[1]
    assert attempt.failure_kind is FailureKind.STAGE_ERROR
    assert attempt.aeh_lifecycle[T.PAYLOAD_FINISH].attrs["raised"] == "ValueError"
    assert "bad PDB" in str(attempt.aeh_lifecycle[T.TERMINAL].attrs["reason"])


def test_payload_error_returned_as_text_is_still_a_stage_error(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow(as_text=True))

    @run.handle.worker(name="design_interface", key=once)
    async def task_design() -> None:
        raise KeyError("chain B")

    with pytest.raises(RuntimeError):
        asyncio.run(task_design())
    (task,) = run.tasks().values()
    assert task.attempts[1].failure_kind is FailureKind.STAGE_ERROR


def test_worker_lost_before_the_payload_is_a_system_failure(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow(fail=RuntimeError("worker lost")))

    @run.handle.worker(name="fold_oligomer", key=fold_id)
    async def task_fold(dock_index: int, list_index: int, pre: dict[str, str]) -> None:
        raise AssertionError("never runs")

    with pytest.raises(RuntimeError, match="worker lost"):
        asyncio.run(task_fold(1, 3, {}))
    (task,) = run.tasks().values()
    (attempt,) = task.attempts.values()  # retry is off: one attempt
    assert attempt.failure_kind is FailureKind.SYSTEM
    assert list(attempt.aeh_lifecycle) == [T.CREATED, T.TERMINAL]


def test_cancelled_call_ends_cancelled(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow(fail=asyncio.CancelledError()))

    @run.handle.worker(name="export_af3_jobs", key=once)
    async def task_export() -> None:
        return None

    async def stage() -> None:
        await task_export()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(stage())
    (task,) = run.tasks().values()
    assert task.attempts[1].outcome is Outcome.CANCELLED


@pytest.mark.parametrize(
    ("exc", "kind"),
    [
        (DependencyFailureError("dock1 fold failed"), FailureKind.UPSTREAM),
        (StageError(f"{STAGE_ERROR_MARKER} ValueError: x"), FailureKind.STAGE_ERROR),
        (
            RuntimeError(f"Traceback ... {STAGE_ERROR_MARKER} ValueError: x"),
            FailureKind.STAGE_ERROR,
        ),
        (RuntimeError("Process exited with code -9"), FailureKind.SYSTEM),
    ],
)
def test_classify(exc: Exception, kind: FailureKind) -> None:
    assert classify(exc) is kind


def test_the_worker_closure_carries_plain_data_only(tmp_path: Path) -> None:
    # The function shipped to a Dragon child must not capture the Handle or the engine.
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="dock_setup", key=once)
    async def task_dock_setup() -> None:
        return None

    (remote,) = run.flow.remotes
    captured = [cell.cell_contents for cell in remote.__closure__ or ()]
    assert not any(isinstance(c, (Handle, FakeFlow, Emitter)) for c in captured)


def test_run_registers_the_stage_as_a_block(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    async def stage(handle: Handle, docked: int) -> int:
        return docked + handle.config["seed"]

    assert asyncio.run(run.handle.run(stage, 3)) == 10


def stage_events(events: list[Event]) -> list[tuple[str, str, str | None]]:
    return [
        (str(e.attrs["stage"]), str(e.attrs["phase"]), e.attrs.get("outcome"))  # type: ignore[misc]
        for e in events
        if e.event_type is ObservationEvent.STAGE_EVENT
    ]


def test_a_stage_is_bracketed_by_stage_events(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    async def rosetta(handle: Handle) -> str:
        return "scored"

    assert asyncio.run(run.handle.run(rosetta)) == "scored"
    assert stage_events(run.events()) == [
        ("rosetta", "start", None),
        ("rosetta", "end", "completed"),
    ]


def test_a_failing_stage_still_writes_its_end(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    async def fold(handle: Handle) -> None:
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        asyncio.run(run.handle.run(fold))
    assert stage_events(run.events()) == [("fold", "start", None), ("fold", "end", "failed")]


def test_a_cancelled_stage_ends_cancelled(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    async def design(handle: Handle) -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(run.handle.run(design))
    assert stage_events(run.events())[-1] == ("design", "end", "cancelled")


def test_stage_events_do_not_become_tasks(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    async def dock(handle: Handle) -> int:
        return 1

    asyncio.run(run.handle.run(dock))
    assert run.tasks() == {}


def test_the_observed_stage_keeps_its_name(tmp_path: Path) -> None:
    seen: list[str] = []

    class SpyFlow(FakeFlow):
        def block(self, stage: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
            seen.append(stage.__name__)
            return stage

    run = Run(tmp_path, SpyFlow())

    async def select(handle: Handle) -> None:
        return None

    asyncio.run(run.handle.run(select))
    assert seen == ["select"]


def run_a_pipeline(tmp_path: Path, observe: bool) -> tuple[Run, list[str]]:
    """Two stages with fan-out workers and a once-per-run worker."""
    run = Run(tmp_path, FakeFlow(), observe=observe)

    @run.handle.worker(name="fold_oligomer", key=fold_id)
    async def task_fold(dock_index: int, list_index: int, pre: dict[str, str]) -> str:
        return f"{dock_index}.{list_index}:{pre['seq']}"

    @run.handle.worker(name="export_af3_jobs", key=once)
    async def task_export(folded: list[str]) -> int:
        return len(folded)

    async def fold_stage(handle: Handle) -> list[str]:
        return await asyncio.gather(
            task_fold(1, 0, {"seq": "MKV"}),
            task_fold(1, 1, {"seq": "GG"}),
            task_fold(2, 0, {"seq": "AA"}),
        )

    async def export_stage(handle: Handle, folded: list[str]) -> int:
        return await task_export(folded)

    async def pipeline() -> list[str]:
        folded = await run.handle.run(fold_stage)
        await run.handle.run(export_stage, folded)
        return folded

    return run, asyncio.run(pipeline())


def test_observation_off_executes_exactly_the_same_calls(tmp_path: Path) -> None:
    (tmp_path / "on").mkdir()
    (tmp_path / "off").mkdir()
    on, result_on = run_a_pipeline(tmp_path / "on", observe=True)
    off, result_off = run_a_pipeline(tmp_path / "off", observe=False)

    assert result_off == result_on
    # the same AsyncFlow calls, in the same order, with the same arguments and labels
    assert off.flow.labels == on.flow.labels
    assert [a for a, _ in off.flow.calls] == [a for a, _ in on.flow.calls]
    assert [sorted(k) for _, k in off.flow.calls] == [sorted(k) for _, k in on.flow.calls]
    # but only the observed run wrote anything
    assert len(on.events()) > 0
    assert off.events() == []


def test_with_observation_off_a_payload_error_passes_through_unwrapped(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow(), observe=False)

    @run.handle.worker(name="score_with_rosetta", key=fold_id)
    async def task_rosetta(dock_index: int, list_index: int, pre: dict[str, str]) -> None:
        raise ValueError("bad PDB")

    with pytest.raises(ValueError, match="bad PDB") as err:
        asyncio.run(task_rosetta(1, 0, {}))
    assert not isinstance(err.value, StageError)
    assert run.events() == []


def test_with_observation_off_the_duplicate_check_still_applies(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow(), observe=False)

    @run.handle.worker(name="prescore", key=once)
    async def task_prescore(chunk: list[int]) -> int:
        return len(chunk)

    async def stage() -> None:
        await task_prescore([1])
        await task_prescore([2])

    with pytest.raises(ValueError, match="give the worker a key"):
        asyncio.run(stage())


def created_stages(run: Run) -> dict[str, Any]:
    """The pipeline stage recorded on each task's created event, by task id."""
    return {str(tid): task.pipeline_stage for tid, task in run.tasks().items()}


def test_each_worker_call_records_the_pipeline_stage_it_ran_in(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="dock_setup", key=once)
    async def task_setup() -> int:
        return 1

    @run.handle.worker(name="prescore", key=lambda n: ("all", n))
    async def task_prescore(n: int) -> int:
        return n

    async def dock(handle: Handle) -> None:
        await task_setup()
        await asyncio.gather(task_prescore(0), task_prescore(1))

    asyncio.run(run.handle.run(dock))
    assert created_stages(run) == {
        "t-dock_setup-all-0": "dock",
        "t-prescore-all-0": "dock",
        "t-prescore-all-1": "dock",
    }


def test_stages_running_at_the_same_time_do_not_mix_their_names(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="fold_oligomer", key=lambda i: ("dock1", i))
    async def task_fold(i: int) -> int:
        await asyncio.sleep(0.01 * (i + 1))  # interleave the two stages
        return i

    @run.handle.worker(name="score_with_rosetta", key=lambda i: ("dock1", i))
    async def task_rosetta(i: int) -> int:
        await asyncio.sleep(0.01 * (i + 1))
        return i

    async def fold(handle: Handle) -> None:
        await asyncio.gather(*[task_fold(i) for i in range(3)])

    async def rosetta(handle: Handle) -> None:
        await asyncio.gather(*[task_rosetta(i) for i in range(3)])

    async def both() -> None:
        await asyncio.gather(run.handle.run(fold), run.handle.run(rosetta))

    asyncio.run(both())
    stages = created_stages(run)
    assert {k: v for k, v in stages.items() if "fold_oligomer" in k} == dict.fromkeys(
        [f"t-fold_oligomer-dock1-{i}" for i in range(3)], "fold"
    )
    assert {k: v for k, v in stages.items() if "score_with_rosetta" in k} == dict.fromkeys(
        [f"t-score_with_rosetta-dock1-{i}" for i in range(3)], "rosetta"
    )


def test_a_worker_called_outside_any_stage_records_no_stage(tmp_path: Path) -> None:
    run = Run(tmp_path, FakeFlow())

    @run.handle.worker(name="dock_setup", key=once)
    async def task_setup() -> int:
        return 1

    asyncio.run(task_setup())
    assert created_stages(run) == {"t-dock_setup-all-0": None}
