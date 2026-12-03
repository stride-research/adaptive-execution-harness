"""End to end: writers emit through real sinks, the files are read back, tasks are rebuilt.

Stands in for one run on one node: the parent process (a stand-in Handle plus the AsyncFlow
bridge, sharing one Emitter) and a worker process, each writing its own JSONL file. AsyncFlow's
events are fakes carrying the label the Handle would pass as ``workflow_id``.
"""

from pathlib import Path
from types import SimpleNamespace

from aeh.contract.ids import TaskId
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.reader import read_events
from aeh.observe.events.schema import Source, TaskEvent
from aeh.observe.events.sink import JsonlSink
from aeh.observe.measures.status import Status
from aeh.observe.measures.utils.intervals import interval
from aeh.observe.sources.asyncflow import AsyncFlowBridge
from aeh.observe.state.rebuild import rebuild_tasks
from aeh.observe.timing.clock import stamp

T = TaskEvent
TASK = "t-fold-dock1-3"


def af_event(name: str, attempt: str, t: float) -> SimpleNamespace:
    """A fake AsyncFlow telemetry event for the call labelled ``attempt``."""
    return SimpleNamespace(
        event_type=name,
        task_id="task.000007" if attempt.endswith("a1") else "task.000012",
        event_time=t,
        backend="dragon",
        node_id=None,
        attributes={"executable": "fold_oligomer", "asyncflow.workflow_id": attempt},
    )


def test_a_retried_task_is_rebuilt_from_two_files(tmp_path: Path) -> None:
    parent_sink = JsonlSink(tmp_path / "fortran-100.jsonl")
    worker_sink = JsonlSink(tmp_path / "fortran-200.jsonl")
    parent = Emitter("41054_r0", parent_sink.write)
    worker = Emitter("41054_r0", worker_sink.write)
    bridge = AsyncFlowBridge(parent)

    def handle(etype: TaskEvent, attempt: str, **attrs: str) -> None:
        parent.emit(
            event_type=etype,
            source=Source.HANDLE,
            stamp=stamp(),
            task_id=TASK,
            attempt_id=attempt,
            stage="fold",
            sub_stage="fold",
            attrs=dict(attrs),
        )

    def payload(etype: TaskEvent, attempt: str) -> None:
        worker.emit(
            event_type=etype, source=Source.WORKER, stamp=stamp(), task_id=TASK, attempt_id=attempt
        )

    a1, a2 = f"{TASK}-a1", f"{TASK}-a2"
    handle(T.CREATED, a1)
    bridge.on_event(af_event("asyncflow.TaskResolved", a1, 1764590000.0))
    bridge.on_event(af_event("TaskSubmitted", a1, 1764590000.1))
    payload(T.PAYLOAD_START, a1)
    bridge.on_event(af_event("TaskFailed", a1, 1764590003.0))  # the worker was killed
    handle(T.TERMINAL, a1, outcome="failed", failure_kind="system", reason="worker killed")
    bridge.on_event(af_event("asyncflow.TaskResolved", a2, 1764590003.5))
    payload(T.PAYLOAD_START, a2)
    payload(T.PAYLOAD_FINISH, a2)
    handle(T.RESULT_AVAILABLE, a2)
    handle(T.TERMINAL, a2, outcome="completed")
    bridge.on_event(af_event("TaskCompleted", a2, 1764590009.0))
    parent_sink.close()
    worker_sink.close()

    events = []
    for path in sorted(tmp_path.glob("*.jsonl")):
        result = read_events(path)
        assert not result.incomplete and not result.bad_lines
        events += result.events

    tasks = rebuild_tasks(events)
    task = tasks[TaskId.parse(TASK)]
    first, retry = task.attempts[1], task.attempts[2]
    assert list(first.aeh_lifecycle) == [T.CREATED, T.PAYLOAD_START, T.TERMINAL]
    assert list(first.af_lifecycle) == [T.READY, T.SUBMITTED, T.TERMINAL]
    assert first.failure_kind == "system"
    assert list(retry.aeh_lifecycle) == [
        T.PAYLOAD_START,
        T.PAYLOAD_FINISH,
        T.RESULT_AVAILABLE,
        T.TERMINAL,
    ]
    assert retry.outcome == "completed"

    # The metrics this is for: AEH points on one clock, AsyncFlow on the wall clock.
    run = interval(retry.aeh_lifecycle[T.PAYLOAD_START], retry.aeh_lifecycle[T.PAYLOAD_FINISH])
    assert (run.status, run.basis) == (Status.MEASURED, "monotonic")
    submitted = interval(first.af_lifecycle[T.READY], first.af_lifecycle[T.SUBMITTED])
    assert (submitted.status, submitted.basis) == (Status.MEASURED, "wall_clock")
    assert submitted.value is not None and abs(submitted.value - 0.1) < 1e-6
