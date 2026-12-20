"""The Handle: what every stage receives, and the AEH writer in the parent process.

One Handle per run, passed to every stage. It does two things:

* ``handle.run(stage, *deps)`` registers a stage with AsyncFlow and calls it with the Handle.
* ``handle.worker(stage=..., sub_stage=..., key=...)`` decorates a stage's worker function. Calling
  the decorated function runs it as an AsyncFlow task and records the call. One call, start to end::

      await task_fold(1, 3, pre)
        parent: key(1, 3, pre) -> ("dock1", 3) -> attempt t-fold_oligomer-dock1-3-a1
        parent: write created (stage fold, sub_stage fold_oligomer); submit to AsyncFlow with
                workflow_id=<attempt>
        child:  write payload_start; run task_fold(1, 3, pre); write payload_finish
        parent: write terminal; return the result

``handle.run`` also writes ``stage_event`` (``phase`` start and end, ``outcome`` on end) around
each stage, the stage's own wall time including work it does in the parent.

``Handle(observe=False)`` is the overhead pilot's baseline: no event is written, in the parent or
in any worker, and nothing else changes (same names, labels, calls and order).

The child side is ``aeh.handle.worker``. Retry is off: a system failure is recorded and the task
ends. Telling a system failure from a stage error depends on the backend (open question #29) and
lives in ``classify`` alone.

Rules for stage code, unchanged from the Handle this replaces:

* Pass futures to ``run`` positionally; AsyncFlow 0.5.1 does not track keyword futures.
* Never put a future inside a list, dict or tuple argument; only top-level ones are tracked.
* Define a worker function inside its stage, so it pickles by value (job 24049).
"""

from __future__ import annotations

import asyncio
import functools
import re
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from aeh.contract.ids import AttemptId, TaskId
from aeh.handle.worker import STAGE_ERROR_MARKER, StageError, WorkerContext, run_payload
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import (
    AttrValue,
    FailureKind,
    ObservationEvent,
    Outcome,
    Source,
    TaskEvent,
)
from aeh.observe.sources.memory import POLL_S
from aeh.observe.timing.clock import stamp

AsyncFn = Callable[..., Awaitable[Any]]

# Names a call's task from its arguments: ``key(*args, **kwargs) -> (scope, n)``.
Key = Callable[..., tuple[str, int]]


def once(*args: Any, **kwargs: Any) -> tuple[str, int]:
    """Key for a worker that is called once per run: its task is ``t-<sub_stage>-all-0``.

    Passing it says so on purpose. If the worker is then called a second time, the run stops with
    a duplicate-task error instead of mislabelling the call.

    Returns:
        ``("all", 0)``: scope ``all`` is the whole run, index 0 its only call.
    """
    return ("all", 0)


# How much of a failure's message a terminal keeps.
_REASON_CHARS = 500

# Stage and sub-stage names use the id's charset: lowercase letters, digits and underscores.
_NAME = re.compile(r"[a-z0-9_]+")


def classify(exc: BaseException) -> FailureKind:
    """Say why a worker call failed. Depends on the backend: see open question #29.

    On ``DragonExecutionBackendV1`` an exception raised in the task comes back as text, so a
    stage error is recognised by the marker the worker puts at the front of its message.

    Args:
        exc: What awaiting the AsyncFlow call raised.

    Returns:
        ``upstream`` for AsyncFlow's dependency failure, ``stage_error`` when the payload raised,
        else ``system`` (the worker died or was lost before the payload reported).
    """
    if type(exc).__name__ == "DependencyFailureError":  # by name: AEH does not import AsyncFlow
        return FailureKind.UPSTREAM
    if isinstance(exc, StageError) or STAGE_ERROR_MARKER in str(exc):
        return FailureKind.STAGE_ERROR
    return FailureKind.SYSTEM


def _make_remote(fn: AsyncFn, sub_stage: str, ctx: WorkerContext, uses_gpu: bool) -> AsyncFn:
    """Build the remote version of a worker function: what runs, recorded, in the task's process.

    Module level on purpose: the wrapper can then hold only ``fn`` and ``ctx``, never the Handle
    or the engine, which cannot be shipped to another process.

    Args:
        fn: The stage's worker function.
        sub_stage: The worker's name. AsyncFlow reports a task's function name as its
            ``executable``, so naming the function this way makes AsyncFlow's events and the
            Handle's say the same ``sub_stage``.
        ctx: Plain settings the child needs.
        uses_gpu: The worker was declared with ``resource="gpu"``: record its GPU busy-seconds.

    Returns:
        The function AsyncFlow registers as the task.
    """

    @functools.wraps(fn)
    async def remote_fn(*args: Any, _aeh_attempt: str, **kwargs: Any) -> Any:
        return await run_payload(fn, args, kwargs, attempt=_aeh_attempt, ctx=ctx, uses_gpu=uses_gpu)

    remote_fn.__name__ = sub_stage  # wraps copied fn's name; AsyncFlow reports this one
    return remote_fn


class Handle:
    """Handed to every stage. Knows AsyncFlow and AEH's events, never the science.

    Attributes:
        config: The use case's science parameters and deployment paths.
        out_dir: Where this run writes.
    """

    def __init__(
        self,
        flow: Any,
        config: dict[str, Any],
        out_dir: Path,
        *,
        emitter: Emitter,
        events_dir: Path,
        sys_paths: tuple[str, ...] = (),
        log_path: Path | None = None,
        observe: bool = True,
        memory_poll_s: float = POLL_S,
    ) -> None:
        """Create the Handle for one run.

        Args:
            flow: The AsyncFlow ``WorkflowEngine``.
            config: Science parameters and deployment paths, passed through to stages.
            out_dir: Where this run writes.
            emitter: The parent process's emitter, shared with the AsyncFlow bridge.
            events_dir: Directory of the run's event files; workers write theirs here.
            sys_paths: Paths the science code needs on ``sys.path`` in every worker.
            log_path: The run's shared log file, re-attached in every worker.
            observe: False writes no events anywhere, parent or worker, and leaves execution as it
                is: the overhead pilot's baseline. Normal runs always observe.
            memory_poll_s: Seconds between two samples of each payload's memory (the run's
                ``memory_poll_s``); see ``aeh.observe.sources.memory``.
        """
        self._flow = flow
        self._observe = observe
        self.config = config
        self.out_dir = Path(out_dir)
        self._emitter = emitter
        # What every worker process needs, as plain strings so it ships to another process.
        self._ctx = WorkerContext(
            run_id=emitter.run_id,
            events_dir=str(events_dir),
            sys_paths=tuple(str(p) for p in sys_paths),
            log_path=str(log_path) if log_path else None,
            observe=observe,
            memory_poll_s=memory_poll_s,
        )
        self._task_ids: set[TaskId] = set()  # every task id handed out in this run

    # Stage files import nothing from AEH, so they reach ``once`` through the Handle they receive:
    # ``@handle.worker(stage="export", sub_stage="export_af3_jobs", key=handle.once)``.
    once = staticmethod(once)

    def run(self, stage: AsyncFn, *deps: Any) -> Any:
        """Register ``stage`` as an AsyncFlow block and call it with this Handle.

        Args:
            stage: ``async def stage(handle, *dependencies)``.
            deps: Other stages' futures or plain values, passed positionally.

        Returns:
            The block's future.
        """
        registered = self._flow.block(self._observed(stage))  # the version the engine tracks
        return registered(self, *deps)  # every stage takes the Handle first, then its inputs

    def _observed(self, stage: AsyncFn) -> AsyncFn:
        """Wrap a stage to write ``stage_event`` at its start and end.

        A stage does work of its own in the parent (building inputs, collecting results) that no
        worker task covers, so its wall time is not the sum of its tasks. Stages run in the
        parent, so this wrapper may hold ``self``; only worker functions are shipped elsewhere.

        Args:
            stage: ``async def stage(handle, *dependencies)``.

        Returns:
            The same stage, recorded. It keeps the stage's name and signature. With observation
            off, the stage itself, untouched.
        """
        if not self._observe:
            return stage

        @functools.wraps(stage)
        async def observed(handle: Handle, *deps: Any) -> Any:
            self._emit_stage(stage.__name__, "start", {})
            outcome = Outcome.FAILED
            try:
                result = await stage(handle, *deps)
                outcome = Outcome.COMPLETED
                return result
            except asyncio.CancelledError:
                outcome = Outcome.CANCELLED
                raise
            finally:
                self._emit_stage(stage.__name__, "end", {"outcome": outcome.value})

        return observed

    def _emit_stage(self, stage: str, phase: str, attrs: dict[str, AttrValue]) -> None:
        """Write one stage boundary. Stages are not tasks, so no task or attempt id.

        Args:
            stage: The stage function's name, e.g. ``rosetta``.
            phase: ``start`` or ``end``.
            attrs: Extra details; ``outcome`` on ``end``.
        """
        if not self._observe:
            return
        self._emitter.emit(
            event_type=ObservationEvent.STAGE_EVENT,
            source=Source.HANDLE,
            stamp=stamp(),
            stage=stage,
            attrs={"phase": phase, **attrs},
        )

    def worker(  # layer 1: receives the settings
        self,
        *,
        stage: str,
        sub_stage: str,
        resource: str = "cpu",
        description: str = "",
        key: Key,
        **asyncflow_kwargs: Any,
    ) -> Callable[[AsyncFn], AsyncFn]:
        """Decorator: calls of the decorated function run as AsyncFlow tasks and are recorded.

        Example::

            def fold_id(dock_index, list_index, pre):  # same arguments as task_fold
                return f"dock{dock_index}", list_index

            @handle.worker(stage="fold", sub_stage="fold_oligomer", resource="gpu", key=fold_id)
            async def task_fold(dock_index, list_index, pre): ...

            await task_fold(1, 3, pre)   # task t-fold_oligomer-dock1-3

        Args:
            stage: The pipeline stage the worker belongs to (``dock``): the stage function that
                calls it. Lowercase letters, digits and underscores.
            sub_stage: The worker's name (``prescore``), which is what task ids carry. Same
                charset. Required, like ``stage``: a stage with no separate parts passes its own
                name here (``score_designs`` / ``score_designs``).
            resource: ``cpu`` or ``gpu``, recorded on ``created``. A ``gpu`` worker's
                ``payload_finish`` also has ``gpu_busy_s``.
            description: What the worker does; documentation for readers, not recorded.
            key: Required. Receives the call's arguments and returns ``(scope, n)``: the candidate
                and its index in the data, never the call order. Use ``once`` for a worker that
                is called once per run.
            **asyncflow_kwargs: Passed to ``flow.function_task`` unchanged.

        Returns:
            The decorator.

        Raises:
            ValueError: If ``stage`` is not a valid name.
            pydantic.ValidationError: If ``sub_stage`` is not a valid name.
        """
        if _NAME.fullmatch(stage) is None:
            raise ValueError(f"stage must be lowercase letters, digits and underscores: {stage!r}")
        TaskId.build(sub_stage, "all", 0)  # reject a bad name now, not at the first call

        def decorate(fn: AsyncFn) -> AsyncFn:  # layer 2: receives the function
            # a) Build the function the Dragon child will run: fn, plus the child-side recording
            #    (restore sys.path, payload_start, fn, payload_finish). Nothing runs yet.
            remote_fn = _make_remote(fn, sub_stage, self._ctx, uses_gpu=resource == "gpu")
            # b) Register it with AsyncFlow, the same as writing @flow.function_task(...) above it.
            #    Calling af_task(...) later submits it to the backend and returns a future.
            af_task = self._flow.function_task(**asyncflow_kwargs)(remote_fn)

            @functools.wraps(
                fn
            )  # layer 3: calls the function w some arguments and does something else
            async def stand_in(*args: Any, **kwargs: Any) -> Any:
                return await self._call(af_task, stage, sub_stage, resource, key, args, kwargs)

            return stand_in  # the stage code's name for the function now points here

        return decorate

    async def _call(
        self,
        af_task: AsyncFn,
        stage: str,
        sub_stage: str,
        resource: str,
        key: Key,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        """Run one worker call as an AsyncFlow task, recording it from the parent.

        Args:
            af_task: The registered AsyncFlow task.
            stage: The pipeline stage the worker belongs to.
            sub_stage: The worker's name.
            resource: ``cpu`` or ``gpu``.
            key: The worker's key.
            args: The call's positional arguments.
            kwargs: The call's keyword arguments.

        Returns:
            The worker function's return value.

        Raises:
            ValueError: If this run already had a call with the same task id.
            Exception: Whatever the task raised, after the failure is recorded.
        """
        # 1. Name the task from the call's data, and claim the id for this run.
        scope, n = key(*args, **kwargs)
        attempt = self._open(TaskId.build(sub_stage, scope, n))
        self._emit(TaskEvent.CREATED, attempt, stage, {"resource": resource})

        # 2. Run it. The label makes AsyncFlow stamp the attempt id on all its events for it;
        #    _aeh_attempt tells the child which attempt it is running.
        label = str(attempt)
        try:
            result = await af_task(*args, workflow_id=label, _aeh_attempt=label, **kwargs)
        except asyncio.CancelledError:
            self._emit(TaskEvent.TERMINAL, attempt, stage, {"outcome": Outcome.CANCELLED.value})
            raise
        except Exception as exc:
            failed: dict[str, AttrValue] = {
                "outcome": Outcome.FAILED.value,
                "failure_kind": classify(exc).value,
                "reason": str(exc)[:_REASON_CHARS],
            }
            self._emit(TaskEvent.TERMINAL, attempt, stage, failed)
            raise

        # 3. The result is back in the parent. (No result_available: it means "validated and
        #    ready to release to the controller", a step only the Coordinator has, in H and D.)
        self._emit(TaskEvent.TERMINAL, attempt, stage, {"outcome": Outcome.COMPLETED.value})
        return result

    def _open(self, task: TaskId) -> AttemptId:
        """Claim a task id for this run and return its first attempt.

        No ``await`` in here, so two calls running side by side cannot both claim one id.

        Args:
            task: The id the call's key produced.

        Returns:
            Attempt 1 of the task.

        Raises:
            ValueError: If the run already has this task: two calls gave the same key.
        """
        if task in self._task_ids:
            raise ValueError(f"task {task} was already called in this run; give the worker a key")
        self._task_ids.add(task)
        return AttemptId(task=task, k=1)

    def _emit(
        self, etype: TaskEvent, attempt: AttemptId, stage: str, attrs: dict[str, AttrValue]
    ) -> None:
        """Write one of the parent's events. The Emitter and ``stamp`` fill the other fields.

        Args:
            etype: The lifecycle point.
            attempt: The attempt it belongs to.
            stage: The pipeline stage the task belongs to; the sub-stage is in the attempt's id.
            attrs: Details for this point.
        """
        if not self._observe:
            return
        self._emitter.emit(
            event_type=etype,
            source=Source.HANDLE,
            stamp=stamp(),
            task_id=str(attempt.task),
            attempt_id=str(attempt),
            stage=stage,
            sub_stage=attempt.task.sub_stage,
            attrs=attrs,
        )
