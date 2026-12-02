"""The Handle: what every stage receives, and the AEH writer in the parent process.

A stage registers its workers with ``handle.worker(...)`` and calls them like plain async
functions. For every call the Handle names the task from the call's data (``key``), writes
``created``, labels the AsyncFlow call with the attempt id (``workflow_id``, which joins
AsyncFlow's events to the attempt), awaits it, and writes ``result_available`` and ``terminal``.
The worker side, in the task's own process, is ``aeh.handle.worker``.

Retry is off: a system failure is recorded and the task ends. How the parent tells a system
failure from a stage error depends on the execution backend (open question #29); it is
``classify`` alone, so moving to another Dragon backend rewrites only that function.

Rules for stage code, unchanged from the Handle this replaces:

* Futures are passed to ``run`` positionally; AsyncFlow 0.5.1 does not track keyword futures.
* Never put a future inside a list, dict or tuple argument; only top-level ones are tracked.
* A worker function must be nested inside its stage, so it pickles by value (job 24049).
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from aeh.contract.ids import AttemptId, TaskId
from aeh.handle.worker import STAGE_ERROR_MARKER, StageError
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import AttrValue, FailureKind, Outcome, Source, TaskEvent
from aeh.observe.timing.clock import stamp

# Names a call's task from its arguments: ``key(*args, **kwargs) -> (scope, n)``.
Key = Callable[..., tuple[str, int]]

# How much of a failure's message a terminal keeps.
_REASON_CHARS = 500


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
        """
        self._flow = flow
        self.config = config
        self.out_dir = Path(out_dir)
        self._emitter = emitter
        self._events_dir = Path(events_dir)
        self._sys_paths = tuple(str(p) for p in sys_paths)
        self._log_path = str(log_path) if log_path else None
        self._task_ids: set[TaskId] = set()

    def run(self, stage: Callable[..., Awaitable[Any]], *deps: Any) -> Any:
        """Register ``stage`` as an AsyncFlow block and return its future.

        Args:
            stage: ``async def stage(handle, *dependencies)``.
            deps: Other stages' futures or plain values, passed positionally.

        Returns:
            The block's future.
        """
        return self._flow.block(stage)(self, *deps)

    def worker(
        self,
        *,
        name: str,
        resource: str = "cpu",
        description: str = "",
        key: Key | None = None,
        **asyncflow_kwargs: Any,
    ) -> Callable[[Callable[..., Awaitable[Any]]], Callable[..., Awaitable[Any]]]:
        """Decorator that turns a nested async function into an observed AsyncFlow task.

        Example::

            def fold_id(dock_index, list_index, pre):
                return f"dock{dock_index}", list_index

            @handle.worker(name="fold_oligomer", resource="gpu", key=fold_id)
            async def task_fold(dock_index, list_index, pre): ...

            await task_fold(1, 3, pre)   # task t-fold_oligomer-dock1-3, attempt ...-a1

        Args:
            name: The stage name in task ids, lowercase letters, digits and underscores.
            resource: ``cpu`` or ``gpu``, recorded on ``created``.
            description: What the worker does, for readers of the code.
            key: Returns ``(scope, n)`` from the call's arguments: the candidate and its index in
                the data, never the call order. Omit for a worker called once per run, whose
                task is ``t-<name>-run-0``.
            **asyncflow_kwargs: Passed to ``flow.function_task`` unchanged.

        Returns:
            A decorator. The decorated function is called and awaited like the original.

        Raises:
            pydantic.ValidationError: If ``name`` is not a valid stage name.
        """
        TaskId.build(name, "run", 0)  # reject a bad name at registration, not at the first call
        del description  # documentation only
        # Plain data for the worker closure: it must never capture ``self`` (the engine).
        run_id = self._emitter.run_id
        events_dir = str(self._events_dir)
        sys_paths = self._sys_paths
        log_path = self._log_path

        def decorate(fn: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
            @self._flow.function_task(**asyncflow_kwargs)  # type: ignore[untyped-decorator]
            @functools.wraps(fn)
            async def remote(*args: Any, _aeh_attempt: str, **kwargs: Any) -> Any:
                # In the task's process; imported from site-packages, the only path it can count on.
                from aeh.handle.worker import run_payload

                return await run_payload(
                    fn,
                    args,
                    kwargs,
                    attempt=_aeh_attempt,
                    run_id=run_id,
                    events_dir=events_dir,
                    sys_paths=sys_paths,
                    log_path=log_path,
                )

            @functools.wraps(fn)
            async def call(*args: Any, **kwargs: Any) -> Any:
                scope, n = key(*args, **kwargs) if key is not None else ("run", 0)
                attempt = self._open(TaskId.build(name, scope, n))
                emit = functools.partial(self._emit, attempt=attempt, kind=name)
                emit(TaskEvent.CREATED, {"resource": resource})
                try:
                    result = await remote(
                        *args, workflow_id=str(attempt), _aeh_attempt=str(attempt), **kwargs
                    )
                except asyncio.CancelledError:
                    emit(TaskEvent.TERMINAL, {"outcome": Outcome.CANCELLED.value})
                    raise
                except Exception as exc:
                    emit(
                        TaskEvent.TERMINAL,
                        {
                            "outcome": Outcome.FAILED.value,
                            "failure_kind": classify(exc).value,
                            "reason": str(exc)[:_REASON_CHARS],
                        },
                    )
                    raise
                emit(TaskEvent.RESULT_AVAILABLE, {})
                emit(TaskEvent.TERMINAL, {"outcome": Outcome.COMPLETED.value})
                return result

            return call

        return decorate

    def _open(self, task: TaskId) -> AttemptId:
        """Claim a task id for this run and return its first attempt.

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
        self, etype: TaskEvent, attrs: dict[str, AttrValue], *, attempt: AttemptId, kind: str
    ) -> None:
        self._emitter.emit(
            event_type=etype,
            source=Source.HANDLE,
            stamp=stamp(),
            task_id=str(attempt.task),
            attempt_id=str(attempt),
            kind=kind,
            attrs=attrs,
        )
