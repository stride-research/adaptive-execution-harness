"""Worker side of the Handle: runs inside the task's process and records the payload.

Each Dragon task runs in a fresh OS process that inherits neither the parent's ``sys.path`` nor
its log handlers, so ``run_payload`` first restores both. It then writes ``payload_start`` and
``payload_finish`` to this process's own event file, with what the payload was given (cores,
GPUs) and what it used (CPU time, the memory of its process tree, and GPU busy-seconds for GPU
workers). A payload
that raises is re-raised with ``STAGE_ERROR_MARKER`` in its message, so the parent can tell it
from a worker that died.
"""

from __future__ import annotations

import logging
import os
import resource
import socket
import sys
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.contract.ids import AttemptId
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import AttrValue, Source, TaskEvent
from aeh.observe.events.sink import JsonlSink
from aeh.observe.sources.gpu import gpu_busy
from aeh.observe.sources.memory import POLL_S, payload_memory
from aeh.observe.timing.clock import stamp

LOG_FORMAT = "%(asctime)s %(levelname)s [%(processName)s] %(name)s: %(message)s"

# Starts the message of an exception the payload raised. The parent looks for it because
# DragonExecutionBackendV1 hands exceptions back as text, so their type does not survive.
STAGE_ERROR_MARKER = "AEH_STAGE_ERROR"

# ru_maxrss is in kilobytes on Linux and in bytes on macOS.

# This process's emitter per events directory, created on first use. Keyed by pid too, so a forked
# child makes its own instead of writing through its parent's.
_emitters: dict[tuple[int, str], Emitter] = {}


class StageError(Exception):
    """The payload itself raised. Never retried."""


@dataclass(frozen=True, config=ConfigDict(strict=True))
class WorkerContext:
    """What every worker process needs from the parent. Plain strings, so it ships anywhere.

    Attributes:
        run_id: The run the events belong to.
        events_dir: Directory of the run's event files.
        sys_paths: Paths the science code needs on ``sys.path``.
        log_path: The run's shared log file, if any.
        observe: False runs payloads with no events and no usage reads (the overhead pilot).
        memory_poll_s: Seconds between two samples of a payload's memory.
    """

    run_id: str
    events_dir: str
    sys_paths: tuple[str, ...]
    log_path: str | None
    observe: bool = True
    memory_poll_s: float = POLL_S


def attach_log_file(log_path: str | Path, level: int = logging.INFO) -> None:
    """Point the root logger at ``log_path``, once per process and without removing handlers.

    Not ``logging.basicConfig``: Dragon reconfigures the root logger during start-up and drops
    handlers it did not install, so a handler is added here and re-added after the backend exists.

    Args:
        log_path: File every process appends its log lines to.
        level: Root level to ensure, if the current one is higher (never raised).
    """
    target = str(Path(log_path))
    root = logging.getLogger()
    already = any(
        isinstance(h, logging.FileHandler) and h.baseFilename == target for h in root.handlers
    )
    if not already:
        handler = logging.FileHandler(target, mode="a")
        handler.setFormatter(logging.Formatter(LOG_FORMAT))
        root.addHandler(handler)
    if root.level == logging.NOTSET or root.level > level:
        root.setLevel(level)


def process_emitter(run_id: str, events_dir: Path) -> Emitter:
    """Return this process's worker emitter, creating it and its file on first use.

    The file is ``worker-<host>-<pid>.jsonl``, apart from the parent's own file, so a worker that
    runs inside the parent process (a thread backend, or tests) never shares a file with it.

    Args:
        run_id: The run the events belong to.
        events_dir: Directory of the run's event files.

    Returns:
        The emitter.
    """
    pid = os.getpid()
    slot = (pid, str(events_dir))
    if slot not in _emitters:
        sink = JsonlSink(events_dir / f"worker-{socket.gethostname()}-{pid}.jsonl")
        _emitters[slot] = Emitter(run_id, sink.write)
    return _emitters[slot]


def _usage() -> tuple[float, float, float]:
    """Read this process's CPU use: ``(user s, system s, waited-for children's s)``.

    Running totals since the process started; a payload's CPU is the difference across it, which
    stays per task in a long-lived worker (the Batch backend) as long as it runs one task at a
    time. Memory is not read here: a process's peak is a high-water mark over its whole life, so
    it is not a task's peak once workers outlive tasks; the job's peak comes from its cgroup.
    """
    me = resource.getrusage(resource.RUSAGE_SELF)
    kids = resource.getrusage(resource.RUSAGE_CHILDREN)
    return me.ru_utime, me.ru_stime, kids.ru_utime + kids.ru_stime


_payloads_run = 0  # payloads this process has started; see _given


def _given() -> dict[str, AttrValue]:
    """What the process was given: its CPU cores, its visible GPUs, and its payload count.

    ``process_payload_index`` is 1 for the first payload this process runs and grows by one per
    payload. Under the Batch backend workers outlive tasks: a payload with index 1 pays the
    process's module imports, a later one does not, so its CPU is lower for the same work. Under
    a backend that starts a process per task it is always 1.
    """
    global _payloads_run
    _payloads_run += 1
    cores = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    return {
        "cores": cores,
        "gpus": os.environ.get("CUDA_VISIBLE_DEVICES"),
        "process_payload_index": _payloads_run,
    }


def _emit(emitter: Emitter, etype: TaskEvent, attempt: str, attrs: dict[str, AttrValue]) -> None:
    """Write one of the worker's events. The Emitter and ``stamp`` fill the other fields.

    Args:
        emitter: This process's worker emitter.
        etype: ``payload_start`` or ``payload_finish``.
        attempt: The attempt id the payload runs for.
        attrs: Details for this point.
    """
    emitter.emit(
        event_type=etype,
        source=Source.WORKER,
        stamp=stamp(),
        task_id=str(AttemptId.parse(attempt).task),
        attempt_id=attempt,
        attrs=attrs,
    )


async def run_payload(
    fn: Callable[..., Awaitable[Any]],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    attempt: str,
    ctx: WorkerContext,
    uses_gpu: bool = False,
) -> Any:
    """Run one payload in this process, recording its start, finish and resource use.

    Args:
        fn: The stage's worker function.
        args: Its positional arguments.
        kwargs: Its keyword arguments.
        attempt: The AEH attempt id, e.g. ``t-fold_oligomer-dock1-3-a1``.
        ctx: The run's settings for workers.
        uses_gpu: True for a worker declared with ``resource="gpu"``: ``payload_finish`` then
            also has ``gpu_busy_s``, the GPU busy-seconds of the processes the payload started
            (and ``gpu_error`` when that is None). Other workers get no GPU fields.

    ``payload_finish`` has ``raised``: None if ``fn`` returned, else the exception's type name
    (``ValueError``, ``CancelledError``, ...). With ``ctx.observe`` False nothing is written and
    the payload's exception passes through unwrapped.

    Returns:
        Whatever ``fn`` returns, unchanged.

    Raises:
        StageError: If ``fn`` raised an ``Exception``; its message starts with
            ``STAGE_ERROR_MARKER``.
        BaseException: A cancellation or exit is re-raised as it is.
    """
    # 1. A fresh process has neither the science code on sys.path nor the run's log file.
    for path in ctx.sys_paths:
        if path not in sys.path:
            sys.path.insert(0, path)
    if ctx.log_path:
        attach_log_file(ctx.log_path)

    # 2. Observation off: run the payload and nothing else. Setup above is execution, so it stays.
    if not ctx.observe:
        return await fn(*args, **kwargs)

    emitter = process_emitter(ctx.run_id, Path(ctx.events_dir))

    # 3. Record what the payload was given, then run it.
    _emit(emitter, TaskEvent.PAYLOAD_START, attempt, _given())
    user0, sys0, kids0 = _usage()
    gpu: dict[str, AttrValue] = {}
    mem: dict[str, AttrValue] = {}
    raised: str | None = None
    try:
        with payload_memory(mem, ctx.memory_poll_s), gpu_busy(gpu) if uses_gpu else nullcontext():
            return await fn(*args, **kwargs)
    except Exception as exc:
        # The payload itself raised: mark it, so the parent can tell it from a worker that died.
        raised = type(exc).__name__
        raise StageError(f"{STAGE_ERROR_MARKER} {raised}: {exc}") from exc
    except BaseException as exc:
        # Cancellation, SystemExit, KeyboardInterrupt: the payload did not return, so record it,
        # but pass it on unchanged. It is not a stage error and must not be wrapped as one.
        raised = type(exc).__name__
        raise
    finally:
        # 4. Record what it used, whether it returned or raised.
        user1, sys1, kids1 = _usage()
        _emit(
            emitter,
            TaskEvent.PAYLOAD_FINISH,
            attempt,
            {
                "cpu_user_s": round(user1 - user0, 3),
                "cpu_sys_s": round(sys1 - sys0, 3),
                "cpu_children_s": round(kids1 - kids0, 3),
                **gpu,
                **mem,
                "raised": raised,
            },
        )
