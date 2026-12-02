"""Worker side of the Handle: runs inside the task's process and records the payload.

Each Dragon task runs in a fresh OS process that inherits neither the parent's ``sys.path`` nor
its log handlers, so ``run_payload`` first restores both. It then writes ``payload_start`` and
``payload_finish`` to this process's own event file, with what the payload was given (cores,
GPUs) and what it used (CPU time, peak memory). A payload that raises is re-raised with
``STAGE_ERROR_MARKER`` in its message, so the parent can tell it from a worker that died.
"""

from __future__ import annotations

import logging
import os
import resource
import socket
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from aeh.contract.ids import AttemptId
from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import AttrValue, Source, TaskEvent
from aeh.observe.events.sink import JsonlSink
from aeh.observe.timing.clock import stamp

LOG_FORMAT = "%(asctime)s %(levelname)s [%(processName)s] %(name)s: %(message)s"

# Starts the message of an exception the payload raised. The parent looks for it because
# DragonExecutionBackendV1 hands exceptions back as text, so their type does not survive.
STAGE_ERROR_MARKER = "AEH_STAGE_ERROR"

# ru_maxrss is in kilobytes on Linux and in bytes on macOS.
_RSS_TO_MB = 1 / 1024**2 if sys.platform == "darwin" else 1 / 1024

# This process's emitter per events directory, created on first use. Keyed by pid too, so a forked
# child makes its own instead of writing through its parent's.
_emitters: dict[tuple[int, str], Emitter] = {}


class StageError(Exception):
    """The payload itself raised. Never retried."""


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


def _usage() -> tuple[float, float, float, float]:
    """Read this process's resource usage.

    Returns:
        ``(user CPU s, system CPU s, children's CPU s, peak RSS MB)``. CPU values are running
        totals; peak RSS is the process's high-water mark, not this payload's.
    """
    me = resource.getrusage(resource.RUSAGE_SELF)
    kids = resource.getrusage(resource.RUSAGE_CHILDREN)
    return (
        me.ru_utime,
        me.ru_stime,
        kids.ru_utime + kids.ru_stime,
        max(me.ru_maxrss, kids.ru_maxrss) * _RSS_TO_MB,
    )


def _given() -> dict[str, AttrValue]:
    """What the process was given: its CPU cores and its visible GPUs."""
    cores = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    return {"cores": cores, "gpus": os.environ.get("CUDA_VISIBLE_DEVICES")}


async def run_payload(
    fn: Callable[..., Awaitable[Any]],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    attempt: str,
    run_id: str,
    events_dir: str,
    sys_paths: tuple[str, ...],
    log_path: str | None,
) -> Any:
    """Run one payload in this process, recording its start, finish and resource use.

    Args:
        fn: The stage's worker function.
        args: Its positional arguments.
        kwargs: Its keyword arguments.
        attempt: The AEH attempt id, e.g. ``t-fold_oligomer-dock1-3-a1``.
        run_id: The run the events belong to.
        events_dir: Directory of the run's event files.
        sys_paths: Paths the science code needs on ``sys.path``.
        log_path: The run's shared log file, if any.

    Returns:
        Whatever ``fn`` returns, unchanged.

    Raises:
        StageError: If ``fn`` raised; its message starts with ``STAGE_ERROR_MARKER``.
    """
    for path in sys_paths:
        if path not in sys.path:
            sys.path.insert(0, path)
    if log_path:
        attach_log_file(log_path)

    emitter = process_emitter(run_id, Path(events_dir))
    task_id = str(AttemptId.parse(attempt).task)

    def emit(etype: TaskEvent, attrs: dict[str, AttrValue]) -> None:
        emitter.emit(
            event_type=etype,
            source=Source.WORKER,
            stamp=stamp(),
            task_id=task_id,
            attempt_id=attempt,
            attrs=attrs,
        )

    emit(TaskEvent.PAYLOAD_START, _given())
    user0, sys0, kids0, _ = _usage()
    raised: str | None = None
    try:
        return await fn(*args, **kwargs)
    except Exception as exc:
        raised = type(exc).__name__
        raise StageError(f"{STAGE_ERROR_MARKER} {raised}: {exc}") from exc
    finally:
        user1, sys1, kids1, peak_mb = _usage()
        emit(
            TaskEvent.PAYLOAD_FINISH,
            {
                "cpu_user_s": round(user1 - user0, 3),
                "cpu_sys_s": round(sys1 - sys0, 3),
                "cpu_children_s": round(kids1 - kids0, 3),
                "process_peak_rss_mb": round(peak_mb, 1),
                "raised": raised,
            },
        )
