"""GPU busy-seconds of a payload, from NVIDIA accounting mode: the GPU counterpart of getrusage.

With accounting mode on, the driver keeps a record for every process that used a GPU: ``time``,
how long it held the GPU (ms), and ``gpuUtilization``, the share of that time one of its kernels
ran (%). Their product is the process's GPU busy-time. A record does not say who started the
process, so while the payload runs ``gpu_busy`` asks the GPU once a second which processes it is
running and keeps the ones this process started; at the end it adds up their records.

Checked on fortran: attribution matched ground truth for every payload with six workers sharing
the GPU (job 44528). Records are accurate for GPU processes that live about 20 s or more and
undercount shorter ones (job 44531). Like the CPU figures, it assumes one payload at a time per
process.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Generator
from contextlib import contextmanager, suppress
from typing import Any

import psutil
import pynvml

from aeh.observe.events.schema import AttrValue

POLL_S = 1.0  # seconds between two looks at the GPU's process list

# The three fields when GPU time cannot be read: unknown, never zero.
_UNREAD: dict[str, AttrValue] = {"gpu_held_s": None, "gpu_busy_s": None, "gpu_util_pct": None}


def _usage(gpus: list[Any], pid: int) -> tuple[float, float] | None:
    """One process's GPU time, from its accounting records.

    Args:
        gpus: NVML handles of the GPUs this process sees.
        pid: A process that was seen on one of them.

    Returns:
        ``(held_s, busy_s)`` summed over the GPUs it used: how long it held a GPU, and how long
        one of its kernels ran. None if no GPU has a record for it (the record was overwritten,
        or accounting mode is off).
    """
    held = busy = 0.0
    found = False
    for gpu in gpus:
        try:
            rec = pynvml.nvmlDeviceGetAccountingStats(gpu, pid)
        except pynvml.NVMLError_NotFound:
            continue
        seconds = rec.time / 1000  # the driver reports milliseconds
        held += seconds
        busy += seconds * rec.gpuUtilization / 100
        found = True
    return (held, busy) if found else None


@contextmanager
def gpu_busy(attrs: dict[str, AttrValue]) -> Generator[None, None, None]:
    """Write into ``attrs`` the GPU time of the processes started inside the block.

    Three fields: ``gpu_held_s`` (how long they held a GPU), ``gpu_busy_s`` (how long one of their
    kernels ran) and ``gpu_util_pct`` (busy over held, from the totals; None when nothing held a
    GPU). Never raises, and never changes what the block raises: if GPU time cannot be read, all
    three are None and ``gpu_error`` says why. A measured 0.0 means none of the block's processes
    used a GPU.

    Example:
        gpu: dict[str, AttrValue] = {}
        with gpu_busy(gpu):
            run_fold()  # starts colabfold_batch, which uses the GPU
        gpu  # {"gpu_held_s": 60.0, "gpu_busy_s": 8.4, "gpu_util_pct": 14.0}

    Args:
        attrs: Receives the three fields, and ``gpu_error`` when they are None, as the block ends.

    Yields:
        Nothing: the block is the payload.
    """
    try:
        pynvml.nvmlInit()
        gpus = [pynvml.nvmlDeviceGetHandleByIndex(i) for i in range(pynvml.nvmlDeviceGetCount())]
    except pynvml.NVMLError as err:
        attrs.update(_UNREAD, gpu_error=f"NVML did not start: {err}")
        yield
        return

    me = os.getpid()
    seen: set[int] = set()  # GPU processes already checked: each is checked once
    mine: set[int] = set()  # those this process started, directly or through its children
    errors: list[str] = []
    stop = threading.Event()

    def watch() -> None:
        while not stop.wait(POLL_S):
            try:
                running = [pynvml.nvmlDeviceGetComputeRunningProcesses(g) for g in gpus]
            except pynvml.NVMLError as err:
                errors.append(f"listing GPU processes failed: {err}")
                return
            for pid in {p.pid for procs in running for p in procs} - seen:
                seen.add(pid)
                with suppress(psutil.Error):  # it exited, or we may not look at it
                    if me in (parent.pid for parent in psutil.Process(pid).parents()):
                        mine.add(pid)

    watcher = threading.Thread(target=watch, name="aeh-gpu-busy", daemon=True)
    watcher.start()
    try:
        yield
    finally:
        stop.set()
        watcher.join()
        usage: list[tuple[float, float] | None] = []
        try:
            usage = [_usage(gpus, pid) for pid in mine]
        except pynvml.NVMLError as err:
            errors.append(f"reading accounting failed: {err}")
        if not errors and None in usage:
            missing = usage.count(None)
            errors.append(f"{missing} GPU process(es) have no accounting record (accounting off?)")
        if errors:
            attrs.update(_UNREAD, gpu_error=errors[0])
        else:
            held = sum(u[0] for u in usage if u is not None)
            busy = sum(u[1] for u in usage if u is not None)
            attrs.update(
                gpu_held_s=round(held, 3),
                gpu_busy_s=round(busy, 3),
                gpu_util_pct=round(100 * busy / held, 1) if held else None,
            )
        with suppress(pynvml.NVMLError):
            pynvml.nvmlShutdown()
