"""What Slurm allocated to a run, read from the files ``slurm.capture`` wrote.

The cost profile (T25) divides by these numbers. On this cluster a CPU is a hardware thread
(``ThreadsPerCore=2``), so ``cpus=64`` is 32 cores; see ``slurm.py`` for the cluster facts.

Example (job 44548): ``AllocTRES=cpu=64,mem=96G,node=1,billing=64,gres/gpu=1``, ``StartTime``
22:36:02 and ``end.txt`` 22:40:14 give ``Allocation(cpus=64, gpus=1, window_s=252.0,
job_cpu_s=None)``: that run predates the cgroup capture.
"""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.run.slurm import CGROUP_FILE, EVENTS_FILE, MEMORY_FILE, SLURM_DIR


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Allocation:
    """What Slurm gave the job.

    Attributes:
        cpus: Allocated CPUs (``AllocTRES`` ``cpu``), hardware threads on this cluster.
        gpus: Allocated GPUs (``AllocTRES`` ``gres/gpu``), 0 if none.
        window_s: Provisioning window: Slurm's ``StartTime`` to the script's exit (``end.txt``).
        job_cpu_s: CPU used by the whole job, every process included (the cgroup's
            ``usage_usec``), or None if it was not captured.
        mem_mb: Allocated memory (``AllocTRES`` ``mem``), or None if not stated.
        job_memory_peak_mb: The most memory the whole job held at once (the cgroup's
            ``memory.peak``), or None if it was not captured.
        job_oom_kills: Processes the kernel killed because the job reached its memory limit
            (``memory.events`` ``oom_kill``), or None if it was not captured. A measured 0 means
            none was killed.
    """

    cpus: int
    gpus: int
    window_s: float
    job_cpu_s: float | None
    mem_mb: float | None = None
    job_memory_peak_mb: float | None = None
    job_oom_kills: int | None = None


_MEM_UNITS = {"K": 1 / 1024, "M": 1.0, "G": 1024.0, "T": 1024.0 * 1024}


def _mem_mb(text: str | None) -> float | None:
    """Slurm's memory amount in MB: ``96G`` gives 98304.0, ``4000M`` gives 4000.0."""
    match = re.fullmatch(r"([\d.]+)([KMGT]?)", text or "")
    return float(match.group(1)) * _MEM_UNITS[match.group(2) or "M"] if match else None


def _field(pattern: str, text: str, where: str) -> str:
    """The first group of ``pattern`` in ``text``.

    Raises:
        ValueError: If ``pattern`` does not match, naming the file in ``where``.
    """
    match = re.search(pattern, text)
    if match is None:
        raise ValueError(f"{where}: no {pattern!r}")
    return match.group(1)


def oom_kills(run_dir: Path) -> int | None:
    """Processes the kernel killed at the job's memory limit (``memory.events`` ``oom_kill``).

    Args:
        run_dir: The run's results directory.

    Returns:
        The count, or None if ``slurm/cgroup_memory.events`` was not captured.

    Raises:
        ValueError: If the file has no ``oom_kill`` line.
    """
    events = Path(run_dir) / SLURM_DIR / EVENTS_FILE
    if not events.exists():
        return None
    return int(_field(r"(?m)^oom_kill (\d+)$", events.read_text(), EVENTS_FILE))


def read_allocation(run_dir: Path) -> Allocation:
    """Read ``<run_dir>/slurm/``.

    Args:
        run_dir: The run's results directory.

    Returns:
        The allocation.

    Raises:
        FileNotFoundError: If ``job.txt`` or ``end.txt`` is missing.
        ValueError: If a field is missing from them, or the window is not positive.
    """
    slurm = Path(run_dir) / SLURM_DIR
    job = (slurm / "job.txt").read_text()
    tres = dict(
        item.split("=", 1) for item in _field(r"AllocTRES=(\S+)", job, "job.txt").split(",")
    )
    if "cpu" not in tres:
        raise ValueError(f"job.txt: AllocTRES has no cpu: {tres}")
    start = datetime.fromisoformat(_field(r"StartTime=(\S+)", job, "job.txt"))
    end = datetime.fromisoformat((slurm / "end.txt").read_text().strip())
    window_s = (end - start).total_seconds()
    if window_s <= 0:
        raise ValueError(f"window from {start} to {end} is not positive")
    cgroup = slurm / CGROUP_FILE
    job_cpu_s = None
    if cgroup.exists():
        job_cpu_s = int(_field(r"usage_usec (\d+)", cgroup.read_text(), CGROUP_FILE)) / 1_000_000
    peak = slurm / MEMORY_FILE
    peak_mb = int(peak.read_text().strip()) / 2**20 if peak.exists() else None
    return Allocation(
        cpus=int(tres["cpu"]),
        gpus=int(tres.get("gres/gpu", "0")),
        window_s=window_s,
        job_cpu_s=job_cpu_s,
        mem_mb=_mem_mb(tres.get("mem")),
        job_memory_peak_mb=peak_mb,
        job_oom_kills=oom_kills(run_dir),
    )
