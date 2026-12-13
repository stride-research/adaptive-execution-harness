"""Cost profile of a run: what it held, what it used, and what sat idle.

One to one with the allocation, with no charging policy: one allocated CPU-second costs one
CPU-second. CPU and GPU are kept apart and never added. Inputs are files every run writes: the
Slurm capture (``<run_dir>/slurm/``) and the events (``<run_dir>/events/``).

Example (job 44548: 64 CPUs and 1 GPU held for 252 s, four folds and twenty CPU tasks):
``cpu_allocated_s`` 16128, ``cpu_payloads_s`` 1000.6, ``gpu_allocated_s`` 252, ``gpu_busy_s``
57.5, ``gpu_idle_s`` 194.5, ``gpu_utilization`` 0.228, ``average_concurrency`` 3.126. That run
predates the cgroup capture, so the whole-job figures are ``not_collected``.

Worker-slot occupancy is left out until the Dragon v3 move, which brings a fixed worker pool
(open question 30). Runs at the end of each job from ``run_sbatch.sh``, or later on any run::

    python -m aeh.observe.measures.run.cost <run_dir>    # writes <run_dir>/cost_profile.json
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pydantic import ConfigDict, TypeAdapter
from pydantic.dataclasses import dataclass

from aeh.observe.events.reader import read_run_events
from aeh.observe.events.schema import AttrValue, TaskEvent
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.intervals import NS_PER_S
from aeh.observe.measures.utils.payloads import mono, one_clock
from aeh.observe.run.allocation import Allocation, read_allocation
from aeh.observe.state.rebuild import rebuild_tasks

COST_FILE = "cost_profile.json"
_CPU_FIELDS = ("cpu_user_s", "cpu_sys_s", "cpu_children_s")


@dataclass(frozen=True, config=ConfigDict(strict=True))
class CostProfile:
    """Held, used and idle capacity of one run. Every figure covers the whole run.

    Attributes:
        allocation: What Slurm allocated, or None if the capture could not be read.
        event_problems: Event files that were cut off or had unparsable lines.
        cpu_allocated_s: CPUs times the provisioning window.
        cpu_payloads_s: CPU used inside task payloads: user, system and their children.
        cpu_job_s: CPU used by the whole job, from its cgroup.
        cpu_outside_payloads_s: Whole job minus payloads: the parent (stage glue code, AsyncFlow,
            AEH's events), Dragon's runtime, and start-up before the first task. Not "overhead":
            part of it is necessary work.
        cpu_idle_s: Allocated minus the whole job.
        cpu_utilization: Whole job over allocated.
        gpu_allocated_s: GPUs times the provisioning window.
        gpu_busy_s: Seconds a kernel of a GPU task ran, summed over GPU payloads.
        gpu_idle_s: Allocated minus busy.
        gpu_utilization: Busy over allocated.
        average_concurrency: Payload seconds over the window: tasks running at once, on average.
        memory_allocated_mb: Memory Slurm allocated to the job.
        memory_peak_mb: The most memory the whole job held at once (its cgroup's ``memory.peak``,
            page cache and ``/dev/shm`` included). One number for the job: no per-task peak.
        memory_peak_share: Peak over allocated: how close the job came to its ``--mem`` limit.
    """

    allocation: Allocation | None
    event_problems: list[str]
    cpu_allocated_s: Measurement
    cpu_payloads_s: Measurement
    cpu_job_s: Measurement
    cpu_outside_payloads_s: Measurement
    cpu_idle_s: Measurement
    cpu_utilization: Measurement
    gpu_allocated_s: Measurement
    gpu_busy_s: Measurement
    gpu_idle_s: Measurement
    gpu_utilization: Measurement
    average_concurrency: Measurement
    memory_allocated_mb: Measurement
    memory_peak_mb: Measurement
    memory_peak_share: Measurement


def _measured(value: float, unit: str) -> Measurement:
    return Measurement(Status.MEASURED, round(value, 3), unit, scope="run")


def _partial(value: float, unit: str, reason: str) -> Measurement:
    return Measurement(Status.INCOMPLETE, round(value, 3), unit, reason, scope="run")


def _number(attrs: dict[str, AttrValue], key: str) -> float | None:
    """``attrs[key]`` if it is a number, else None (missing, None, or not numeric)."""
    value = attrs.get(key)
    return float(value) if isinstance(value, int | float) else None


def _difference(a: Measurement, b: Measurement, unit: str, what: str) -> Measurement:
    """``a - b`` when both are measured, else the reason it is missing."""
    if a.status is Status.MEASURED and b.status is Status.MEASURED:
        assert a.value is not None and b.value is not None
        return _measured(a.value - b.value, unit)
    return gap(Status.NOT_COLLECTED, f"{what} needs both inputs measured", "run")


def _ratio(a: Measurement, b: Measurement, what: str) -> Measurement:
    """``a / b`` when both are measured and ``b`` is positive, else the reason it is missing."""
    if a.status is Status.MEASURED and b.status is Status.MEASURED and b.value:
        assert a.value is not None
        return _measured(a.value / b.value, "ratio")
    return gap(Status.NOT_COLLECTED, f"{what} needs both inputs measured", "run")


def cost_profile(run_dir: Path) -> CostProfile:
    """Build the cost profile of the run in ``run_dir``.

    Args:
        run_dir: The run's results directory, with ``slurm/`` and ``events/``.

    Returns:
        The profile. Missing inputs give ``not_collected`` figures with their reason, never zeros.

    Raises:
        FileNotFoundError: If ``run_dir`` has no events directory.
        aeh.observe.state.task.IllegalTransition: If the events break a task's lifecycle.
    """
    run = read_run_events(Path(run_dir) / "events")
    tasks = list(rebuild_tasks(run.events).values())
    attempts = [a for task in tasks for a in task.attempts.values()]
    try:
        alloc: Allocation | None = read_allocation(Path(run_dir))
        no_alloc = ""
    except (FileNotFoundError, ValueError) as err:
        alloc, no_alloc = None, f"no Slurm allocation: {err}"

    # Payload starts and finishes, per attempt.
    started = [a for a in attempts if TaskEvent.PAYLOAD_START in a.aeh_lifecycle]
    finished = [a for a in started if TaskEvent.PAYLOAD_FINISH in a.aeh_lifecycle]
    unfinished = len(started) - len(finished)
    finishes = [a.aeh_lifecycle[TaskEvent.PAYLOAD_FINISH].attrs for a in finished]

    # CPU inside payloads.
    cpu_values = [_number(f, k) for f in finishes for k in _CPU_FIELDS]
    if None in cpu_values:
        cpu_payloads = gap(Status.NOT_COLLECTED, "a payload_finish has no CPU fields", "run")
    elif unfinished:
        total = sum(v for v in cpu_values if v is not None)
        cpu_payloads = _partial(total, "s", f"{unfinished} payload(s) never finished")
    else:
        cpu_payloads = _measured(sum(v for v in cpu_values if v is not None), "s")

    # CPU of the whole job, and what the allocation was.
    if alloc is None:
        cpu_allocated = gap(Status.NOT_COLLECTED, no_alloc, "run")
        cpu_job = gap(Status.NOT_COLLECTED, no_alloc, "run")
    else:
        cpu_allocated = _measured(alloc.cpus * alloc.window_s, "s")
        cpu_job = (
            _measured(alloc.job_cpu_s, "s")
            if alloc.job_cpu_s is not None
            else gap(Status.NOT_COLLECTED, "no cgroup_cpu.stat in slurm/", "run")
        )

    # GPU: tasks declared with resource="gpu" carry gpu_busy_s on payload_finish. The resource is
    # on the task's created event, which only attempt 1 has; a retry is still a GPU task.
    gpu_tasks = [
        a
        for task in tasks
        if task.created is not None and task.created.attrs.get("resource") == "gpu"
        for a in task.attempts.values()
        if TaskEvent.PAYLOAD_START in a.aeh_lifecycle
    ]
    gpu_finishes = [
        a.aeh_lifecycle[TaskEvent.PAYLOAD_FINISH].attrs
        for a in gpu_tasks
        if TaskEvent.PAYLOAD_FINISH in a.aeh_lifecycle
    ]
    if alloc is None:
        gpu_allocated = gap(Status.NOT_COLLECTED, no_alloc, "run")
        gpu_busy = gap(Status.NOT_COLLECTED, no_alloc, "run")
    elif alloc.gpus == 0:
        gpu_allocated = gap(Status.NOT_APPLICABLE, "no GPU allocated", "run")
        gpu_busy = gap(Status.NOT_APPLICABLE, "no GPU allocated", "run")
    else:
        gpu_allocated = _measured(alloc.gpus * alloc.window_s, "s")
        if any("gpu_busy_s" not in f for f in gpu_finishes):
            gpu_busy = gap(
                Status.NOT_COLLECTED,
                "a GPU payload has no gpu_busy_s (before GPU accounting)",
                "run",
            )
        else:
            busy = [_number(f, "gpu_busy_s") for f in gpu_finishes]
            unread = busy.count(None) + len(gpu_tasks) - len(gpu_finishes)
            total = sum(b for b in busy if b is not None)
            gpu_busy = (
                _partial(total, "s", f"{unread} GPU payload(s) without a reading")
                if unread
                else _measured(total, "s")
            )

    # How many tasks ran at once, on average, over the window.
    if alloc is None:
        concurrency = gap(Status.NOT_COLLECTED, no_alloc, "run")
    else:
        edges = [
            (a.aeh_lifecycle[TaskEvent.PAYLOAD_START], a.aeh_lifecycle[TaskEvent.PAYLOAD_FINISH])
            for a in finished
        ]
        clock_error = one_clock([e for pair in edges for e in pair])
        if clock_error is not None:
            concurrency = gap(*clock_error, scope="run")
        else:
            task_s = sum(mono(finish) - mono(start) for start, finish in edges) / NS_PER_S
            per_s = task_s / alloc.window_s
            concurrency = (
                _partial(per_s, "tasks", f"{unfinished} payload(s) never finished")
                if unfinished
                else _measured(per_s, "tasks")
            )

    # Memory: allocated, and the job's peak from its cgroup.
    if alloc is None:
        mem_allocated = gap(Status.NOT_COLLECTED, no_alloc, "run")
        mem_peak = gap(Status.NOT_COLLECTED, no_alloc, "run")
    else:
        mem_allocated = (
            _measured(alloc.mem_mb, "MB")
            if alloc.mem_mb is not None
            else gap(Status.NOT_COLLECTED, "AllocTRES has no mem", "run")
        )
        mem_peak = (
            _measured(alloc.job_memory_peak_mb, "MB")
            if alloc.job_memory_peak_mb is not None
            else gap(Status.NOT_COLLECTED, "no cgroup_memory.peak in slurm/", "run")
        )

    return CostProfile(
        allocation=alloc,
        event_problems=run.problems,
        cpu_allocated_s=cpu_allocated,
        cpu_payloads_s=cpu_payloads,
        cpu_job_s=cpu_job,
        cpu_outside_payloads_s=_difference(cpu_job, cpu_payloads, "s", "outside payloads"),
        cpu_idle_s=_difference(cpu_allocated, cpu_job, "s", "CPU idle"),
        cpu_utilization=_ratio(cpu_job, cpu_allocated, "CPU utilization"),
        gpu_allocated_s=gpu_allocated,
        gpu_busy_s=gpu_busy,
        gpu_idle_s=_difference(gpu_allocated, gpu_busy, "s", "GPU idle"),
        gpu_utilization=_ratio(gpu_busy, gpu_allocated, "GPU utilization"),
        average_concurrency=concurrency,
        memory_allocated_mb=mem_allocated,
        memory_peak_mb=mem_peak,
        memory_peak_share=_ratio(mem_peak, mem_allocated, "memory peak share"),
    )


def write_cost_profile(run_dir: Path) -> Path:
    """Build the profile and write it to ``<run_dir>/cost_profile.json``.

    Args:
        run_dir: The run's results directory.

    Returns:
        The file written.
    """
    out = Path(run_dir) / COST_FILE
    out.write_bytes(TypeAdapter(CostProfile).dump_json(cost_profile(run_dir), indent=2))
    return out


def _main() -> None:
    """Command line: ``python -m aeh.observe.measures.run.cost <run_dir>``."""
    parser = argparse.ArgumentParser(prog="python -m aeh.observe.measures.run.cost")
    parser.add_argument("run_dir", type=Path, help="a run's results directory")
    print(f"wrote {write_cost_profile(parser.parse_args().run_dir)}")


if __name__ == "__main__":
    _main()
