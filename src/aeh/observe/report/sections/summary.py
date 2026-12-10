"""Summary: the run's headline numbers.

Sources: ``run_wall_s`` (driver's run events), the cost profile (T25) and the rebuilt tasks.
"""

from __future__ import annotations

from aeh.observe.events.schema import Outcome, RunEvent
from aeh.observe.measures.run.wall import run_wall_s
from aeh.observe.report.data import RunData
from aeh.observe.report.section import Column, Gap, Section, Table, Tile, show, value_of


def build(run: RunData) -> Section:
    """Configuration, wall time, CPU and GPU utilization, concurrency and task outcomes."""
    gaps: list[Gap] = []
    c = run.cost
    ended = [e for e in run.events if e.event_type is RunEvent.RUN_ENDED]
    outcome = str(ended[0].attrs.get("outcome")) if ended else "never ended"
    last = [t.attempts[max(t.attempts)].outcome for t in run.tasks if t.attempts]
    attempts = sum(len(t.attempts) for t in run.tasks)
    job_id = (run.manifest or {}).get("hardware", {}).get("slurm_job_id")
    cpu_used, cpu_alloc = c.cpu_job_s.value, c.cpu_allocated_s.value
    gpu_busy, gpu_alloc = c.gpu_busy_s.value, c.gpu_allocated_s.value
    tiles = [
        Tile("Configuration", run.config or "unknown", "text", f"run {run.run_id}"),
        Tile("Wall time", value_of(run_wall_s(run.events), "summary: wall", gaps), "s", outcome),
        Tile(
            "CPU utilization",
            value_of(c.cpu_utilization, "summary: cpu_utilization", gaps),
            "ratio",
            f"{show(cpu_used, 's')} of {show(cpu_alloc, 's')} CPU time",
        ),
        Tile(
            "GPU utilization",
            value_of(c.gpu_utilization, "summary: gpu_utilization", gaps),
            "ratio",
            f"busy {show(gpu_busy, 's')} of {show(gpu_alloc, 's')}",
        ),
        Tile(
            "Average concurrency",
            value_of(c.average_concurrency, "summary: average_concurrency", gaps),
            "tasks",
            "tasks running at once, over the allocation",
        ),
        Tile(
            "Tasks",
            len(run.tasks),
            "count",
            f"{last.count(Outcome.COMPLETED)} completed, {last.count(Outcome.FAILED)} failed, "
            f"{attempts} attempts",
        ),
    ]
    alloc = run.allocation
    facts = Table(
        "Run",
        [Column("Field"), Column("Value")],
        [
            ["Run", run.run_id],
            ["Slurm job", str(job_id) if job_id else None],
            ["Configuration", run.config],
            ["Outcome", outcome],
            ["CPUs allocated", str(alloc.cpus) if alloc else None],
            ["GPUs allocated", str(alloc.gpus) if alloc else None],
            ["Allocation window", show(alloc.window_s, "s") if alloc else None],
        ],
    )
    return Section(
        id="summary",
        title="Summary",
        status="shown",
        summary=(
            "The run at a glance. Utilization is used over allocated time; concurrency is task "
            "seconds over the allocation window."
        ),
        tiles=tiles,
        tables=[facts],
        gaps=gaps,
    )
