"""Summary: the run's headline numbers.

Sources: ``run_wall_s`` (driver's run events), the cost profile (T25) and the rebuilt tasks. Every
tile explains itself on hover (see ``explain.py``).
"""

from __future__ import annotations

from aeh.observe.events.schema import Outcome, RunEvent
from aeh.observe.measures.run.wall import run_wall_s
from aeh.observe.reports.common.section import (
    Column,
    Gap,
    How,
    Section,
    Table,
    Tile,
    show,
    value_of,
)
from aeh.observe.reports.individual import explain as ex
from aeh.observe.reports.individual.data import RunData
from aeh.observe.reports.individual.sections.validation import Validation


def build(run: RunData) -> Section:
    """Configuration, wall time, CPU and GPU utilization, concurrency and task outcomes."""
    gaps: list[Gap] = []
    c = run.cost
    started = [e for e in run.events if e.event_type is RunEvent.RUN_STARTED]
    ended = [e for e in run.events if e.event_type is RunEvent.RUN_ENDED]
    outcome = str(ended[0].attrs.get("outcome")) if ended else "never ended"
    last = [t.attempts[max(t.attempts)].outcome for t in run.tasks if t.attempts]
    completed, failed = last.count(Outcome.COMPLETED), last.count(Outcome.FAILED)
    attempts = sum(len(t.attempts) for t in run.tasks)
    job_id = (run.manifest or {}).get("hardware", {}).get("slurm_job_id")
    wall = run_wall_s(run.events)
    wall_how = How(
        "run_ended - run_started",
        f"{ex.utc(ended[0] if ended else None)} - {ex.utc(started[0] if started else None)} = "
        f"{show(wall.value, 's')} (driver's monotonic clock)"
        if wall.value is not None
        else ex.missing(wall),
        [
            ex.inp("run_started", ex.utc(started[0] if started else None), None, "driver event"),
            ex.inp("run_ended", ex.utc(ended[0] if ended else None), None, "driver event"),
        ],
        ex.definition(run_wall_s),
    )
    check = Validation(run)
    tiles = [
        Tile(
            "Verdict",
            check.verdict,
            "text",
            check.summary,
            check.how,
        ),
        Tile(
            "Configuration",
            run.config or "unknown",
            "text",
            f"run {run.run_id}",
            How(
                "read from manifest.json (config)",
                run.config or "missing",
                [ex.inp("configuration", run.config, None, "manifest.json")],
            ),
        ),
        Tile("Wall time", value_of(wall, "summary: wall", gaps), "s", outcome, wall_how),
        Tile(
            "CPU utilization",
            value_of(c.cpu_utilization, "summary: cpu_utilization", gaps),
            "ratio",
            f"{show(c.cpu_job_s.value, 's')} of {show(c.cpu_allocated_s.value, 's')} CPU time",
            ex.cpu_utilization(run),
        ),
        Tile(
            "GPU utilization",
            value_of(c.gpu_utilization, "summary: gpu_utilization", gaps),
            "ratio",
            f"busy {show(c.gpu_busy_s.value, 's')} of {show(c.gpu_allocated_s.value, 's')}",
            ex.gpu_utilization(run),
        ),
        Tile(
            "Average concurrency",
            value_of(c.average_concurrency, "summary: average_concurrency", gaps),
            "tasks",
            "tasks running at once, over the allocation",
            ex.average_concurrency(run),
        ),
        Tile(
            "Tasks",
            len(run.tasks),
            "count",
            f"{completed} completed, {failed} failed, {attempts} attempts",
            How(
                "count of tasks rebuilt from the events",
                f"{len(run.tasks)} tasks: {completed} completed, {failed} failed; "
                f"{attempts} attempts",
                [ex.inp("tasks", len(run.tasks), "count", "created events (one per task)")],
                "A task's outcome is its last attempt's terminal event.",
            ),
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
            "The run at a glance. Hover or click any number to see how it was computed and from "
            "which files."
        ),
        tiles=tiles,
        tables=[facts],
        gaps=gaps,
    )
