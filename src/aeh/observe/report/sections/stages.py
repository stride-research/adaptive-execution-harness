"""Stages: what each stage and sub-stage did and how long it took.

Sources (T21 measures): ``evaluation_counts``, ``stage_task_seconds``, ``stage_execution_span_s``,
``throughput_per_s`` (over the run's wall time) and ``cross_stage_overlap_s``.
"""

from __future__ import annotations

from aeh.observe.measures.run.wall import run_wall_s
from aeh.observe.measures.stage.overlap import cross_stage_overlap_s
from aeh.observe.measures.stage.span import stage_execution_span_s
from aeh.observe.measures.stage.task_seconds import stage_task_seconds
from aeh.observe.measures.stage.throughput import evaluation_counts, throughput_per_s
from aeh.observe.measures.utils.payloads import GroupBy
from aeh.observe.report.data import RunData
from aeh.observe.report.section import Cell, Column, Gap, Section, Table, Tile, value_of

_COLUMNS = [
    Column("Tasks", "count"),
    Column("Completed", "count"),
    Column("Failed", "count"),
    Column("Attempts", "count"),
    Column("Task-seconds", "s"),
    Column("Span", "s"),
    Column("Throughput", "per s"),
]


def _row(run: RunData, group: str, by: GroupBy, gaps: list[Gap]) -> list[Cell]:
    wall = run_wall_s(run.events)
    counts = evaluation_counts(run.tasks, group, by)
    where = f"stages: {group}"
    return [
        counts.evaluations,
        counts.completed,
        counts.failed,
        counts.attempts,
        value_of(stage_task_seconds(run.tasks, group, by), f"{where} task-seconds", gaps),
        value_of(stage_execution_span_s(run.tasks, group, by), f"{where} span", gaps),
        value_of(throughput_per_s(run.tasks, group, wall, by), f"{where} throughput", gaps),
    ]


def build(run: RunData) -> Section:
    """A stage table, a sub-stage table, and the run's cross-stage overlap."""
    gaps: list[Gap] = []
    stage_rows = [[stage, *_row(run, stage, "stage", gaps)] for stage in run.stages]
    order = {s: i for i, s in enumerate(run.stages)}
    subs = sorted(
        {(t.stage or "unknown", t.sub_stage) for t in run.tasks},
        key=lambda p: (order.get(p[0], len(order)), p[1]),
    )
    sub_rows = [[stage, sub, *_row(run, sub, "sub_stage", gaps)] for stage, sub in subs]
    overlap = value_of(cross_stage_overlap_s(run.tasks, "stage"), "stages: overlap", gaps)
    return Section(
        id="stages",
        title="Stages",
        status="shown",
        summary=(
            "Task-seconds add up every task's payload time; span is first start to last finish. "
            "Task-seconds above span means the stage's tasks ran in parallel. Overlap is time when "
            "two or more stages ran payloads at once: 0 for S, where stages run one after another."
        ),
        tiles=[
            Tile("Cross-stage overlap", overlap, "s", "time with payloads of 2+ stages running")
        ],
        tables=[
            Table("By stage", [Column("Stage"), *_COLUMNS], stage_rows),
            Table("By sub-stage", [Column("Stage"), Column("Sub-stage"), *_COLUMNS], sub_rows),
        ],
        gaps=gaps,
    )
