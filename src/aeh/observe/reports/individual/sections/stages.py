"""Stages: what each stage and sub-stage did and how long it took.

Sources (T21 measures): ``evaluation_counts``, ``stage_task_seconds``, ``stage_execution_span_s``,
``throughput_per_s`` (over the run's wall time) and ``cross_stage_overlap_s``. Every number
explains itself on hover, with the measure's own definition.
"""

from __future__ import annotations

from aeh.observe.measures.run.wall import run_wall_s
from aeh.observe.measures.stage.overlap import cross_stage_overlap_s
from aeh.observe.measures.stage.span import stage_busy_s, stage_execution_span_s
from aeh.observe.measures.stage.task_seconds import stage_task_seconds
from aeh.observe.measures.stage.throughput import evaluation_counts, throughput_per_s
from aeh.observe.measures.utils.payloads import GroupBy, payloads
from aeh.observe.reports.common.section import (
    Column,
    Explained,
    Gap,
    How,
    Section,
    Table,
    TableCell,
    Tile,
    show,
    value_of,
)
from aeh.observe.reports.individual import explain as ex
from aeh.observe.reports.individual.data import RunData

_COLUMNS = [
    Column("Tasks", "count", ex.definition(evaluation_counts)),
    Column("Completed", "count", "Tasks with at least one completed attempt."),
    Column("Failed", "count", "Tasks whose last attempt failed and none completed."),
    Column("Attempts", "count", "Every attempt, retries included."),
    Column("Task-seconds", "s", ex.definition(stage_task_seconds)),
    Column("Span", "s", ex.definition(stage_execution_span_s)),
    Column("Busy time", "s", ex.definition(stage_busy_s)),
    Column(
        "Throughput (busy)",
        "per s",
        "Completed tasks over the stage's busy time: how fast it finished tasks while active.",
    ),
    Column(
        "Throughput (run)",
        "per s",
        "Completed tasks over the run's wall time: the stage's contribution to the run's rate.",
    ),
]


def _row(run: RunData, group: str, by: GroupBy, gaps: list[Gap]) -> list[TableCell]:
    wall = run_wall_s(run.events)
    counts = evaluation_counts(run.tasks, group, by)
    where = f"stages: {group}"
    items = payloads(run.tasks, group, by)
    done = [p for p in items if p.finish is not None]
    first = min(done, key=lambda p: p.start.t_mono or 0).start if done else None
    last = max(done, key=lambda p: p.finish.t_mono or 0 if p.finish else 0).finish if done else None
    task_s = stage_task_seconds(run.tasks, group, by)
    span = stage_execution_span_s(run.tasks, group, by)
    rate = throughput_per_s(run.tasks, group, wall, by)
    busy = stage_busy_s(run.tasks, group, by)
    rate_busy = throughput_per_s(run.tasks, group, busy, by)
    count_how = How(
        "count of the group's tasks and attempts",
        f"{counts.evaluations} tasks: {counts.completed} completed, {counts.failed} failed; "
        f"{counts.attempts} attempts",
        [ex.inp("tasks", counts.evaluations, "count", "created and terminal events")],
        ex.definition(evaluation_counts),
    )
    return [
        Explained(counts.evaluations, count_how),
        Explained(counts.completed, count_how),
        Explained(counts.failed, count_how),
        Explained(counts.attempts, count_how),
        Explained(
            value_of(task_s, f"{where} task-seconds", gaps),
            How(
                "sum over the group's attempts of (payload_finish - payload_start)",
                f"sum over {len(done)} payloads = {show(task_s.value, 's')}"
                if task_s.value is not None
                else ex.missing(task_s),
                [ex.inp("payloads", len(done), "count", ex.SRC_PAYLOAD_TIME)],
                ex.definition(stage_task_seconds),
            ),
        ),
        Explained(
            value_of(span, f"{where} span", gaps),
            How(
                "last payload_finish - first payload_start",
                f"{ex.utc(last)} - {ex.utc(first)} = {show(span.value, 's')}"
                if span.value is not None
                else ex.missing(span),
                [
                    ex.inp("first payload_start", ex.utc(first), None, "worker event"),
                    ex.inp("last payload_finish", ex.utc(last), None, "worker event"),
                ],
                ex.definition(stage_execution_span_s),
            ),
        ),
        Explained(
            value_of(busy, f"{where} busy time", gaps),
            How(
                "length of the union of the group's payload intervals",
                f"{show(busy.value, 's')}, out of a span of {show(span.value, 's')}"
                if busy.value is not None
                else ex.missing(busy),
                [ex.inp("payloads", len(done), "count", ex.SRC_PAYLOAD_TIME)],
                ex.definition(stage_busy_s),
            ),
        ),
        Explained(
            value_of(rate_busy, f"{where} throughput (busy)", gaps),
            How(
                "completed tasks / the group's busy time",
                f"{counts.completed} / {show(busy.value, 's')} = {show(rate_busy.value, 'per s')}"
                if rate_busy.value is not None
                else ex.missing(rate_busy),
                [
                    ex.inp("completed tasks", counts.completed, "count", "terminal events"),
                    ex.inp("busy time", busy.value, "s", "union of the payload intervals"),
                ],
                ex.definition(throughput_per_s),
            ),
        ),
        Explained(
            value_of(rate, f"{where} throughput (run)", gaps),
            How(
                "completed tasks / run wall time",
                f"{counts.completed} / {show(wall.value, 's')} = {show(rate.value, 'per s')}"
                if rate.value is not None
                else ex.missing(rate),
                [
                    ex.inp("completed tasks", counts.completed, "count", "terminal events"),
                    ex.inp("run wall time", wall.value, "s", "run_ended - run_started"),
                ],
                ex.definition(throughput_per_s),
            ),
        ),
    ]


def build(run: RunData) -> Section:
    """A stage table, a sub-stage table, and the run's cross-stage overlap."""
    gaps: list[Gap] = []
    stage_rows: list[list[TableCell]] = [
        [stage, *_row(run, stage, "stage", gaps)] for stage in run.stages
    ]
    order = {s: i for i, s in enumerate(run.stages)}
    subs = sorted(
        {(t.stage or "unknown", t.sub_stage) for t in run.tasks},
        key=lambda p: (order.get(p[0], len(order)), p[1]),
    )
    sub_rows: list[list[TableCell]] = [
        [stage, sub, *_row(run, sub, "sub_stage", gaps)] for stage, sub in subs
    ]
    overlap = cross_stage_overlap_s(run.tasks, "stage")
    overlap_how = How(
        "total time with payloads of 2 or more stages running at once",
        show(overlap.value, "s") if overlap.value is not None else ex.missing(overlap),
        [ex.inp("payload intervals", None, None, ex.SRC_PAYLOAD_TIME)],
        ex.definition(cross_stage_overlap_s),
    )
    return Section(
        id="stages",
        title="Stages",
        status="shown",
        summary=(
            "Task-seconds add up every task's payload time; span is first start to last finish, "
            "gaps included; busy time is the time at least one of the stage's tasks was running, "
            "gaps excluded. Task-seconds above busy time means the stage's tasks ran in parallel. "
            "Throughput is shown over the busy time (how fast while active) and over the run's "
            "wall time (its contribution to the run). Overlap is time when two or more stages ran "
            "payloads at once: 0 for S, where stages run one after another."
        ),
        tiles=[
            Tile(
                "Cross-stage overlap",
                value_of(overlap, "stages: overlap", gaps),
                "s",
                "time with payloads of 2+ stages running",
                overlap_how,
            )
        ],
        tables=[
            Table("By stage", [Column("Stage"), *_COLUMNS], stage_rows),
            Table("By sub-stage", [Column("Stage"), Column("Sub-stage"), *_COLUMNS], sub_rows),
        ],
        gaps=gaps,
    )
