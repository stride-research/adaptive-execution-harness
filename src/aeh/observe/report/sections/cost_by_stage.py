"""Cost by stage: CPU and GPU each stage used, its share of the run, and how hard its tasks worked.

Sources: ``payload_finish`` of every attempt (``cpu_user_s`` + ``cpu_sys_s`` + ``cpu_children_s``,
``gpu_busy_s``) and payload start-to-finish times. The allocation belongs to the run, not to a
stage (stages overlap in A), so there is no per-stage utilization of the allocation; instead
"CPU cores per task" is CPU used over task-seconds: how many cores the stage's tasks kept busy
while running (the measurement spec's ``mean_cpu_units_used``).
"""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.report.data import RunData
from aeh.observe.report.section import Cell, Column, Figure, Section, Table

_CPU = ("cpu_user_s", "cpu_sys_s", "cpu_children_s")


def build(run: RunData) -> Section:
    """One row per stage, in pipeline order, and a bar chart of CPU-seconds by stage."""
    cpu: dict[str, float] = {}
    gpu: dict[str, float] = {}
    task_s: dict[str, float] = {}
    tasks: dict[str, int] = {}
    for task in run.tasks:
        stage = task.stage or "unknown"
        tasks[stage] = tasks.get(stage, 0) + 1
        for attempt in task.attempts.values():
            start = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START)
            finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
            if finish is None:
                continue
            a = finish.attrs
            cpu[stage] = cpu.get(stage, 0.0) + sum(
                float(v) for k in _CPU if isinstance(v := a.get(k), int | float)
            )
            if isinstance(b := a.get("gpu_busy_s"), int | float):
                gpu[stage] = gpu.get(stage, 0.0) + float(b)
            s0, s1 = run.at(start), run.at(finish)
            if s0 is not None and s1 is not None:
                task_s[stage] = task_s.get(stage, 0.0) + s1 - s0
    cpu_total, gpu_total = sum(cpu.values()), sum(gpu.values())
    rows: list[list[Cell]] = []
    for stage in run.stages:
        ts = task_s.get(stage)
        rows.append(
            [
                stage,
                tasks.get(stage, 0),
                round(cpu.get(stage, 0.0), 3),
                100 * cpu.get(stage, 0.0) / cpu_total if cpu_total else None,
                round(gpu[stage], 3) if stage in gpu else None,
                100 * gpu[stage] / gpu_total if stage in gpu and gpu_total else None,
                round(ts, 3) if ts is not None else None,
                cpu.get(stage, 0.0) / ts if ts else None,
            ]
        )
    table = Table(
        "Cost by stage",
        [
            Column("Stage"),
            Column("Tasks", "count"),
            Column("CPU used", "s"),
            Column("Share of CPU", "%"),
            Column("GPU busy", "s"),
            Column("Share of GPU", "%"),
            Column("Task-seconds", "s"),
            Column("CPU cores per task", "cores"),
        ],
        rows,
    )
    figure = Figure(
        "bars",
        "CPU used by stage",
        {
            "labels": run.stages,
            "values": [round(cpu.get(s, 0.0), 3) for s in run.stages],
            "slots": [i + 1 for i in range(len(run.stages))],
            "unit": "CPU-s",
        },
        "Inside task payloads only; CPU used outside tasks is in the Cost section.",
    )
    return Section(
        id="cost_by_stage",
        title="Cost by stage",
        status="shown",
        summary=(
            "What each stage used. GPU busy is blank for stages with no GPU task. CPU cores per "
            "task is CPU used over task-seconds: 0.3 means the tasks mostly waited, 7.5 means "
            "they kept about 7.5 cores busy."
        ),
        tables=[table],
        figures=[figure],
        notes=[
            "CPU cores per task is unreliable for stages whose tasks last under about a second: "
            "process start-up CPU then dominates (export can read above its 8 CPUs)."
        ],
    )
