"""Cost by stage: CPU and GPU each stage used, its share of the run, and how hard its tasks worked.

Sources: ``payload_finish`` of every attempt (``cpu_user_s`` + ``cpu_sys_s`` + ``cpu_children_s``,
``gpu_busy_s``) and payload start-to-finish times. The allocation belongs to the run, not to a
stage (stages overlap in A), so there is no per-stage utilization of the allocation; instead
"CPU cores per task" is CPU used over task-seconds: how many cores the stage's tasks kept busy
while running (the measurement spec's ``mean_cpu_units_used``). Every number explains itself.
"""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.reports.common.section import (
    Column,
    Explained,
    Figure,
    How,
    Section,
    Table,
    TableCell,
)
from aeh.observe.reports.individual import explain as ex
from aeh.observe.reports.individual.data import RunData

_CPU = ("cpu_user_s", "cpu_sys_s", "cpu_children_s")


def build(run: RunData) -> Section:
    """One row per stage, in pipeline order, and a bar chart of CPU-seconds by stage."""
    cpu: dict[str, float] = {}
    gpu: dict[str, float] = {}
    task_s: dict[str, float] = {}
    tasks: dict[str, int] = {}
    payloads: dict[str, int] = {}
    cold: dict[str, int] = {}  # payloads that were the first in their process (paid the imports)
    for task in run.tasks:
        stage = task.stage or "unknown"
        tasks[stage] = tasks.get(stage, 0) + 1
        for attempt in task.attempts.values():
            start = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START)
            finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
            if finish is None:
                continue
            payloads[stage] = payloads.get(stage, 0) + 1
            if start is not None and start.attrs.get("process_payload_index") == 1:
                cold[stage] = cold.get(stage, 0) + 1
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
    rows: list[list[TableCell]] = []
    for stage in run.stages:
        n, used, ts = payloads.get(stage, 0), cpu.get(stage, 0.0), task_s.get(stage)
        cores = used / ts if ts else None
        rows.append(
            [
                stage,
                Explained(
                    tasks.get(stage, 0),
                    How(
                        "count of the stage's tasks",
                        f"{tasks.get(stage, 0)} tasks",
                        [ex.inp("tasks", tasks.get(stage, 0), "count", "created events")],
                    ),
                ),
                Explained(
                    round(used, 3),
                    How(
                        "sum over the stage's payloads of (user + system + children's CPU)",
                        f"sum over {n} payloads ({cold.get(stage, 0)} cold, "
                        f"{n - cold.get(stage, 0)} warm) = {used:,.1f} s",
                        [ex.inp("payloads", n, "count", ex.SRC_PAYLOAD_CPU)],
                        "Cold: the first payload in its worker process, which paid the module "
                        "imports. Warm: a later one in a reused worker (Dragon's Batch backend), "
                        "which did not, so the same work shows less CPU. Older runs without the "
                        "worker payload index count every payload as warm.",
                    ),
                ),
                Explained(
                    100 * used / cpu_total if cpu_total else None,
                    ex.share(
                        f"{stage} CPU",
                        used,
                        "all tasks' CPU",
                        cpu_total,
                        ex.SRC_PAYLOAD_CPU,
                        ex.SRC_PAYLOAD_CPU,
                    ),
                ),
                Explained(
                    round(gpu[stage], 3) if stage in gpu else None,
                    How(
                        "sum over the stage's GPU payloads of gpu_busy_s",
                        f"{gpu[stage]:,.1f} s" if stage in gpu else "no GPU task in this stage",
                        [ex.inp("GPU busy", gpu.get(stage), "s", ex.SRC_GPU_BUSY)],
                    ),
                ),
                Explained(
                    100 * gpu[stage] / gpu_total if stage in gpu and gpu_total else None,
                    ex.share(
                        f"{stage} GPU busy",
                        gpu.get(stage),
                        "all GPU busy",
                        gpu_total,
                        ex.SRC_GPU_BUSY,
                        ex.SRC_GPU_BUSY,
                    )
                    if stage in gpu
                    else How("stage GPU busy / all GPU busy", "no GPU task in this stage"),
                ),
                Explained(
                    round(ts, 3) if ts is not None else None,
                    How(
                        "sum over the stage's payloads of (payload_finish - payload_start)",
                        f"sum over {n} payloads = {ts:,.2f} s"
                        if ts is not None
                        else "not on the run clock",
                        [ex.inp("payloads", n, "count", ex.SRC_PAYLOAD_TIME)],
                    ),
                ),
                Explained(
                    cores,
                    How(
                        "CPU used / task-seconds",
                        f"{used:,.1f} s / {ts:,.2f} s = {cores:.2f} cores"
                        if cores is not None
                        else "no task-seconds",
                        [
                            ex.inp("CPU used", round(used, 3), "s", ex.SRC_PAYLOAD_CPU),
                            ex.inp("task-seconds", ts, "s", ex.SRC_PAYLOAD_TIME),
                        ],
                        "Average number of cores the stage's tasks kept busy while running.",
                    ),
                ),
            ]
        )
    table = Table(
        "Cost by stage",
        [
            Column("Stage"),
            Column("Tasks", "count"),
            Column("CPU used", "s", "CPU seconds used inside the stage's payloads."),
            Column("Share of CPU", "%", "The stage's CPU over all tasks' CPU."),
            Column("GPU busy", "s", "Seconds a kernel of the stage's GPU tasks ran."),
            Column("Share of GPU", "%", "The stage's GPU busy over all GPU busy."),
            Column("Task-seconds", "s", "Payload seconds of the stage's tasks, added up."),
            Column("CPU cores per task", "cores", "CPU used over task-seconds."),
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
