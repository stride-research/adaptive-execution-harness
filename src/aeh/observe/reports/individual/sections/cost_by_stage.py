"""Cost by stage: CPU and GPU each stage used, its share of the run, and how hard its tasks worked.

Sources: ``payload_finish`` of every attempt (``cpu_user_s`` + ``cpu_sys_s`` + ``cpu_children_s``,
``gpu_busy_s``) and payload start-to-finish times. The allocation belongs to the run, not to a
stage (stages overlap in A), so there is no per-stage utilization of the allocation; instead
"CPU cores per task" is CPU used over task-seconds: how many cores the stage's tasks kept busy
while running (the measurement spec's ``mean_cpu_units_used``). Every number explains itself.

"Memory by stage" reads ``payload_finish``'s memory fields: per stage, its largest attempt peak
(how much one such attempt needs, which sets how many fit at once), the median memory an attempt
added, and the largest child process peak (exact, the kernel's ``VmHWM``).
"""

from __future__ import annotations

from statistics import median

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.attempt.memory import payload_memory_added_mb, payload_memory_peak_mb
from aeh.observe.measures.status import Status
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
        tables=[table, _memory_table(run)],
        figures=[figure],
        notes=[
            "CPU cores per task is unreliable for stages whose tasks last under about a second: "
            "process start-up CPU then dominates (export can read above its 8 CPUs)."
        ],
    )


def _memory_table(run: RunData) -> Table:
    """One row per stage: largest attempt peak, median added, largest child peak."""
    peaks: dict[str, list[tuple[float, str]]] = {}  # stage: (peak MB, attempt)
    added: dict[str, list[float]] = {}
    child: dict[str, tuple[float, str, str]] = {}  # stage: (peak MB, process name, attempt)
    for task in run.tasks:
        stage = task.stage or "unknown"
        for k, attempt in task.attempts.items():
            label = str(task.id).removeprefix("t-") + (f" (attempt {k})" if k > 1 else "")
            peak, more = payload_memory_peak_mb(attempt), payload_memory_added_mb(attempt)
            if peak.status is Status.MEASURED and peak.value is not None:
                peaks.setdefault(stage, []).append((float(peak.value), label))
            if more.status is Status.MEASURED and more.value is not None:
                added.setdefault(stage, []).append(float(more.value))
            finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
            a = finish.attrs if finish is not None else {}
            names, values = a.get("child_names"), a.get("child_peaks_mb")
            if isinstance(names, list) and isinstance(values, list) and values:
                first = values[0]  # largest first, as written
                if isinstance(first, int | float) and (
                    stage not in child or first > child[stage][0]
                ):
                    child[stage] = (float(first), str(names[0]), label)
    rows: list[list[TableCell]] = []
    for stage in run.stages:
        p, d, c = peaks.get(stage, []), added.get(stage, []), child.get(stage)
        best = max(p) if p else None
        rows.append(
            [
                stage,
                Explained(
                    best[0] if best else None,
                    How(
                        "largest mem_peak_mb over the stage's attempts",
                        f"{best[0]:,.0f} MB, attempt {best[1]} (of {len(p)} measured)"
                        if best
                        else "no attempt with memory (runs before 2026-12-20 have none)",
                        [ex.inp("attempts", len(p), "count", ex.SRC_PAYLOAD_MEM)],
                        ex.definition(payload_memory_peak_mb),
                    ),
                ),
                Explained(
                    round(median(d), 1) if d else None,
                    How(
                        "median of (mem_peak_mb - mem_start_mb) over the stage's attempts",
                        f"median of {len(d)} values = {median(d):,.0f} MB" if d else "no value",
                        [ex.inp("attempts", len(d), "count", ex.SRC_PAYLOAD_MEM)],
                        ex.definition(payload_memory_added_mb),
                    ),
                ),
                Explained(
                    c[0] if c else None,
                    How(
                        "largest child_peaks_mb over the stage's attempts",
                        f"{c[0]:,.0f} MB, {c[1]} in attempt {c[2]}" if c else "no child process",
                        [ex.inp("attempts", len(p), "count", ex.SRC_PAYLOAD_MEM)],
                        "A child process's own peak resident memory: the larger of its sampled "
                        "RSS and the kernel's VmHWM, so exact for a process the payload started "
                        "and saw at least once.",
                    ),
                ),
            ]
        )
    return Table(
        "Memory by stage",
        [
            Column("Stage"),
            Column(
                "Largest attempt peak",
                "count",
                "MB: the most one attempt's process tree (worker + children) held at once. How "
                "many attempts of the stage fit in the job's memory at the same time.",
            ),
            Column("Median added", "count", "MB an attempt typically added to its worker."),
            Column("Largest child peak", "count", "MB: the biggest single child process."),
        ],
        rows,
    )
