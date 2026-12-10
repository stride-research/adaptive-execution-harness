"""Cost: what the run held, used and left idle, one to one with the allocation (T25).

Source: ``cost_profile`` (Slurm capture plus events). No charging policy: one allocated
CPU-second costs one CPU-second. CPU and GPU are never added together.
"""

from __future__ import annotations

from aeh.observe.report.data import RunData
from aeh.observe.report.section import Column, Figure, Gap, Section, Table, show, value_of

# (field on CostProfile, label, unit, meaning)
_ROWS = [
    ("cpu_allocated_s", "CPU allocated", "s", "CPUs x allocation window"),
    ("cpu_payloads_s", "CPU used in tasks", "s", "user + system + children, summed over payloads"),
    ("cpu_job_s", "CPU used by the job", "s", "every process of the job (its cgroup)"),
    (
        "cpu_outside_payloads_s",
        "CPU outside tasks",
        "s",
        "parent, AsyncFlow, Dragon, AEH, start-up",
    ),
    ("cpu_idle_s", "CPU idle", "s", "allocated minus used by the job"),
    ("cpu_utilization", "CPU utilization", "ratio", "used by the job over allocated"),
    ("gpu_allocated_s", "GPU allocated", "s", "GPUs x allocation window"),
    ("gpu_busy_s", "GPU busy", "s", "a kernel of a GPU task was running (accounting mode)"),
    ("gpu_idle_s", "GPU idle", "s", "allocated minus busy"),
    ("gpu_utilization", "GPU utilization", "ratio", "busy over allocated"),
]


def build(run: RunData) -> Section:
    """The cost profile as a table, and one split bar each for CPU and GPU time."""
    gaps: list[Gap] = []
    c = run.cost
    values = {f: value_of(getattr(c, f), f"cost: {f}", gaps) for f, _, _, _ in _ROWS}
    table = Table(
        "Cost profile",
        [Column("Figure"), Column("Value"), Column("Status"), Column("Meaning")],
        [  # mixed units in one column, so values are formatted here; numbers: cost_profile.json
            [label, show(values[f], unit), getattr(c, f).status.value, meaning]
            for f, label, unit, meaning in _ROWS
        ],
    )
    figures = []
    if values["cpu_allocated_s"] is not None and values["cpu_payloads_s"] is not None:
        segments = [{"name": "used in tasks", "value": values["cpu_payloads_s"], "slot": 1}]
        if values["cpu_outside_payloads_s"] is not None and values["cpu_idle_s"] is not None:
            segments += [
                {
                    "name": "used outside tasks",
                    "value": values["cpu_outside_payloads_s"],
                    "slot": 2,
                },
                {"name": "idle", "value": values["cpu_idle_s"], "slot": 0},
            ]
        figures.append(
            Figure(
                "split",
                "CPU time: allocated, split by use",
                {"segments": segments, "total": values["cpu_allocated_s"], "unit": "CPU-s"},
                "The bar is the whole allocation; each part is a share of it.",
            )
        )
    if values["gpu_allocated_s"] is not None and values["gpu_busy_s"] is not None:
        idle = values["gpu_idle_s"]
        figures.append(
            Figure(
                "split",
                "GPU time: allocated, split by use",
                {
                    "segments": [{"name": "busy", "value": values["gpu_busy_s"], "slot": 1}]
                    + ([{"name": "idle", "value": idle, "slot": 0}] if idle is not None else []),
                    "total": values["gpu_allocated_s"],
                    "unit": "GPU-s",
                },
                "Busy means a GPU task's kernel was running; idle includes time a task held the "
                "GPU without computing.",
            )
        )
    return Section(
        id="cost",
        title="Cost",
        status="shown",
        summary=(
            "What the run held (the Slurm allocation), what it used, and what sat idle. CPU and "
            "GPU are kept apart; one allocated second costs one second (no charging policy)."
        ),
        tables=[table],
        figures=figures,
        gaps=gaps,
    )
