"""GPU per task: how long each GPU task held the GPU, and how long it computed on it.

Source: ``payload_finish`` of tasks declared ``resource="gpu"`` (``gpu_held_s``, ``gpu_busy_s``,
``gpu_util_pct``), read from NVIDIA accounting mode by the worker. Busy is part of held.
"""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.report.data import RunData
from aeh.observe.report.section import Cell, Column, Figure, Gap, Section, Table, not_drawn

_TITLE = "Held against busy, per GPU task"


def build(run: RunData) -> Section:
    """One row and one bar pair per GPU attempt."""
    gaps: list[Gap] = []
    rows: list[list[Cell]] = []
    for task in sorted(run.tasks, key=lambda t: str(t.id)):
        created = task.created
        if created is None or created.attrs.get("resource") != "gpu":
            continue
        for k, attempt in sorted(task.attempts.items()):
            finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
            label = str(task.id).removeprefix("t-") + (f" (attempt {k})" if k > 1 else "")
            a = finish.attrs if finish is not None else {}
            held, busy, util = a.get("gpu_held_s"), a.get("gpu_busy_s"), a.get("gpu_util_pct")
            if busy is None:
                reason = str(a.get("gpu_error") or "no payload_finish or no GPU reading")
                gaps.append(Gap(f"gpu: {label}", "not_collected", reason))
            rows.append([label, _num(held), _num(busy), _num(util)])
    table = Table(
        "GPU tasks",
        [Column("Task"), Column("Held", "s"), Column("Busy", "s"), Column("Busy share", "%")],
        rows,
    )
    figure = Figure(
        "overlay",
        _TITLE,
        {
            "labels": [str(r[0]) for r in rows],
            "back": {"name": "held", "values": [r[1] for r in rows]},
            "front": {"name": "busy", "values": [r[2] for r in rows]},
            "unit": "s",
        },
        "The light bar is how long the task held the GPU; the solid bar inside it is how long a "
        "kernel actually ran.",
    )
    if not rows:  # same table (empty) and chart (not drawn) as any other run
        figure = not_drawn("overlay", _TITLE, 'no task in this run was declared resource="gpu"')
    return Section(
        id="gpu",
        title="GPU per task",
        status="shown" if rows else "not_applicable",
        summary=(
            "Held is how long the task's processes held a GPU; busy is how long one of their "
            "kernels ran. The gap between the two is GPU time reserved but not computing (for "
            "ColabFold, mostly the MSA step on the CPU). Accurate for GPU processes living about "
            "20 s or more."
        ),
        tables=[table],
        figures=[figure],
        gaps=gaps,
    )


def _num(value: object) -> float | None:
    return float(value) if isinstance(value, int | float) else None
