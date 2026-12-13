"""GPU per task: how long each GPU task held the GPU, and how long it computed on it.

Source: ``payload_finish`` of tasks declared ``resource="gpu"`` (``gpu_held_s``, ``gpu_busy_s``,
``gpu_util_pct``), read from NVIDIA accounting mode by the worker. Busy is part of held.
"""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.reports.common.section import (
    Column,
    Explained,
    Figure,
    Gap,
    How,
    Section,
    Table,
    TableCell,
    not_drawn,
)
from aeh.observe.reports.individual import explain as ex
from aeh.observe.reports.individual.data import RunData

_TITLE = "Held against busy, per GPU task"


def build(run: RunData) -> Section:
    """One row and one bar pair per GPU attempt."""
    gaps: list[Gap] = []
    rows: list[list[TableCell]] = []
    plain: list[tuple[str, float | None, float | None]] = []  # for the chart
    for task in sorted(run.tasks, key=lambda t: str(t.id)):
        created = task.created
        if created is None or created.attrs.get("resource") != "gpu":
            continue
        for k, attempt in sorted(task.attempts.items()):
            finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
            label = str(task.id).removeprefix("t-") + (f" (attempt {k})" if k > 1 else "")
            a = finish.attrs if finish is not None else {}
            held, busy = a.get("gpu_held_s"), a.get("gpu_busy_s")
            if busy is None:
                reason = str(a.get("gpu_error") or "no payload_finish or no GPU reading")
                gaps.append(Gap(f"gpu: {label}", "not_collected", reason))
            h, b = _num(held), _num(busy)
            src = "this task's payload_finish (worker, NVIDIA accounting mode)"
            share = 100 * b / h if h and b is not None else None
            rows.append(
                [
                    label,
                    Explained(
                        h,
                        How(
                            "read from payload_finish: gpu_held_s",
                            f"{h} s",
                            [ex.inp("gpu_held_s", h, "s", src)],
                            "How long the task's GPU processes held a GPU (sum of their "
                            "accounting records' time).",
                        ),
                    ),
                    Explained(
                        b,
                        How(
                            "read from payload_finish: gpu_busy_s",
                            f"{b} s",
                            [ex.inp("gpu_busy_s", b, "s", src)],
                            "Seconds a kernel of the task's GPU processes ran: per "
                            "process, time held x share with a kernel running.",
                        ),
                    ),
                    Explained(
                        share,
                        How(
                            "busy / held",
                            f"{b} s / {h} s = {share:.1f} %"
                            if share is not None
                            else "not computed: a reading is missing",
                            [ex.inp("busy", b, "s", src), ex.inp("held", h, "s", src)],
                        ),
                    ),
                ]
            )
            plain.append((label, h, b))
    table = Table(
        "GPU tasks",
        [
            Column("Task"),
            Column("Held", "s", "How long the task's processes held a GPU."),
            Column("Busy", "s", "How long one of their kernels ran."),
            Column("Busy share", "%", "Busy over held."),
        ],
        rows,
    )
    figure = Figure(
        "overlay",
        _TITLE,
        {
            "labels": [p[0] for p in plain],
            "back": {"name": "held", "values": [p[1] for p in plain]},
            "front": {"name": "busy", "values": [p[2] for p in plain]},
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
