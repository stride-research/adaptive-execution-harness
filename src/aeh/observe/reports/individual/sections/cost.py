"""Cost: what the run held, used and left idle, one to one with the allocation (T25).

Source: ``cost_profile`` (Slurm capture plus events). No charging policy: one allocated
CPU-second costs one CPU-second. CPU and GPU are never added together.

Memory: the allocation, the job's peak, the processes the kernel killed at the limit
(``slurm/cgroup_memory.events``), and the job's memory over time from ``memory_sample`` events
(process memory, ``/dev/shm`` and page cache, stacked), with each stage's span behind it.
"""

from __future__ import annotations

from aeh.observe.events.schema import ObservationEvent, TaskEvent
from aeh.observe.reports.common.section import (
    Column,
    Explained,
    Figure,
    Gap,
    How,
    Input,
    Section,
    Table,
    TableCell,
    not_drawn,
    show,
    value_of,
)
from aeh.observe.reports.individual import explain as ex
from aeh.observe.reports.individual.data import RunData

# The table's rows as a tree: (field on CostProfile, label, depth, parent field, meaning).
# Each row's share is of the allocation and of its parent row; children add up to their parent.
_TREE = [
    ("cpu_allocated_s", "CPU allocated", 0, None, "CPUs x allocation window"),
    ("cpu_job_s", "used by the job", 1, "cpu_allocated_s", "every process of the job (its cgroup)"),
    ("cpu_payloads_s", "inside tasks", 2, "cpu_job_s", "user + system + children of payloads"),
    (
        "cpu_outside_payloads_s",
        "outside tasks",
        2,
        "cpu_job_s",
        "parent, AsyncFlow, Dragon, AEH, start-up",
    ),
    ("cpu_idle_s", "idle", 1, "cpu_allocated_s", "allocated minus used by the job"),
    ("gpu_allocated_s", "GPU allocated", 0, None, "GPUs x allocation window"),
    ("gpu_busy_s", "busy", 1, "gpu_allocated_s", "a GPU task's kernel was running"),
    ("gpu_idle_s", "idle", 1, "gpu_allocated_s", "allocated minus busy"),
]
_INDENT = "\u2003\u2003"
_CPU_TITLE = "CPU time: allocated, split by use"
_GPU_TITLE = (
    "GPU time: allocated, split by use"  # two em spaces per level (keeps the tree visible in HTML)
)


def build(run: RunData) -> Section:
    """The cost profile as a table, and one split bar each for CPU and GPU time."""
    gaps: list[Gap] = []
    c = run.cost
    fields = [f for f, _, _, _, _ in _TREE] + ["cpu_utilization", "gpu_utilization"]
    values = {f: value_of(getattr(c, f), f"cost: {f}", gaps) for f in fields}
    hows = {
        "cpu_allocated_s": ex.cpu_allocated(run),
        "cpu_job_s": ex.cpu_job(run),
        "cpu_payloads_s": ex.cpu_payloads(run),
        "cpu_outside_payloads_s": ex.cpu_outside(run),
        "cpu_idle_s": ex.cpu_idle(run),
        "gpu_allocated_s": ex.gpu_allocated(run),
        "gpu_busy_s": ex.gpu_busy(run),
        "gpu_idle_s": ex.gpu_idle(run),
    }
    names = {f: label for f, label, _, _, _ in _TREE}
    rows: list[list[TableCell]] = []
    for f, label, depth, parent, meaning in _TREE:
        top = "cpu_allocated_s" if f.startswith("cpu") else "gpu_allocated_s"
        row: list[TableCell] = [
            _INDENT * depth + ("\u2514 " if depth else "") + label,
            Explained(value=values[f], how=hows[f]),
            Explained(
                value=_share(values[f], values[top]),
                how=ex.share(names[f], values[f], names[top], values[top]),
            ),
            Explained(
                value=_share(values[f], values[parent]),
                how=ex.share(names[f], values[f], names[parent], values[parent]),
            )
            if parent
            else "",  # a root has no parent
            getattr(c, f).status.value,
            meaning,
        ]
        rows.append(row)
    table = Table(
        "Cost profile",
        [
            Column("Figure"),
            Column(
                "Seconds", "s", "Seconds of CPU or GPU time; hover a value for its computation."
            ),
            Column(
                "Share of allocated",
                "%",
                "This row's seconds divided by the allocation's seconds (CPUs or GPUs x window). "
                "For 'used by the job' and 'busy' it is the utilization.",
            ),
            Column(
                "Share of parent",
                "%",
                "This row's seconds divided by the seconds of the row it sits under.",
            ),
            Column("Status"),
            Column("Meaning"),
        ],
        rows,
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
                _CPU_TITLE,
                {"segments": segments, "total": values["cpu_allocated_s"], "unit": "CPU-s"},
                "The bar is the whole allocation; each part is a share of it.",
            )
        )
    else:
        figures.append(not_drawn("split", _CPU_TITLE, "CPU allocation or task CPU not measured"))
    if values["gpu_allocated_s"] is not None and values["gpu_busy_s"] is not None:
        idle = values["gpu_idle_s"]
        figures.append(
            Figure(
                "split",
                _GPU_TITLE,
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
    else:
        reason = c.gpu_allocated_s.reason or c.gpu_busy_s.reason or "GPU time not measured"
        figures.append(not_drawn("split", _GPU_TITLE, reason))
    return Section(
        id="cost",
        title="Cost",
        status="shown",
        summary=(
            "What the run held (the Slurm allocation), what it used, and what sat idle, as a tree: "
            "each row's children add up to it. Share of allocated is the row over the allocation "
            "(for 'used by the job', that is the utilization); share of parent is the row over the "
            "row it sits under. CPU and GPU are kept apart; one allocated second costs one second."
        ),
        tables=[table, _memory(run, gaps)],
        figures=[*figures, memory_figure(run)],
        gaps=gaps,
    )


def _memory(run: RunData, gaps: list[Gap]) -> Table:
    """Allocated memory, the job's peak, and the peak as a share of the allocation."""
    c = run.cost
    alloc = value_of(c.memory_allocated_mb, "cost: memory_allocated_mb", gaps)
    peak = value_of(c.memory_peak_mb, "cost: memory_peak_mb", gaps)
    share = value_of(c.memory_peak_share, "cost: memory_peak_share", gaps)
    rows: list[list[TableCell]] = [
        [
            "Memory allocated",
            Explained(
                alloc,
                How(
                    "read from slurm/job.txt (AllocTRES mem)",
                    f"{show(alloc, 'count')} MB"
                    if alloc is not None
                    else (c.memory_allocated_mb.reason or ""),
                    [Input("AllocTRES mem", alloc, "count", "slurm/job.txt")],
                    "The --mem the job holds; above it, Slurm kills the job.",
                ),
            ),
            None,
            c.memory_allocated_mb.status.value,
        ],
        [
            "Peak used by the job",
            Explained(
                peak,
                How(
                    "read from slurm/cgroup_memory.peak (bytes / 2^20)",
                    f"{show(peak, 'count')} MB"
                    if peak is not None
                    else (c.memory_peak_mb.reason or ""),
                    [Input("memory.peak", peak, "count", "slurm/cgroup_memory.peak")],
                    "The most memory every process of the job held at once, page cache and "
                    "/dev/shm included (what counts against --mem). One number for the whole "
                    "job, not per task.",
                ),
            ),
            Explained(
                share,
                How(
                    "peak / allocated",
                    f"{show(peak, 'count')} / {show(alloc, 'count')} MB = {show(share, 'ratio')}"
                    if share is not None
                    else (c.memory_peak_share.reason or "not computed"),
                    definition="How close the job came to its --mem limit.",
                ),
            ),
            c.memory_peak_mb.status.value,
        ],
        _killed_row(run),
    ]
    return Table(
        "Memory",
        [
            Column("Figure"),
            Column("MB", "count", "Megabytes (2^20 bytes)."),
            Column("Share of allocated", "ratio", "Peak over allocated memory."),
            Column("Status"),
        ],
        rows,
    )


def _share(part: float | None, whole: float | None) -> float | None:
    """``part`` as a percentage of ``whole``; None if either is unknown or ``whole`` is 0."""
    return 100 * part / whole if part is not None and whole else None


def _killed_row(run: RunData) -> list[TableCell]:
    """Processes the kernel killed at the job's memory limit, from memory.events."""
    kills = run.allocation.job_oom_kills if run.allocation else None
    return [
        "Processes killed for memory",
        Explained(
            kills,
            How(
                "read from slurm/cgroup_memory.events (oom_kill)",
                f"{kills} killed" if kills is not None else "memory.events not captured",
                [Input("oom_kill", kills, "count", "slurm/cgroup_memory.events")],
                "Processes the kernel killed because the job reached its --mem limit. Any kill "
                "fails the validation: a stage may catch its process's death and go on, doing "
                "less work than asked. A count, not MB.",
            ),
        ),
        None,
        "measured" if kills is not None else "not_collected",
    ]


_MEMORY_TITLE = "Job memory over time"


def memory_figure(run: RunData) -> Figure:
    """The job's memory over time, stacked by kind, with the limit and each stage's span.

    Data for the ``memory`` recipe: ``t`` (seconds since run start), ``anon``, ``shmem`` and
    ``file`` (MB), ``limit`` (MB or None) and ``stages`` (name, slot, start, end: first payload
    start to last payload finish).
    """
    samples = [e for e in run.events if e.event_type == ObservationEvent.MEMORY_SAMPLE]
    points = [
        (at, e.attrs) for e in samples if "current_mb" in e.attrs and (at := run.at(e)) is not None
    ]
    if not points:
        errors = [str(e.attrs["error"]) for e in samples if "error" in e.attrs]
        why = errors[0] if errors else "no memory_sample events (runs before 2026-12-20 have none)"
        return not_drawn("memory", _MEMORY_TITLE, why)
    spans: dict[str, list[float]] = {}
    for task in run.tasks:
        for attempt in task.attempts.values():
            for point in (TaskEvent.PAYLOAD_START, TaskEvent.PAYLOAD_FINISH):
                at = run.at(attempt.aeh_lifecycle.get(point))
                if at is not None:
                    spans.setdefault(task.stage or "unknown", []).append(at)
    alloc = run.allocation.mem_mb if run.allocation else None
    return Figure(
        "memory",
        _MEMORY_TITLE,
        {
            "t": [round(t, 2) for t, _ in points],
            "anon": [a.get("anon_mb") for _, a in points],
            "shmem": [a.get("shmem_mb") for _, a in points],
            "file": [a.get("file_mb") for _, a in points],
            "limit": alloc,
            "stages": [
                {"name": s, "slot": i + 1, "start": min(spans[s]), "end": max(spans[s])}
                for i, s in enumerate(run.stages)
                if s in spans
            ],
        },
        "The job's memory, sampled from its cgroup every memory_poll_s: process memory, /dev/shm "
        "(Dragon's pools) and page cache, stacked to what counts against --mem (the dashed "
        "line). Shaded bands: when each stage's payloads ran. Hover for the values.",
    )
