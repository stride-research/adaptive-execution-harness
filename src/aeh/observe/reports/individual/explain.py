"""How the report's numbers are computed, written once and shared by the sections.

Every derived number in the report carries a ``How``: the formula in words, the same formula with
the run's values, and where each value was read. General definitions come from the measures' own
docstrings (``definition``), so the report cannot drift from the code. Nothing here is generated
by a model: it is fixed text filled in with the run's data.
"""

from __future__ import annotations

import inspect
import re
from collections.abc import Callable
from typing import Any

from aeh.observe.events.schema import Event, TaskEvent
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.reports.common.section import Cell, How, Input, show
from aeh.observe.reports.individual.data import RunData
from aeh.observe.state.task import Attempt

# Where the inputs come from, named once.
SRC_CPUS = "slurm/job.txt (AllocTRES cpu)"
SRC_GPUS = "slurm/job.txt (AllocTRES gres/gpu)"
SRC_WINDOW = "slurm/job.txt StartTime to slurm/end.txt (the job's exit)"
SRC_CGROUP = "slurm/cgroup_cpu.stat (usage_usec at the job's end)"
SRC_PAYLOAD_CPU = "payload_finish events: cpu_user_s + cpu_sys_s + cpu_children_s"
SRC_GPU_BUSY = "payload_finish of GPU tasks: gpu_busy_s (NVIDIA accounting mode)"
SRC_PAYLOAD_TIME = "payload_start and payload_finish events (worker, monotonic clock)"
SRC_PAYLOAD_MEM = "payload_finish events: mem_start_mb, mem_peak_mb, child_names, child_peaks_mb"


def definition(fn: Callable[..., Any]) -> str:
    """The ``Definition:`` paragraph of a measure's docstring, as plain text ('' if none)."""
    doc = inspect.getdoc(fn) or ""
    match = re.search(r"Definition:\s*(.*?)(?:\n\s*\n|$)", doc, re.S)
    return " ".join(match.group(1).split()).replace("``", "") if match else ""


def inp(name: str, value: Cell, unit: str | None, source: str) -> Input:
    """Shorthand for an ``Input``."""
    return Input(name=name, value=value, unit=unit, source=source)


def missing(m: Measurement) -> str:
    """The 'numbers' line of a value that was not computed."""
    return f"not computed ({m.status.value}): {m.reason}"


def utc(ev: Event | None) -> str:
    """An event's wall-clock time, to the millisecond, or ``n/a``."""
    if ev is None or ev.t_utc is None:
        return "n/a"
    return ev.t_utc.strftime("%H:%M:%S.%f")[:-3] + " UTC"


def payload_totals(run: RunData) -> tuple[int, float]:
    """How many payloads finished, and their seconds added up (on the run's clock)."""
    n, total = 0, 0.0
    for task in run.tasks:
        for attempt in task.attempts.values():
            s0 = run.at(attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START))
            s1 = run.at(attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH))
            if s0 is not None and s1 is not None:
                n, total = n + 1, total + s1 - s0
    return n, total


def _finishes(run: RunData, gpu_only: bool = False) -> int:
    count = 0
    for task in run.tasks:
        if gpu_only and (task.created is None or task.created.attrs.get("resource") != "gpu"):
            continue
        count += sum(TaskEvent.PAYLOAD_FINISH in a.aeh_lifecycle for a in task.attempts.values())
    return count


def _ratio(
    name: str, a: Measurement, a_name: str, b: Measurement, b_name: str, pct: bool = True
) -> tuple[str, str]:
    if a.value is None or b.value is None:
        return f"{a_name} / {b_name}", missing(a if a.value is None else b)
    result = show(a.value / b.value, "ratio") if pct else f"{a.value / b.value:.3f}"
    return f"{a_name} / {b_name}", f"{show(a.value, 's')} / {show(b.value, 's')} = {result}"


# ---- the cost profile's figures, explained ---------------------------------------------------
def cpu_allocated(run: RunData) -> How:
    """CPUs x allocation window."""
    a, m = run.allocation, run.cost.cpu_allocated_s
    if a is None:
        return How("CPUs x allocation window", missing(m))
    return How(
        "CPUs x allocation window",
        f"{a.cpus} x {show(a.window_s, 's')} = {show(m.value, 's')}",
        [
            inp("CPUs", a.cpus, "count", SRC_CPUS),
            inp("allocation window", a.window_s, "s", SRC_WINDOW),
        ],
        "Reserved capacity: every allocated CPU for the whole time the job held it.",
    )


def gpu_allocated(run: RunData) -> How:
    """GPUs x allocation window."""
    a, m = run.allocation, run.cost.gpu_allocated_s
    if a is None or m.value is None:
        return How("GPUs x allocation window", missing(m))
    return How(
        "GPUs x allocation window",
        f"{a.gpus} x {show(a.window_s, 's')} = {show(m.value, 's')}",
        [
            inp("GPUs", a.gpus, "count", SRC_GPUS),
            inp("allocation window", a.window_s, "s", SRC_WINDOW),
        ],
    )


def cpu_job(run: RunData) -> How:
    """The job cgroup's CPU counter."""
    m = run.cost.cpu_job_s
    return How(
        "read from the job's cgroup at its end",
        show(m.value, "s") if m.value is not None else missing(m),
        [inp("usage_usec / 1,000,000", m.value, "s", SRC_CGROUP)],
        "CPU time of every process of the job (parent, workers, Dragon, AEH), counted by Linux.",
    )


def cpu_payloads(run: RunData) -> How:
    """Sum of the payloads' CPU."""
    m = run.cost.cpu_payloads_s
    n = _finishes(run)
    return How(
        "sum over payloads of (user + system + children's CPU)",
        f"sum over {n} payloads = {show(m.value, 's')}" if m.value is not None else missing(m),
        [
            inp("payloads finished", n, "count", "payload_finish events"),
            inp("CPU of each payload", None, None, SRC_PAYLOAD_CPU),
        ],
        "CPU used inside task payloads, measured by each worker with getrusage at payload start "
        "and finish (children = processes the payload started, e.g. colabfold_batch).",
    )


def cpu_outside(run: RunData) -> How:
    """Whole job minus payloads."""
    c = run.cost
    j, p = c.cpu_job_s, c.cpu_payloads_s
    numbers = (
        f"{show(j.value, 's')} - {show(p.value, 's')} = {show(c.cpu_outside_payloads_s.value, 's')}"
        if j.value is not None and p.value is not None
        else missing(c.cpu_outside_payloads_s)
    )
    return How(
        "CPU used by the job - CPU used inside tasks",
        numbers,
        [
            inp("CPU used by the job", j.value, "s", SRC_CGROUP),
            inp("CPU used inside tasks", p.value, "s", SRC_PAYLOAD_CPU),
        ],
        "CPU spent outside task payloads: the parent (stage glue code, AsyncFlow, AEH's events), "
        "Dragon's runtime, and start-up before the first task. Not all of it is overhead.",
    )


def cpu_idle(run: RunData) -> How:
    """Allocated minus the whole job."""
    c = run.cost
    a, j = c.cpu_allocated_s, c.cpu_job_s
    numbers = (
        f"{show(a.value, 's')} - {show(j.value, 's')} = {show(c.cpu_idle_s.value, 's')}"
        if a.value is not None and j.value is not None
        else missing(c.cpu_idle_s)
    )
    return How(
        "CPU allocated - CPU used by the job",
        numbers,
        [
            inp("CPU allocated", a.value, "s", "CPUs x allocation window"),
            inp("CPU used by the job", j.value, "s", SRC_CGROUP),
        ],
    )


def cpu_utilization(run: RunData) -> How:
    """Whole job over allocated."""
    c = run.cost
    formula, numbers = _ratio(
        "cpu", c.cpu_job_s, "CPU used by the job", c.cpu_allocated_s, "CPU allocated"
    )
    return How(
        formula,
        numbers,
        [
            inp("CPU used by the job", c.cpu_job_s.value, "s", SRC_CGROUP),
            inp("CPU allocated", c.cpu_allocated_s.value, "s", "CPUs x allocation window"),
        ],
        "Share of the CPU time the job held that it actually used.",
    )


def gpu_busy(run: RunData) -> How:
    """Sum of the GPU payloads' busy seconds."""
    m = run.cost.gpu_busy_s
    n = _finishes(run, gpu_only=True)
    return How(
        "sum over GPU payloads of gpu_busy_s",
        f"sum over {n} GPU payloads = {show(m.value, 's')}" if m.value is not None else missing(m),
        [
            inp("GPU payloads finished", n, "count", "payload_finish of tasks with resource=gpu"),
            inp("gpu_busy_s of each", None, None, SRC_GPU_BUSY),
        ],
        "Seconds a kernel of a GPU task was running. Per process, NVIDIA accounting gives the time "
        "it held the GPU and the share of that time with a kernel running; busy = held x share.",
    )


def gpu_idle(run: RunData) -> How:
    """Allocated minus busy."""
    c = run.cost
    a, b = c.gpu_allocated_s, c.gpu_busy_s
    numbers = (
        f"{show(a.value, 's')} - {show(b.value, 's')} = {show(c.gpu_idle_s.value, 's')}"
        if a.value is not None and b.value is not None
        else missing(c.gpu_idle_s)
    )
    return How(
        "GPU allocated - GPU busy",
        numbers,
        [
            inp("GPU allocated", a.value, "s", "GPUs x allocation window"),
            inp("GPU busy", b.value, "s", SRC_GPU_BUSY),
        ],
        "GPU time held but not computing: before and after the GPU tasks, and while a GPU "
        "task held the GPU without running a kernel.",
    )


def gpu_utilization(run: RunData) -> How:
    """Busy over allocated."""
    c = run.cost
    formula, numbers = _ratio("gpu", c.gpu_busy_s, "GPU busy", c.gpu_allocated_s, "GPU allocated")
    return How(
        formula,
        numbers,
        [
            inp("GPU busy", c.gpu_busy_s.value, "s", SRC_GPU_BUSY),
            inp("GPU allocated", c.gpu_allocated_s.value, "s", "GPUs x allocation window"),
        ],
        "Share of the GPU time the job held that a GPU task spent computing.",
    )


def average_concurrency(run: RunData) -> How:
    """Task-seconds over the allocation window."""
    m = run.cost.average_concurrency
    n, task_s = payload_totals(run)
    window = run.allocation.window_s if run.allocation else None
    numbers = (
        f"{show(task_s, 's')} / {show(window, 's')} = {show(m.value, 'tasks')}"
        if m.value is not None and window
        else missing(m)
    )
    return How(
        "sum of payload seconds / allocation window",
        numbers,
        [
            inp("payload seconds, summed", task_s, "s", f"{n} payloads: {SRC_PAYLOAD_TIME}"),
            inp("allocation window", window, "s", SRC_WINDOW),
        ],
        "How many task payloads were running at once, on average, over the time the job held "
        "its allocation (start-up and clean-up included).",
    )


def share(
    part_name: str,
    part: float | None,
    whole_name: str,
    whole: float | None,
    part_src: str = "",
    whole_src: str = "",
) -> How:
    """A part as a percentage of a whole."""
    if part is None or not whole:
        return How(f"{part_name} / {whole_name}", "not computed: an input is missing")
    return How(
        f"{part_name} / {whole_name}",
        f"{show(part, 's')} / {show(whole, 's')} = {show(100 * part / whole, '%')}",
        [inp(part_name, part, "s", part_src), inp(whole_name, whole, "s", whole_src)],
    )


# ---- attempt phases: which two events each one subtracts --------------------------------------
# phase -> (later event, earlier event); the measures' docstrings give the definitions.
PHASE_EVENTS: dict[str, tuple[TaskEvent, TaskEvent]] = {
    "Pre-start delay": (TaskEvent.BACKEND_STARTED, TaskEvent.SUBMITTED),
    "Launch delay": (TaskEvent.PAYLOAD_START, TaskEvent.BACKEND_STARTED),
    "Ready wait": (TaskEvent.ADMITTED, TaskEvent.READY),
    "Dispatch delay": (TaskEvent.SUBMITTED, TaskEvent.ADMITTED),
    "Payload": (TaskEvent.PAYLOAD_FINISH, TaskEvent.PAYLOAD_START),
    "Finish to terminal": (TaskEvent.TERMINAL, TaskEvent.PAYLOAD_FINISH),
    "Result return": (TaskEvent.RESULT_AVAILABLE, TaskEvent.PAYLOAD_FINISH),
    "Submitted to terminal": (TaskEvent.TERMINAL, TaskEvent.SUBMITTED),
    "Submitted to result": (TaskEvent.RESULT_AVAILABLE, TaskEvent.SUBMITTED),
}


def _event(attempt: Attempt, kind: TaskEvent) -> tuple[Event | None, str]:
    """An attempt's event and who wrote it: AEH's record first, then AsyncFlow's."""
    if kind in attempt.aeh_lifecycle:
        ev = attempt.aeh_lifecycle[kind]
        return ev, f"{ev.source.value} event"
    if kind in attempt.af_lifecycle:
        return attempt.af_lifecycle[kind], "AsyncFlow event"
    return None, "not recorded"


def phase(name: str, attempt: Attempt, m: Measurement, fn: Callable[..., Any]) -> How:
    """An attempt phase: the later event minus the earlier one."""
    later, earlier = PHASE_EVENTS[name]
    ev1, src1 = _event(attempt, later)
    ev0, src0 = _event(attempt, earlier)
    formula = f"{later.value} - {earlier.value}"
    if m.status is Status.MEASURED or m.value is not None:
        clock = "monotonic clock" if m.basis == "monotonic" else "wall clock"
        numbers = f"{utc(ev1)} - {utc(ev0)} = {show(m.value, 's')} (on the {clock})"
    else:
        numbers = missing(m)
    return How(
        formula,
        numbers,
        [inp(later.value, utc(ev1), None, src1), inp(earlier.value, utc(ev0), None, src0)],
        definition(fn),
    )
