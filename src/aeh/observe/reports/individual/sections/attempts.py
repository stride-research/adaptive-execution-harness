"""Attempts: the time from submitting each attempt to its end, split into phases (T20 measures).

Every configuration has the same nine columns. Pre-start delay (submitted to the backend starting
it), launch delay (backend start to the payload starting), payload, finish to terminal (payload
finish to the Handle recording the end) and submitted to terminal exist everywhere; ready wait and
dispatch delay (admission) and result return and submitted to result (``result_available``;
the measurement spec's "end to end") need the
Coordinator (H, D, G) and read n/a in S and A. Each cell explains itself: the two events
subtracted, their times, and the measure's definition. "Every attempt" also has the memory its
process tree held while the payload ran (peak and added), from ``payload_finish``.
"""

from __future__ import annotations

from collections.abc import Callable
from statistics import fmean, median, quantiles, stdev
from typing import Any

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.attempt.admission import dispatch_delay_s, ready_wait_s
from aeh.observe.measures.attempt.backend import launch_delay_s, pre_start_delay_s
from aeh.observe.measures.attempt.memory import payload_memory_added_mb, payload_memory_peak_mb
from aeh.observe.measures.attempt.payload import payload_wall_s
from aeh.observe.measures.attempt.result import (
    attempt_e2e_s,
    payload_to_terminal_s,
    result_return_delay_s,
    time_to_terminal_s,
)
from aeh.observe.measures.status import Measurement
from aeh.observe.reports.common.section import (
    Column,
    Explained,
    Figure,
    Gap,
    How,
    Section,
    Table,
    TableCell,
    show,
    value_of,
)
from aeh.observe.reports.individual import explain as ex
from aeh.observe.reports.individual.data import RunData
from aeh.observe.state.task import Attempt

# The lifecycle diagram, the same in every report: each event with who records it, and each
# measured interval between two events. "coordinator" marks what exists only in H, D and G.
LIFECYCLE: dict[str, Any] = {
    "events": [
        {"name": "created", "source": "handle"},
        {"name": "ready", "source": "asyncflow"},
        {"name": "admitted", "source": "coordinator"},
        {"name": "submitted", "source": "asyncflow"},
        {"name": "backend_started", "source": "asyncflow"},
        {"name": "payload_start", "source": "worker"},
        {"name": "payload_finish", "source": "worker"},
        {"name": "result_available", "source": "coordinator"},
        {"name": "terminal", "source": "handle"},
    ],
    "intervals": [  # label, from event, to event, row, kind
        {"label": "dependencies", "from": "created", "to": "ready", "row": 0, "kind": "unmeasured"},
        {"label": "Ready wait", "from": "ready", "to": "admitted", "row": 0, "kind": "coordinator"},
        {
            "label": "Dispatch delay",
            "from": "admitted",
            "to": "submitted",
            "row": 0,
            "kind": "coordinator",
        },
        {
            "label": "Pre-start delay",
            "from": "submitted",
            "to": "backend_started",
            "row": 0,
            "kind": "all",
        },
        {
            "label": "Launch delay",
            "from": "backend_started",
            "to": "payload_start",
            "row": 0,
            "kind": "all",
        },
        {
            "label": "Payload",
            "from": "payload_start",
            "to": "payload_finish",
            "row": 0,
            "kind": "all",
        },
        {
            "label": "Result return",
            "from": "payload_finish",
            "to": "result_available",
            "row": 0,
            "kind": "coordinator",
        },
        {
            "label": "Finish to terminal",
            "from": "payload_finish",
            "to": "terminal",
            "row": 1,
            "kind": "all",
        },
        {
            "label": "Submitted to terminal",
            "from": "submitted",
            "to": "terminal",
            "row": 2,
            "kind": "all",
        },
        {
            "label": "Submitted to result",
            "from": "submitted",
            "to": "result_available",
            "row": 3,
            "kind": "coordinator",
        },
    ],
    "sources": {
        "handle": "AEH Handle (parent process)",
        "asyncflow": "AsyncFlow (parent process)",
        "coordinator": "AEH Coordinator (parent process; H, D, G only)",
        "worker": "AEH worker (the task's process)",
    },
}


def build(run: RunData) -> Section:
    """The lifecycle diagram, one row per attempt with every phase, and a row per phase."""
    cfg = run.config
    # (column, the measure, how to call it): the measure's docstring gives the definition.
    # In the order they happen (see LIFECYCLE), then the two totals.
    measures: list[tuple[str, Callable[..., Any], Callable[[Attempt], Measurement]]] = [
        ("Ready wait", ready_wait_s, lambda a: ready_wait_s(a, cfg)),
        ("Dispatch delay", dispatch_delay_s, lambda a: dispatch_delay_s(a, cfg)),
        ("Pre-start delay", pre_start_delay_s, pre_start_delay_s),
        ("Launch delay", launch_delay_s, launch_delay_s),
        ("Payload", payload_wall_s, payload_wall_s),
        ("Result return", result_return_delay_s, lambda a: result_return_delay_s(a, cfg)),
        ("Finish to terminal", payload_to_terminal_s, payload_to_terminal_s),
        ("Submitted to terminal", time_to_terminal_s, time_to_terminal_s),
        ("Submitted to result", attempt_e2e_s, lambda a: attempt_e2e_s(a, cfg)),
    ]
    gaps: list[Gap] = []
    order = {s: i for i, s in enumerate(run.stages)}
    rows: list[list[TableCell]] = []
    values: list[list[float | None]] = [[] for _ in measures]
    subs: list[str] = []  # each attempt's sub-stage, in the same order as values
    for task in sorted(run.tasks, key=lambda t: (order.get(t.stage or "", 99), str(t.id))):
        for k, attempt in sorted(task.attempts.items()):
            label = str(task.id).removeprefix("t-") + (f" (attempt {k})" if k > 1 else "")
            cells: list[TableCell] = []
            for i, (name, fn, call) in enumerate(measures):
                m = call(attempt)
                v = value_of(m, f"attempts: {name}", gaps)
                values[i].append(v)
                cells.append(Explained(v, ex.phase(name, attempt, m, fn)))
            subs.append(task.sub_stage)
            outcome = attempt.outcome.value if attempt.outcome else "unfinished"
            start = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START)
            index = start.attrs.get("process_payload_index") if start is not None else None
            rows.append([label, task.stage, outcome, _worker_cell(index), *cells])
            rows[-1] += _memory_cells(attempt, gaps)
    columns = [Column("Attempt"), Column("Stage"), Column("Outcome"), _WORKER_COLUMN]
    columns += [Column(name, "s", ex.definition(fn)) for name, fn, _ in measures]
    columns += [
        Column("Memory peak", "count", ex.definition(payload_memory_peak_mb) + " In MB."),
        Column("Memory added", "count", ex.definition(payload_memory_added_mb) + " In MB."),
    ]
    stats = [
        [name, *_stats(vals, fn)] for (name, fn, _), vals in zip(measures, values, strict=True)
    ]
    order_subs = sorted(set(subs), key=lambda x: (order.get(_stage_of(run, x), 99), x))
    by_sub: list[list[TableCell]] = []
    for sub in order_subs:
        for (name, fn, _), vals in zip(measures, values, strict=True):
            mine = [v for v, owner in zip(vals, subs, strict=True) if owner == sub]
            if any(v is not None for v in mine):  # phases this configuration records
                by_sub.append([sub, name, *_stats(mine, fn)])
    return Section(
        id="attempts",
        title="Attempts",
        status="shown",
        summary=(
            "Where each attempt's time went, from AsyncFlow submitting it to its end. The columns "
            "are the same in every configuration. Ready wait, dispatch delay, result return and "
            "submitted to result (the spec's end to end) need the Coordinator (H, D, G), so in S "
            "and A they read n/a; finish to terminal and submitted to terminal are their versions "
            "in every configuration. Hover a cell for the two events subtracted and their times."
        ),
        figures=[
            Figure(
                "lifecycle",
                "Lifecycle of an attempt",
                LIFECYCLE,
                "Each tick is an event, coloured by who records it; each bracket is a column of "
                "the tables below (the later event minus the earlier one). Dashed: needs the "
                "Coordinator, so n/a in S and A. 'dependencies' (created to ready) is not "
                "measured.",
            )
        ],
        tables=[
            Table(
                "Summary per phase",
                _STAT_COLUMNS,
                stats,
            ),
            Table(
                "Summary per phase, by sub-stage",
                [Column("Sub-stage"), *_STAT_COLUMNS],
                by_sub,
            ),
            Table("Every attempt", columns, rows),
        ],
        gaps=_dedupe(gaps),  # one line per phase and reason, with how many attempts
    )


_WORKER_COLUMN = Column(
    "Worker",
    definition=(
        "Cold: the first payload its worker process ran, so it paid the module imports. Warm "
        "(n): the n-th payload of a reused worker (Dragon's Batch backend), which did not, so the "
        "same work shows less CPU. n/a: the run predates this record."
    ),
)


def _memory_cells(attempt: Attempt, gaps: list[Gap]) -> list[TableCell]:
    """The attempt's memory peak and memory added, each with its children in the hover."""
    finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
    a = finish.attrs if finish is not None else {}
    names, peaks = a.get("child_names"), a.get("child_peaks_mb")
    children = (
        ", ".join(f"{n} {_mb(p)} MB" for n, p in zip(names, peaks, strict=True))
        if isinstance(names, list) and isinstance(peaks, list) and names
        else "none seen"
    )
    peak_m, added_m = payload_memory_peak_mb(attempt), payload_memory_added_mb(attempt)
    peak = value_of(peak_m, "attempts: memory peak", gaps)
    added = value_of(added_m, "attempts: memory added", gaps)
    raw = a.get("mem_start_mb")
    start = float(raw) if isinstance(raw, int | float) else None
    first = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START)
    index = first.attrs.get("process_payload_index") if first is not None else None
    worker = (
        "; cold (its worker's first payload): includes the modules it imported, which stay with "
        "the worker"
        if index == 1
        else f"; warm (payload {index} of its worker): imports already paid"
        if isinstance(index, int)
        else ""
    )
    source = [ex.inp("payload_finish", peak, "count", ex.SRC_PAYLOAD_MEM)]
    return [
        Explained(
            peak,
            How(
                "read from payload_finish (mem_peak_mb)",
                f"{_mb(peak)} MB; child processes (own peaks): {children}"
                if peak is not None
                else (peak_m.reason or ""),
                source,
                ex.definition(payload_memory_peak_mb),
            ),
        ),
        Explained(
            added,
            How(
                "mem_peak_mb - mem_start_mb",
                f"{_mb(peak)} MB - {_mb(start)} MB = {_mb(added)} MB{worker}"
                if added is not None
                else (added_m.reason or ""),
                source,
                ex.definition(payload_memory_added_mb),
            ),
        ),
    ]


def _mb(value: object) -> str:
    """Megabytes for a hover: ``13,688``; ``?`` when unknown."""
    return f"{value:,.0f}" if isinstance(value, int | float) else "?"


def _worker_cell(index: object) -> TableCell:
    """``cold`` for a process's first payload, ``warm (n)`` for its n-th, None if unknown."""
    if not isinstance(index, int):
        return None
    return "cold" if index == 1 else f"warm ({index})"


def _dedupe(gaps: list[Gap]) -> list[Gap]:
    seen: dict[tuple[str, str, str], int] = {}
    for g in gaps:
        key = (g.where, g.status, g.reason)
        seen[key] = seen.get(key, 0) + 1
    return [
        Gap(where=f"{w} ({n} attempts)" if n > 1 else w, status=s, reason=r)
        for (w, s, r), n in seen.items()
    ]


_STAT_COLUMNS = [
    Column("Phase"),
    Column("Measured", "count", "Attempts with a measured value for this phase."),
    Column("Min", "s"),
    Column("Median", "s"),
    Column("Mean", "s"),
    Column("Std", "s", "Sample standard deviation: how spread out the values are."),
    Column("P90", "s", "90th percentile: 90 % of the attempts took at most this."),
    Column("Max", "s"),
]


def _stats(values: list[float | None], fn: Callable[..., Any]) -> list[TableCell]:
    """Count, min, median, mean, std, 90th percentile and max of one phase, each explained."""
    vals = [v for v in values if v is not None]
    n = len(vals)

    def stat(label: str, value: float | None, how: str) -> Explained:
        numbers = (
            f"{label} of {n} values = {show(value, 's')}"
            if value is not None
            else (f"needs more values (has {n})")
        )
        return Explained(value, How(how, numbers))

    return [
        Explained(
            n,
            How(
                "attempts with a measured value",
                f"{n} of {len(values)} attempts",
                definition=ex.definition(fn),
            ),
        ),
        stat("min", min(vals) if vals else None, "smallest of the measured attempts"),
        stat("median", median(vals) if vals else None, "middle value of the measured attempts"),
        stat("mean", fmean(vals) if vals else None, "sum of the values / their count"),
        stat(
            "std",
            stdev(vals) if n >= 2 else None,
            "sample standard deviation: spread around the mean (needs 2 values)",
        ),
        stat(
            "90th percentile",
            quantiles(vals, n=10, method="inclusive")[8] if n >= 2 else None,
            "value below which 90 % of the measured attempts fall (needs 2 values)",
        ),
        stat("max", max(vals) if vals else None, "largest of the measured attempts"),
    ]


def _stage_of(run: RunData, sub_stage: str) -> str:
    """The stage a sub-stage belongs to, for ordering."""
    return next((t.stage or "" for t in run.tasks if t.sub_stage == sub_stage), "")
