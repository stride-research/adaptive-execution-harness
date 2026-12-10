"""Attempts: the time from creating each attempt to its end, split into phases (T20 measures).

Every configuration: pre-start delay (created to the backend starting it), launch delay (backend
start to the payload starting), payload, finish to terminal (payload finish to the Handle
recording the end) and created to terminal. With the Coordinator (H, D, G) also ready wait and
dispatch delay (admission) and result return and end to end (``result_available``), which do not
exist in S and A (see the measures' docstrings).
"""

from __future__ import annotations

from collections.abc import Callable
from statistics import median

from aeh.observe.measures.attempt.admission import dispatch_delay_s, ready_wait_s
from aeh.observe.measures.attempt.backend import launch_delay_s, pre_start_delay_s
from aeh.observe.measures.attempt.payload import payload_wall_s
from aeh.observe.measures.attempt.result import (
    attempt_e2e_s,
    payload_to_terminal_s,
    result_return_delay_s,
    time_to_terminal_s,
)
from aeh.observe.measures.status import Measurement
from aeh.observe.report.data import RunData
from aeh.observe.report.section import Cell, Column, Gap, Section, Table, value_of
from aeh.observe.state.task import Attempt

# Configurations without the Coordinator: no admission step and no result_available event.
_NO_COORDINATOR = ("S", "A")


def build(run: RunData) -> Section:
    """One row per attempt with every phase, and a summary row per measure."""
    measures: list[tuple[str, Callable[[Attempt], Measurement]]] = [
        ("Pre-start delay", pre_start_delay_s),
        ("Launch delay", launch_delay_s),
        ("Payload", payload_wall_s),
        ("Finish to terminal", payload_to_terminal_s),
        ("Created to terminal", time_to_terminal_s),
    ]
    if run.config not in _NO_COORDINATOR:  # admission and result_available need the Coordinator
        measures += [
            ("Ready wait", lambda a: ready_wait_s(a, run.config)),
            ("Dispatch delay", lambda a: dispatch_delay_s(a, run.config)),
            ("Result return", lambda a: result_return_delay_s(a, run.config)),
            ("End to end", lambda a: attempt_e2e_s(a, run.config)),
        ]
    gaps: list[Gap] = []
    order = {s: i for i, s in enumerate(run.stages)}
    rows: list[list[Cell]] = []
    for task in sorted(run.tasks, key=lambda t: (order.get(t.stage or "", 99), str(t.id))):
        for k, attempt in sorted(task.attempts.items()):
            label = str(task.id).removeprefix("t-") + (f" (attempt {k})" if k > 1 else "")
            cells = [value_of(f(attempt), f"attempts: {name}", gaps) for name, f in measures]
            outcome = attempt.outcome.value if attempt.outcome else "unfinished"
            rows.append([label, task.stage, outcome, *cells])
    columns = [Column("Attempt"), Column("Stage"), Column("Outcome")]
    columns += [Column(name, "s") for name, _ in measures]
    stats: list[list[Cell]] = []
    for i, (name, _) in enumerate(measures):
        vals = [float(v) for r in rows if isinstance(v := r[3 + i], int | float)]
        stats.append([name, len(vals), median(vals) if vals else None, max(vals) if vals else None])
    return Section(
        id="attempts",
        title="Attempts",
        status="shown",
        summary=(
            "Where each attempt's time went, from its creation by the Handle to its end. Ready "
            "wait, dispatch delay, result return and end to end need the Coordinator, so they "
            "appear only for H, D and G; finish to terminal and created to terminal are their "
            "versions in every configuration."
        ),
        tables=[
            Table(
                "Summary per phase",
                [
                    Column("Phase"),
                    Column("Measured", "count"),
                    Column("Median", "s"),
                    Column("Max", "s"),
                ],
                stats,
            ),
            Table("Every attempt", columns, rows),
        ],
        gaps=_dedupe(gaps),  # one line per phase and reason, with how many attempts
    )


def _dedupe(gaps: list[Gap]) -> list[Gap]:
    seen: dict[tuple[str, str, str], int] = {}
    for g in gaps:
        key = (g.where, g.status, g.reason)
        seen[key] = seen.get(key, 0) + 1
    return [
        Gap(where=f"{w} ({n} attempts)" if n > 1 else w, status=s, reason=r)
        for (w, s, r), n in seen.items()
    ]
