"""Concurrency: how many task payloads were running at each moment of the run.

Source: payload start and finish of every attempt, on the run's monotonic clock. The average is
task-seconds over the allocation window (T25); the step chart shows how that average comes about.
"""

from __future__ import annotations

from aeh.observe.events.schema import RunEvent, TaskEvent
from aeh.observe.reports.common.section import Figure, Gap, How, Section, Tile, not_drawn, value_of
from aeh.observe.reports.individual import explain as ex
from aeh.observe.reports.individual.data import RunData


def build(run: RunData) -> Section:
    """A step chart of running payloads over time, the peak, and the time with none running."""
    if run.t0 is None:
        return Section(
            id="concurrency",
            title="Concurrency",
            status="not_applicable",
            summary="No run_started event on a monotonic clock, so there is no time axis.",
            tiles=[
                Tile("Peak", None, "count", "payloads running at the same moment"),
                Tile("Average", None, "tasks", "task-seconds over the allocation window"),
                Tile("No task running", None, "s", "between run start and end"),
            ],
            figures=[not_drawn("step", "Payloads running", "no time origin for this run")],
        )
    gaps: list[Gap] = []
    edges: list[tuple[float, int]] = []
    for task in run.tasks:
        for attempt in task.attempts.values():
            s0 = run.at(attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START))
            s1 = run.at(attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH))
            if s0 is not None and s1 is not None:
                edges += [(s0, +1), (s1, -1)]
    edges.sort(key=lambda e: (e[0], e[1]))  # a finish before a start at the same instant
    ended = [e for e in run.events if e.event_type is RunEvent.RUN_ENDED]
    end = run.at(ended[0]) if ended else (edges[-1][0] if edges else 0.0)
    t, n, now, idle, last = [0.0], [0], 0, 0.0, 0.0
    for when, step in edges:
        if now == 0:
            idle += when - last
        now += step
        t.append(when)
        n.append(now)
        last = when
    if end is not None and end > last:
        idle += end - last if now == 0 else 0.0
        t.append(end)
        n.append(now)
    peak = max(n)
    at = t[n.index(peak)]
    stretches = sum(1 for i in range(1, len(n)) if n[i] == 0 and n[i - 1] > 0)
    tiles = [
        Tile(
            "Peak",
            peak,
            "count",
            "payloads running at the same moment",
            How(
                "highest count of payloads running at the same moment",
                f"{peak} payloads, first reached {at:.1f} s after the run started",
                [ex.inp("payload starts and finishes", len(edges), "count", ex.SRC_PAYLOAD_TIME)],
                "Each payload start adds 1 and each finish subtracts 1; a finish counts before a "
                "start at the same instant.",
            ),
        ),
        Tile(
            "Average",
            value_of(run.cost.average_concurrency, "concurrency: average", gaps),
            "tasks",
            "task-seconds over the allocation window",
            ex.average_concurrency(run),
        ),
        Tile(
            "No task running",
            idle,
            "s",
            "between run start and end",
            How(
                "sum of the stretches with 0 payloads running, from run start to run end",
                f"{idle:.1f} s over the run's {end:.1f} s" if end is not None else f"{idle:.1f} s",
                [ex.inp("stretches back to 0", stretches, "count", ex.SRC_PAYLOAD_TIME)],
                "Time no task payload ran: setup, the parent's own work between stages, launch "
                "gaps, and wrap-up.",
            ),
        ),
    ]
    return Section(
        id="concurrency",
        title="Concurrency",
        status="shown",
        summary=(
            "How many task payloads were running at each moment. A stage waiting on the previous "
            "one is not at 0, because the previous stage's tasks are running. Stretches at 0 are "
            "time when no task payload ran at all: setup before the first task, the parent's own "
            "work between stages (building the next stage's inputs, selecting candidates, "
            "collecting results), the launch gap between a task's creation and its payload start, "
            "and wrap-up after the last task."
        ),
        tiles=tiles,
        figures=[
            Figure(
                "step",
                "Payloads running",
                {"t": t, "n": n, "unit": "payloads"},
                "Each step up is a payload starting, each step down one finishing.",
            )
        ],
        gaps=gaps,
    )
