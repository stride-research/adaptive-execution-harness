"""Timeline: every attempt as a bar over the run, by stage, with its phases.

Sources: the Handle's ``created`` and ``terminal`` (parent) and the worker's ``payload_start`` and
``payload_finish``, all on the host's monotonic clock, measured from ``run_started``.
Phases: waiting (first AEH event to ``payload_start``), running (the payload), returning
(``payload_finish`` to ``terminal``). Parallel tasks sit on separate rows.
"""

from __future__ import annotations

from typing import Any

from aeh.observe.events.schema import TaskEvent
from aeh.observe.reports.common.section import Figure, Gap, Section, not_drawn
from aeh.observe.reports.individual.data import RunData


def build(run: RunData) -> Section:
    """One row per attempt, grouped by stage in pipeline order, sorted by start within a stage."""
    if run.t0 is None:
        return Section(
            id="timeline",
            title="Timeline",
            status="not_applicable",
            summary="No run_started event on a monotonic clock, so there is no time axis.",
            figures=[not_drawn("timeline", "Attempts over time", "no time origin for this run")],
        )
    gaps: list[Gap] = []
    slot = {s: i + 1 for i, s in enumerate(run.stages)}
    rows: list[dict[str, Any]] = []
    for task in run.tasks:
        multi = len(task.attempts) > 1
        for k, attempt in sorted(task.attempts.items()):
            life = attempt.aeh_lifecycle
            times = [t for t in (run.at(e) for e in life.values()) if t is not None]
            start = run.at(life.get(TaskEvent.PAYLOAD_START))
            finish = run.at(life.get(TaskEvent.PAYLOAD_FINISH))
            end = run.at(life.get(TaskEvent.TERMINAL))
            label = str(task.id).removeprefix("t-") + (f" (attempt {k})" if multi else "")
            if not times or start is None:
                gaps.append(
                    Gap(f"timeline: {label}", "not_collected", "no payload on the run clock")
                )
                continue
            phases = [{"name": "waiting", "start": min(times), "end": start}]
            if finish is not None:
                phases.append({"name": "running", "start": start, "end": finish})
                if end is not None:
                    phases.append({"name": "returning", "start": finish, "end": end})
            stage = task.stage or "unknown"
            rows.append(
                {
                    "label": label,
                    "stage": stage,
                    "slot": slot.get(stage, 0),
                    "outcome": attempt.outcome.value if attempt.outcome else "unfinished",
                    "phases": phases,
                }
            )
    order = {s: i for i, s in enumerate(run.stages)}
    rows.sort(key=lambda r: (order.get(str(r["stage"]), len(order)), r["phases"][0]["start"]))
    end_s = max((p["end"] for r in rows for p in r["phases"]), default=0.0)
    return Section(
        id="timeline",
        title="Timeline",
        status="shown",
        summary=(
            "Every attempt as a bar, coloured by stage. Solid: the payload running. Light grey: "
            "waiting to start (scheduling and launch). Dark grey: returning the result. Drag to "
            "zoom, double-click to reset. Time is seconds since the run started."
        ),
        figures=[
            Figure(
                "timeline",
                "Attempts over time",
                {
                    "rows": rows,
                    "stages": [{"name": s, "slot": slot[s]} for s in run.stages],
                    "end": end_s,
                },
                "Rows that overlap in time are tasks running in parallel.",
            )
        ],
        gaps=gaps,
    )
