"""Configurations: S against A on the same params, what changed and where.

Reads every counted, observing run of configurations S and A (it needs their events), through the
individual report's ``load_run``: wall time (``wall_s.txt``), the cost profile (recomputed from
``events/`` and ``slurm/`` by ``cost_profile``: allocated, used and idle CPU and GPU, average
concurrency, memory peak) and each stage's span (its ``stage_event`` start and end, on the run's
clock).

The difference is ``A - S``: a negative wall time means A is faster. With two or more runs of each,
its 95 % interval is Welch's (two independent groups, unequal variances), with the degrees of
freedom rounded down (slightly conservative). With one run of each there is a difference and no
interval: one run says nothing about run-to-run spread.

Example: S runs of 185 and 190 s, A runs of 135 and 140 s give A - S = -50 s, -26.7 % of S.

Every counted run should hold the same science: the section compares their
``qualifying_sequences.csv`` (md5) and says so when they differ, since a configuration that
finishes sooner by producing other results has not earned its time.
"""

from __future__ import annotations

import hashlib
from math import floor, sqrt
from statistics import fmean, stdev

from aeh.observe.events.schema import ObservationEvent
from aeh.observe.measures.status import Status
from aeh.observe.reports.campaign.data import Campaign, CampaignRun
from aeh.observe.reports.campaign.sections.overhead import _T975
from aeh.observe.reports.common.section import (
    Column,
    Explained,
    Figure,
    How,
    Section,
    Table,
    TableCell,
    Tile,
    show,
)
from aeh.observe.reports.individual.data import RunData, load_run

LETTERS = ("S", "A")
_TITLE = "Configurations: S against A"

# Rows of the cost table: (label, CostProfile field, unit shown, scale to the unit).
_COST = [
    ("CPU allocated", "cpu_allocated_s", "CPU-s", 1.0),
    ("CPU used by the job", "cpu_job_s", "CPU-s", 1.0),
    ("\u2003\u2003inside tasks", "cpu_payloads_s", "CPU-s", 1.0),
    ("\u2003\u2003outside tasks", "cpu_outside_payloads_s", "CPU-s", 1.0),
    ("CPU utilization", "cpu_utilization", "%", 100.0),
    ("GPU allocated", "gpu_allocated_s", "GPU-s", 1.0),
    ("GPU busy", "gpu_busy_s", "GPU-s", 1.0),
    ("GPU utilization", "gpu_utilization", "%", 100.0),
    ("Tasks running at once (mean)", "average_concurrency", "tasks", 1.0),
    ("Job memory peak", "memory_peak_mb", "MB", 1.0),
]


def _spans(run: RunData) -> dict[str, tuple[float, float]]:
    """Each stage's (start, end) in seconds from the run's start, from its stage events."""
    found: dict[str, dict[str, float]] = {}
    for e in run.events:
        if e.event_type != ObservationEvent.STAGE_EVENT or e.stage is None:
            continue
        at = run.at(e)
        if at is not None:
            found.setdefault(e.stage, {})[str(e.attrs.get("phase"))] = at
    return {s: (p["start"], p["end"]) for s, p in found.items() if "start" in p and "end" in p}


def _md5(run: CampaignRun) -> str | None:
    path = run.results / "qualifying_sequences.csv"
    return hashlib.md5(path.read_bytes()).hexdigest() if path.is_file() else None


def _difference(s: list[float], a: list[float]) -> tuple[float, float | None, float | None]:
    """``mean(A) - mean(S)`` and Welch's 95 % interval half-width with its df (None if n < 2)."""
    diff = fmean(a) - fmean(s)
    if len(s) < 2 or len(a) < 2:
        return diff, None, None
    vs, va = stdev(s) ** 2 / len(s), stdev(a) ** 2 / len(a)
    se = sqrt(vs + va)
    if se == 0:
        return diff, 0.0, None
    df = (vs + va) ** 2 / (vs**2 / (len(s) - 1) + va**2 / (len(a) - 1))
    return diff, _T975[max(1, min(floor(df), 30))] * se, df


def _reading(diff: float, half: float | None, s_mean: float) -> str:
    """The difference in words, for the tile and the Discord headline."""
    pct = 100 * diff / s_mean
    if half is None:
        return (
            f"A - S = {diff:+.1f} s ({pct:+.1f} % of S), from one run of each: no interval, so "
            "run-to-run spread is unknown."
        )
    lo, hi = 100 * (diff - half) / s_mean, 100 * (diff + half) / s_mean
    if hi < 0:
        return f"A is faster than S by {-hi:.1f} to {-lo:.1f} % (95 %)."
    if lo > 0:
        return f"A is slower than S by {lo:.1f} to {hi:.1f} % (95 %)."
    return f"Not distinguishable: A - S lies between {lo:+.1f} and {hi:+.1f} % of S (95 %)."


def build(campaign: Campaign) -> Section:
    """Wall time, cost and stage spans of S against A, or why there is nothing to compare."""
    chosen = {
        letter: [
            r
            for r in campaign.runs
            if r.excluded is None and r.observe and r.configuration == letter and r.wall_s
        ]
        for letter in LETTERS
    }
    missing = [letter for letter in LETTERS if not chosen[letter]]
    if missing:
        return Section(
            id="configurations",
            title=_TITLE,
            status="not_applicable",
            summary=f"Needs counted, observing runs of both S and A; none of {', '.join(missing)}.",
        )
    groups = {letter: [(r, load_run(r.results)) for r in rs] for letter, rs in chosen.items()}

    s_wall = [r.wall_s for r, _ in groups["S"] if r.wall_s]
    a_wall = [r.wall_s for r, _ in groups["A"] if r.wall_s]
    diff, half, df = _difference(s_wall, a_wall)
    s_mean = fmean(s_wall)
    reading = _reading(diff, half, s_mean)
    sums = [_md5(r) for g in groups.values() for r, _ in g]
    if None in sums:
        science, science_detail = "n/a", "a run has no qualifying_sequences.csv to compare"
    elif len(set(sums)) == 1:
        science, science_detail = "yes", "qualifying_sequences.csv identical in every run"
    else:
        science = "NO"
        science_detail = "the runs' qualifying_sequences.csv differ: compare results before times"

    tiles = [
        Tile("S wall time", round(s_mean, 1), "s", f"mean of {len(s_wall)} run(s)"),
        Tile("A wall time", round(fmean(a_wall), 1), "s", f"mean of {len(a_wall)} run(s)"),
        Tile(
            "A - S",
            round(100 * diff / s_mean, 1),
            "%",
            f"{diff:+.1f} s"
            + (f", 95 % +/- {half:.1f} s" if half is not None else ", no interval"),
            How(
                "mean(A wall time) - mean(S wall time), over mean(S wall time)",
                f"({fmean(a_wall):.1f} - {s_mean:.1f}) / {s_mean:.1f} = "
                f"{100 * diff / s_mean:+.1f} %"
                + (f"; Welch df {df:.1f}" if df is not None else ""),
                definition="Negative: A finished sooner. Each run's wall_s.txt: the pipeline's "
                "wall time, start to end of main.py.",
            ),
        ),
        Tile(
            "Same science",
            science,
            "text",
            science_detail,
        ),
    ]
    return Section(
        id="configurations",
        title=_TITLE,
        status="shown",
        summary=(
            "Fixed asynchronous execution (A) against the serial reference (S), same params and "
            "code. A runs the same stages with the same inputs and overlaps what is independent: "
            "after select, fold runs beside score_designs, rosetta and export. " + reading
        ),
        notes=[reading],
        tiles=tiles,
        tables=[_cost_table(groups), _stage_table(groups)],
        figures=[_stage_figure(groups)],
    )


def _mean_of(runs: list[tuple[CampaignRun, RunData]], field: str, scale: float) -> float | None:
    values = []
    for _, data in runs:
        m = getattr(data.cost, field)
        if m.status is Status.MEASURED and m.value is not None:
            values.append(float(m.value) * scale)
    return fmean(values) if values else None


def _cost_table(groups: dict[str, list[tuple[CampaignRun, RunData]]]) -> Table:
    """One row per cost figure: mean in S, mean in A, A - S and A - S as a percent of S."""
    rows: list[list[TableCell]] = []
    for label, field, unit, scale in _COST:
        s, a = _mean_of(groups["S"], field, scale), _mean_of(groups["A"], field, scale)
        delta = a - s if s is not None and a is not None else None
        rows.append(
            [
                label,
                unit,
                round(s, 2) if s is not None else None,
                round(a, 2) if a is not None else None,
                Explained(
                    round(delta, 2) if delta is not None else None,
                    How(
                        "mean in A - mean in S",
                        f"{show(a, None)} - {show(s, None)} {unit}" if delta is not None else "",
                        definition=f"{field}, recomputed from each run's events and slurm/ by "
                        "cost_profile(), the function that writes cost_profile.json.",
                    ),
                ),
                round(100 * delta / s, 1) if delta is not None and s else None,
            ]
        )
    return Table(
        "Cost and use of the allocation",
        [
            Column("Figure"),
            Column("Unit"),
            Column("S", definition="Mean over S's counted runs."),
            Column("A", definition="Mean over A's counted runs."),
            Column("A - S", definition="Negative: A used or held less."),
            Column("A - S (%)", "%", "Relative to S."),
        ],
        rows,
    )


def _mean_spans(runs: list[tuple[CampaignRun, RunData]]) -> dict[str, tuple[float, float]]:
    per_stage: dict[str, list[tuple[float, float]]] = {}
    for _, data in runs:
        for stage, span in _spans(data).items():
            per_stage.setdefault(stage, []).append(span)
    return {s: (fmean(b for b, _ in v), fmean(e for _, e in v)) for s, v in per_stage.items()}


def _order(groups: dict[str, list[tuple[CampaignRun, RunData]]]) -> list[str]:
    stages = _mean_spans(groups["S"])
    return sorted(stages, key=lambda s: stages[s][0])


def _stage_table(groups: dict[str, list[tuple[CampaignRun, RunData]]]) -> Table:
    """Per stage: mean start, end and span in S and in A, and what it overlapped with in A."""
    s, a = _mean_spans(groups["S"]), _mean_spans(groups["A"])
    rows: list[list[TableCell]] = []
    for stage in _order(groups):
        sspan, aspan = s.get(stage), a.get(stage)
        beside = [
            other
            for other, (ob, oe) in a.items()
            if other != stage and aspan is not None and ob < aspan[1] and aspan[0] < oe
        ]
        rows.append(
            [
                stage,
                f"{sspan[0]:.1f} -> {sspan[1]:.1f}" if sspan else None,
                round(sspan[1] - sspan[0], 1) if sspan else None,
                f"{aspan[0]:.1f} -> {aspan[1]:.1f}" if aspan else None,
                round(aspan[1] - aspan[0], 1) if aspan else None,
                ", ".join(sorted(beside, key=lambda o: a[o][0])) or "none",
            ]
        )
    return Table(
        "Stages: when each ran (seconds from the run's start, mean over runs)",
        [
            Column("Stage"),
            Column("S: start -> end"),
            Column("S: span", "s"),
            Column("A: start -> end"),
            Column("A: span", "s"),
            Column(
                "Ran beside it in A",
                definition="Stages whose span in A overlaps this one's: the work A overlapped.",
            ),
        ],
        rows,
    )


def _stage_figure(groups: dict[str, list[tuple[CampaignRun, RunData]]]) -> Figure:
    """The stage spans as a Gantt chart, S's rows above A's, coloured by stage."""
    order = _order(groups)
    rows = []
    end = 0.0
    for letter in LETTERS:
        spans = _mean_spans(groups[letter])
        for stage in order:
            if stage in spans:
                b, e = spans[stage]
                end = max(end, e)
                rows.append(
                    {
                        "label": f"{letter}  {stage}",
                        "stage": stage,
                        "outcome": f"configuration {letter}",
                        "phases": [{"name": "running", "start": b, "end": e}],
                    }
                )
    return Figure(
        "timeline",
        "Stage spans: S above, A below",
        {
            "rows": rows,
            "stages": [{"name": s, "slot": i + 1} for i, s in enumerate(order)],
            "end": end,
        },
        "Each bar is a stage, from its start to its end, mean over runs. In S the bars follow "
        "one another; in A, fold's bar sits beside rosetta's, and that overlap is A's gain.",
    )
