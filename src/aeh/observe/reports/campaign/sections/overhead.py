"""Observation overhead: how much slower a run is with AEH observing it, from paired runs.

A pair is two counted runs with the same configuration, params and repetition, one with
observation on and one off. Its difference is ``on - off`` in seconds; the overhead in percent is
relative to the off run, the run without observation. Over the pairs of one configuration and
params: the mean and median difference, the sample standard deviation, and a 95 % confidence
interval of the mean from the Student t-distribution with n - 1 degrees of freedom (which assumes
the differences are independent and roughly normal; the figure shows whether they look it).

Example with five pairs: differences 2.1, 1.5, 2.8, 1.9, 2.2 s give mean 2.10 s, std 0.47 s,
standard error 0.47 / sqrt(5) = 0.21 s, and 2.10 +/- 2.776 x 0.21 = 1.51 to 2.69 s.
"""

from __future__ import annotations

from math import sqrt
from pathlib import Path
from statistics import fmean, median, stdev

from aeh.observe.reports.campaign.data import Campaign, CampaignRun
from aeh.observe.reports.common.section import (
    Column,
    Explained,
    Figure,
    How,
    Input,
    Section,
    Table,
    TableCell,
    Tile,
    show,
)

# Two-sided 95 % critical values of Student's t, by degrees of freedom. Beyond 30 the 30 value is
# used, which is slightly conservative (the limit is 1.960).
_T975 = {
    1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262,
    10: 2.228, 11: 2.201, 12: 2.179, 13: 2.160, 14: 2.145, 15: 2.131, 16: 2.120, 17: 2.110,
    18: 2.101, 19: 2.093, 20: 2.086, 21: 2.080, 22: 2.074, 23: 2.069, 24: 2.064, 25: 2.060,
    26: 2.056, 27: 2.052, 28: 2.048, 29: 2.045, 30: 2.042,
}  # fmt: skip

_DEFINITION = (
    "Observation overhead: wall time with AEH observing minus wall time without, for the same "
    "configuration, params and repetition. Percent is relative to the run without observation."
)

Pair = tuple[CampaignRun, CampaignRun]  # (on, off)
Group = tuple[str, str]  # (configuration, params)


def pairs(campaign: Campaign) -> dict[Group, list[Pair]]:
    """The on/off pairs among the counted runs, by configuration and params, ordered by rep."""
    counted = [r for r in campaign.runs if r.excluded is None]
    found: dict[Group, list[Pair]] = {}
    for on in counted:
        if not on.observe:
            continue
        off = next(
            (
                r
                for r in counted
                if not r.observe
                and (r.configuration, r.params, r.rep) == (on.configuration, on.params, on.rep)
            ),
            None,
        )
        if off is not None:
            found.setdefault((on.configuration, on.params), []).append((on, off))
    return {g: sorted(p, key=lambda x: x[0].rep) for g, p in found.items()}


def summary(diffs: list[float], off_mean: float) -> dict[str, float | None]:
    """Mean, median, std and 95 % CI of the paired differences; std and CI need 2 pairs."""
    n = len(diffs)
    mean = fmean(diffs)
    std = stdev(diffs) if n >= 2 else None
    half = _T975[min(n - 1, 30)] * std / sqrt(n) if std is not None else None
    return {
        "n": n,
        "mean_s": mean,
        "median_s": median(diffs),
        "std_s": std,
        "ci_low_s": mean - half if half is not None else None,
        "ci_high_s": mean + half if half is not None else None,
        "mean_pct": 100 * mean / off_mean,
        "ci_low_pct": 100 * (mean - half) / off_mean if half is not None else None,
        "ci_high_pct": 100 * (mean + half) / off_mean if half is not None else None,
    }


def reading(s: dict[str, float | None]) -> str:
    """What the 95 % interval of the overhead, in percent of off, says, in one sentence.

    Args:
        s: A result of ``summary``.

    Returns:
        One of four readings: no interval yet; not distinguishable from zero (with an upper
        bound); a positive overhead between two bounds; or observed runs faster (noise).
    """
    low, high = s["ci_low_pct"], s["ci_high_pct"]
    if low is None or high is None:
        return "One pair: no interval yet, so this difference cannot be told apart from noise."
    if low <= 0 <= high:
        return (
            f"Not distinguishable from zero with {s['n']:.0f} pairs: observation costs at most "
            f"{high:.2f} % (95 %). More pairs narrow this bound."
        )
    if low > 0:
        return f"Observation costs between {low:.2f} % and {high:.2f} % of the run (95 %)."
    return (
        f"Runs with observation on were faster ({low:.2f} to {high:.2f} %): noise or run order, "
        "not a negative cost. Check the figure."
    )


def _wall(run: CampaignRun) -> Input:
    return Input(f"wall time, job {run.job}", run.wall_s, "s", f"{run.run_id}/wall_s.txt")


def _pair_cells(on: CampaignRun, off: CampaignRun) -> list[TableCell]:
    assert on.wall_s is not None and off.wall_s is not None  # counted runs have one
    diff = on.wall_s - off.wall_s
    pct = 100 * diff / off.wall_s
    inputs = [_wall(on), _wall(off)]
    return [
        on.rep,
        on.job,
        off.job,
        on.wall_s,
        off.wall_s,
        Explained(
            diff,
            How(
                "wall time on - wall time off",
                f"{show(on.wall_s, 's')} - {show(off.wall_s, 's')} = {show(diff, 's')}",
                inputs,
                _DEFINITION,
            ),
        ),
        Explained(
            pct,
            How(
                "(on - off) / off",
                f"{show(diff, 's')} / {show(off.wall_s, 's')} = {show(pct, '%')}",
                inputs,
                _DEFINITION,
            ),
        ),
    ]


def _summary_row(
    group: Group, found: list[Pair]
) -> tuple[list[TableCell], dict[str, float | None]]:
    diffs = [on.wall_s - off.wall_s for on, off in found if on.wall_s and off.wall_s]
    off_mean = fmean(off.wall_s for _, off in found if off.wall_s)
    s = summary(diffs, off_mean)
    listed = ", ".join(f"{d:.3f}" for d in diffs)
    n = len(diffs)
    t = _T975[min(n - 1, 30)] if n >= 2 else None
    need2 = "needs 2 pairs or more"
    row: list[TableCell] = [
        group[0],
        Path(group[1]).name,
        n,
        Explained(s["mean_s"], How("mean of the paired differences", f"mean({listed})")),
        Explained(s["median_s"], How("median of the paired differences", f"median({listed})")),
        Explained(
            s["std_s"],
            How(
                "sample standard deviation: sqrt(sum((d - mean)^2) / (n - 1))",
                f"of ({listed})" if n >= 2 else need2,
            ),
        ),
        Explained(
            s["ci_low_s"],
            How(
                "mean - t(0.975, n - 1) x std / sqrt(n)",
                f"t = {t}, n = {n}" if t else need2,
                definition="Student t interval: assumes independent, roughly normal differences.",
            ),
        ),
        Explained(
            s["ci_high_s"],
            How("mean + t(0.975, n - 1) x std / sqrt(n)", f"t = {t}, n = {n}" if t else need2),
        ),
        Explained(
            s["mean_pct"],
            How(
                "mean difference / mean wall time off",
                f"{show(s['mean_s'], 's')} / {show(off_mean, 's')} = {show(s['mean_pct'], '%')}",
                definition=_DEFINITION,
            ),
        ),
    ]
    return row, s


def _how(cell: TableCell) -> How | None:
    """The explanation a summary cell carries, reused by its tile."""
    return cell.how if isinstance(cell, Explained) else None


def build(campaign: Campaign) -> Section:
    """Pairs, their summary per configuration and params, and the pairs as a figure."""
    if set(campaign.spec.get("observe", [True])) != {True, False}:
        return Section(
            id="overhead",
            title="Observation overhead",
            status="not_applicable",
            summary="This campaign does not vary observe, so it has no on/off pairs.",
        )
    found = pairs(campaign)
    summary_rows, tiles, points, notes = [], [], [], []
    pair_tables = []
    for group, group_pairs in found.items():
        row, s = _summary_row(group, group_pairs)
        summary_rows.append(row)
        notes.append(f"{group[0]}, {Path(group[1]).name}: {reading(s)}")
        pair_tables.append(
            Table(
                f"Pairs: {group[0]}, {Path(group[1]).name}",
                [
                    Column("Rep"),
                    Column("Job on"),
                    Column("Job off"),
                    Column("On", "s"),
                    Column("Off", "s"),
                    Column("On - off", "s", _DEFINITION),
                    Column("Overhead", "%", "(on - off) / off"),
                ],
                [_pair_cells(on, off) for on, off in group_pairs],
            )
        )
        points += [
            {"label": f"{group[0]} rep {on.rep}", "on": on.wall_s, "off": off.wall_s}
            for on, off in group_pairs
        ]
        if len(found) == 1:  # headline tiles only when there is one thing to headline
            ci = (
                f"95 % CI {show(s['ci_low_s'], 's')} to {show(s['ci_high_s'], 's')}"
                if s["ci_low_s"] is not None
                else "95 % CI needs 2 pairs or more"
            )
            pct_ci = (
                f"95 % CI {s['ci_low_pct']:.2f} to {s['ci_high_pct']:.2f} %"
                if s["ci_low_pct"] is not None
                else "95 % CI needs 2 pairs or more"
            )
            tiles = [
                Tile("Overhead", s["mean_pct"], "%", pct_ci, _how(row[8])),
                Tile("Mean difference", s["mean_s"], "s", ci, _how(row[3])),
                Tile(
                    "Std of differences", s["std_s"], "s", "sample standard deviation", _how(row[5])
                ),
                Tile("Pairs", s["n"], "count", f"{group[0]}, {Path(group[1]).name}"),
            ]
    return Section(
        id="overhead",
        title="Observation overhead",
        status="shown",
        summary=(
            "How much slower a run is with AEH observing it. Each pair is one run with observation "
            "on and one off, same configuration, params and repetition; the difference is on - "
            "off, and percent is relative to off. The interval is a 95 % Student t interval of "
            "the mean difference, which assumes the differences are independent and roughly "
            "normal: check the figure for an outlier before trusting it."
        ),
        tiles=tiles,
        notes=notes,
        figures=[
            Figure(
                "pairs",
                "Wall time of each pair",
                {"points": points, "unit": "s"},
                "One row per pair: the off run and the on run as two dots joined by a line. The "
                "line's length is the overhead; how much the rows wander is the run-to-run noise.",
            )
        ]
        if points
        else [],
        tables=[
            Table(
                "Summary",
                [
                    Column("Configuration"),
                    Column("Params"),
                    Column("Pairs", "count"),
                    Column("Mean", "s"),
                    Column("Median", "s"),
                    Column("Std", "s"),
                    Column("95 % CI low", "s"),
                    Column("95 % CI high", "s"),
                    Column("Overhead", "%"),
                ],
                summary_rows,
            ),
            *pair_tables,
        ],
    )
