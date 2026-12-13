"""Runs: every run the campaign submitted, what it recorded, and whether it counts."""

from __future__ import annotations

from pathlib import Path

from aeh.observe.reports.campaign.data import Campaign
from aeh.observe.reports.common.section import Column, Section, Table, TableCell, Tile


def build(campaign: Campaign) -> Section:
    """One row per run, in submission order, with the reason a run is excluded."""
    rows: list[list[TableCell]] = [
        [
            r.job,
            r.configuration,
            Path(r.params).name,
            "on" if r.observe else "off",
            r.rep,
            r.wall_s,
            r.verdict or ("none (observation off)" if not r.observe else None),
            r.excluded or "yes",
        ]
        for r in campaign.runs
    ]
    counted = sum(r.excluded is None for r in campaign.runs)
    return Section(
        id="runs",
        title="Runs",
        status="shown",
        summary=(
            "Every run the campaign submitted, in submission order. A run counts if it finished "
            "(wall_s.txt exists), its manifest and config.used.json agree with the campaign, and, "
            "when it observed, its validation verdict is not FAIL. Runs with observation off have "
            "no events, so no report and no verdict."
        ),
        tiles=[
            Tile("Runs", len(campaign.runs), "count", f"campaign {campaign.name}"),
            Tile("Counted", counted, "count", f"{len(campaign.runs) - counted} excluded"),
        ],
        tables=[
            Table(
                "Every run",
                [
                    Column("Job"),
                    Column("Configuration"),
                    Column("Params"),
                    Column("Observe"),
                    Column("Rep"),
                    Column("Wall time", "s", "wall_s.txt: the pipeline's wall time."),
                    Column("Verdict", definition="The validator's verdict, from report.json."),
                    Column("Counted"),
                ],
                rows,
            )
        ],
    )
