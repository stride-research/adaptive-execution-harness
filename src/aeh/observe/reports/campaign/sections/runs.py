"""Runs: every run the campaign submitted, what it recorded, and whether it counts."""

from __future__ import annotations

import os
from pathlib import Path

from aeh.observe.reports.campaign.data import Campaign, CampaignRun
from aeh.observe.reports.common.section import Column, Link, Section, Table, TableCell, Tile


def _job_cell(run: CampaignRun, campaign: Campaign) -> TableCell:
    """The job id, linking to the run's report when it has one (observing runs)."""
    report = run.results / "report.html"
    if not report.is_file():
        return run.job
    return Link(run.job, os.path.relpath(report, campaign.path.parent))


def build(campaign: Campaign) -> Section:
    """One row per run, in submission order, with the reason a run is excluded."""
    rows: list[list[TableCell]] = [
        [
            _job_cell(r, campaign),
            r.configuration,
            Path(r.params).name,
            "on" if r.observe else "off",
            r.rep,
            r.wall_s,
            r.oom_kills,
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
            "(wall_s.txt exists), the kernel killed none of its processes at the memory limit, its "
            "manifest and config.used.json agree with the campaign, and, when it observed, its "
            "validation verdict is not FAIL. Runs with observation off have no events, so no "
            "report and no verdict: the memory check is their only check beyond finishing."
        ),
        notes=[
            "Job links open each run's report inside this campaign's folder "
            "(runs/<job>_r0/report.html). They work only when the whole campaign folder is "
            "downloaded, not this file alone. The pages only (about 0.5 MB per run), from your "
            "laptop: rsync -a --include='*/' --include='*.html' --include='*.json' "
            f"--exclude='*' <cluster>:{campaign.path.parent} ."
        ],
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
                    Column(
                        "Killed for memory",
                        "count",
                        "Processes the kernel killed because the job reached its memory limit "
                        "(slurm/cgroup_memory.events, oom_kill), captured with observation on or "
                        "off. Blank: not captured. A run with any kill does not count: a stage "
                        "may catch its process's death and go on, doing less work.",
                    ),
                    Column("Verdict", definition="The validator's verdict, from report.json."),
                    Column("Counted"),
                ],
                rows,
            )
        ],
    )
