"""Data quality: every value in the report that is not plainly measured, and why.

Built last, from the other sections' gaps, plus damaged event files and a missing manifest or
Slurm capture. A gap is never a zero: this list is where the reader learns what is unknown.
"""

from __future__ import annotations

from aeh.observe.reports.common.section import Column, Section, Table, TableCell
from aeh.observe.reports.individual.data import RunData


def build(run: RunData, sections: list[Section]) -> Section:
    """List the gaps of ``sections`` and the run's input problems."""
    rows: list[list[TableCell]] = [
        [s.title, g.where.split(": ", 1)[-1], g.status, g.reason] for s in sections for g in s.gaps
    ]
    inputs: list[list[TableCell]] = [["events", p] for p in run.event_problems]
    if run.config_used is None:
        inputs.append(["config.used.json", "missing: pipeline parameters unknown"])
    if run.manifest is None:
        inputs.append(["manifest.json", "missing: configuration and code versions unknown"])
    if run.allocation is None:
        inputs.append(["slurm/", f"allocation unreadable: {run.allocation_error}"])
    tables = [
        Table(
            "Values not measured",
            [Column("Section"), Column("Value"), Column("Status"), Column("Reason")],
            rows,
        )
    ]
    tables.append(
        Table("Input problems", [Column("Input"), Column("Problem")], inputs)
    )  # always present, empty when nothing is wrong
    return Section(
        id="data_quality",
        title="Data quality",
        status="shown",
        summary=(
            f"{len(rows)} value(s) in this report are not plainly measured; each is listed with "
            "its status and reason. None of them is shown as zero."
        ),
        tables=tables,
    )
