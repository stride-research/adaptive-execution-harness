"""Build a run's report: every section, in order, then Data quality from their gaps."""

from __future__ import annotations

from pathlib import Path

from pydantic import ConfigDict, TypeAdapter
from pydantic.dataclasses import dataclass

from aeh.observe.report.data import load_run
from aeh.observe.report.render import render_html
from aeh.observe.report.section import Section
from aeh.observe.report.sections import SECTIONS, data_quality, validation

# Bump when a section's id or a table's columns change meaning, so readers of report.json
# (a later cross-run comparison) can tell versions apart.
SCHEMA_VERSION = 2  # 2: adds verdict and verdict_detail
HTML_FILE = "report.html"
JSON_FILE = "report.json"


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Report:
    """One run's report, as data: what ``report.json`` holds and ``report.html`` shows."""

    schema_version: int
    run_id: str
    config: str | None
    verdict: str  # PASS, WARN or FAIL (see sections/validation.py)
    verdict_detail: str
    sections: list[Section]


def build_report(run_dir: Path) -> Report:
    """Build every section of the run in ``run_dir``.

    Args:
        run_dir: A run's results directory.

    Returns:
        The report.

    Raises:
        FileNotFoundError: If the run has no events directory.
    """
    run = load_run(run_dir)
    sections = [build(run) for build in SECTIONS]
    sections.append(data_quality.build(run, sections))
    found = validation.checks(run)
    return Report(
        SCHEMA_VERSION,
        run.run_id,
        run.config,
        validation.verdict(found),
        validation.summary_line(found),
        sections,
    )


def write_report(run_dir: Path, offline: bool = False) -> tuple[Path, Path]:
    """Write ``report.html`` and ``report.json`` into ``run_dir``.

    Args:
        run_dir: A run's results directory.
        offline: Embed the charting library in the page (needs the ``report`` extra) instead of
            loading it from a CDN; the page then works with no network.

    Returns:
        The two files written.
    """
    report = build_report(run_dir)
    html, data = Path(run_dir) / HTML_FILE, Path(run_dir) / JSON_FILE
    html.write_text(
        render_html(
            report.run_id,
            report.config,
            report.sections,
            offline,
            (report.verdict, report.verdict_detail),
        )
    )
    data.write_bytes(TypeAdapter(Report).dump_json(report, indent=2))
    return html, data
