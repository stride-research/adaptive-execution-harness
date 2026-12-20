"""The one shape every report section returns: tiles, tables, figures, notes, and its gaps.

A section is data, not HTML: ``render.py`` turns it into the page and ``report.json`` keeps it as
it is, so a later cross-run comparison can read the same numbers without re-deriving them.
"""

from __future__ import annotations

from dataclasses import field
from typing import Any, Literal

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.measures.status import Measurement, Status

_STRICT = ConfigDict(strict=True)

Cell = str | int | float | None
SectionStatus = Literal["shown", "placeholder", "not_applicable"]
FigureKind = Literal["timeline", "step", "bars", "split", "overlay", "lifecycle", "pairs", "memory"]


@dataclass(frozen=True, config=_STRICT)
class Input:
    """One value a derived number was computed from.

    Attributes:
        name: What it is, e.g. ``CPU used by the job``.
        value: Its value.
        unit: How to show ``value`` (``s``, ``count``...), or None for text.
        source: Where it was read: a file and field, or an event, e.g.
            ``slurm/cgroup_cpu.stat (usage_usec at job end)``.
    """

    name: str
    value: Cell
    unit: str | None
    source: str


@dataclass(frozen=True, config=_STRICT)
class How:
    """How a number in the report was obtained, shown when the reader hovers it.

    Attributes:
        formula: The computation in words, e.g. ``CPU used by the job / CPU allocated``; for a
            value read straight from a file, ``read from <file>``.
        numbers: The same computation with this run's values, e.g. ``1,133.8 s / 15,744.0 s =
            7.2 %``; or why it could not be computed.
        inputs: The values used, each with its source.
        definition: The general definition (from the measure's docstring where there is one).
    """

    formula: str
    numbers: str = ""
    inputs: list[Input] = field(default_factory=list)
    definition: str = ""


@dataclass(frozen=True, config=_STRICT)
class Explained:
    """A table cell that carries how it was computed."""

    value: Cell
    how: How


@dataclass(frozen=True, config=_STRICT)
class Link:
    """A table cell that links to another page, e.g. a run's report from a campaign's table.

    Attributes:
        text: What the cell shows, e.g. ``45430``.
        href: Where it points, relative to the page, e.g. ``runs/45430_r0/report.html``.
    """

    text: str
    href: str


TableCell = Cell | Explained | Link


@dataclass(frozen=True, config=_STRICT)
class Tile:
    """A headline number.

    Attributes:
        label: What it is, e.g. ``CPU utilization``.
        value: The number, or None when it could not be measured.
        unit: How to show ``value``: ``s``, ``%``, ``ratio``, ``tasks`` or ``text``.
        detail: One short line under the number, e.g. ``1104 of 15744 CPU-s``.
        how: How the number was obtained (shown on hover).
    """

    label: str
    value: Cell
    unit: str
    detail: str = ""
    how: How | None = None


@dataclass(frozen=True, config=_STRICT)
class Column:
    """A table column: its header, how to show its numbers, and its definition (on hover)."""

    name: str
    unit: str | None = None
    definition: str = ""


@dataclass(frozen=True, config=_STRICT)
class Table:
    """Rows of cells under named columns. None cells are gaps, listed in Data quality."""

    title: str
    columns: list[Column]
    rows: list[list[TableCell]]


@dataclass(frozen=True, config=_STRICT)
class Figure:
    """A chart, as data. ``kind`` picks the drawing recipe in ``render.py``.

    Attributes:
        kind: ``timeline``, ``step``, ``bars``, ``split`` or ``overlay`` (Plotly charts), or
            ``lifecycle`` (a fixed diagram drawn as SVG by ``render.py``).
        title: Shown above the chart.
        data: What the recipe needs; each section documents its own.
        caption: How to read the chart, in one or two sentences.
    """

    kind: FigureKind
    title: str
    data: dict[str, Any]
    caption: str


@dataclass(frozen=True, config=_STRICT)
class Gap:
    """A value the section could not show as measured, and why."""

    where: str
    status: str
    reason: str


@dataclass(frozen=True, config=_STRICT)
class Section:
    """One part of the report.

    Attributes:
        id: Stable identifier, also the anchor in the page (``cost``, ``timeline``...).
        title: Heading.
        status: ``shown``; ``placeholder`` (not built yet); ``not_applicable`` to this run.
        summary: What the section shows and where its numbers come from, in plain words.
        tiles: Headline numbers.
        tables: Tables.
        figures: Charts.
        notes: Extra remarks.
        gaps: Values that were not measured, with their reasons.
    """

    id: str
    title: str
    status: SectionStatus
    summary: str
    tiles: list[Tile] = field(default_factory=list)
    tables: list[Table] = field(default_factory=list)
    figures: list[Figure] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    gaps: list[Gap] = field(default_factory=list)


def value_of(m: Measurement, where: str, gaps: list[Gap]) -> float | None:
    """A measurement's value for a table cell; a gap is recorded unless it is plainly measured.

    An ``incomplete`` value is kept (it is a lower bound) and still recorded as a gap.

    Args:
        m: The measurement.
        where: What the value is, for the Data quality list, e.g. ``cost: cpu_job_s``.
        gaps: The section's list of gaps, appended to.

    Returns:
        The value, or None.
    """
    if m.status is not Status.MEASURED:
        gaps.append(Gap(where=where, status=m.status.value, reason=m.reason or ""))
    return None if m.value is None else float(m.value)


def show(value: Cell, unit: str | None) -> str:
    """Format a value for the page: ``s`` seconds, ``ratio`` and ``%`` as percent, ``n/a`` if None.

    Args:
        value: The value.
        unit: How to show it.

    Returns:
        The text.
    """
    if value is None:
        return "n/a"
    if isinstance(value, str):
        return value
    if unit == "ratio":
        return f"{100 * value:.1f} %"
    if unit == "%":
        return f"{value:.1f} %"
    if unit == "s":
        return f"{value:,.1f} s" if abs(value) >= 10 else f"{value:.2f} s"
    if unit == "per s":
        return f"{value:.3g} /s"
    if isinstance(value, int):
        return f"{value:,}" if unit == "count" else str(value)
    if unit in ("count", "tasks") and float(value).is_integer():
        return f"{int(value)}"
    return f"{value:,.2f}"


def not_drawn(kind: FigureKind, title: str, reason: str, caption: str = "") -> Figure:
    """A figure that keeps its place in the report but cannot be drawn for this run.

    Every report has the same figures; this one shows ``Not drawn: <reason>`` instead of a chart.

    Args:
        kind: The figure's usual kind.
        title: Its usual title.
        reason: Why it cannot be drawn, e.g. ``no GPU task in this run``.
        caption: Its usual caption.

    Returns:
        The placeholder figure.
    """
    return Figure(kind, title, {"unavailable": reason}, caption)
