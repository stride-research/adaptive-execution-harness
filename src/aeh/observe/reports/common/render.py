"""Turn report sections into one self-contained HTML page.

Layout and colours are fixed here; sections only supply data. Charts are drawn in the browser by
Plotly from each figure's data, with colours read from the page's CSS tokens, so they follow the
viewer's light or dark theme. The categorical slots are the reference palette's (validated for
colour-vision deficiency, light and dark); slot 0 is a neutral for idle or waiting time.
"""

from __future__ import annotations

import base64
import html
import importlib
import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from aeh.observe.reports.common.section import (
    Cell,
    Explained,
    Figure,
    How,
    Link,
    Section,
    Table,
    Tile,
    show,
)

PLOTLY_CDN = "https://cdn.jsdelivr.net/npm/plotly.js-dist-min@2.35.2/plotly.min.js"

# The page's styles and chart recipes live beside this module, as plain CSS and JavaScript.
_CSS = (Path(__file__).parent / "page.css").read_text()
_JS = (Path(__file__).parent / "page.js").read_text()


def _esc(value: object) -> str:
    return html.escape(str(value))


class _Hows:
    """The page's explanations: each hoverable element gets ``data-how`` pointing at a template."""

    def __init__(self) -> None:
        self.templates: list[str] = []

    def add(self, how: How | None, unit: str | None = None) -> str:
        """Register ``how``; return the attributes for the element that shows it ('' if none)."""
        if how is None or not (how.formula or how.definition):
            return ""
        hid = f"how-{len(self.templates) + 1}"
        parts = ['<div class="how-box">']
        if how.definition:
            parts.append(f'<p class="how-def">{_esc(how.definition)}</p>')
        if how.formula:
            parts.append(f'<p class="how-formula">{_esc(how.formula)}</p>')
        if how.numbers:
            parts.append(f'<p class="how-numbers">= {_esc(how.numbers)}</p>')
        if how.inputs:
            rows = "".join(
                f"<tr><td>{_esc(i.name)}</td>"
                f"<td>{_esc(show(i.value, i.unit) if i.value is not None else '')}</td>"
                f"<td>{_esc(i.source)}</td></tr>"
                for i in how.inputs
            )
            parts.append(f'<table class="how-inputs"><tbody>{rows}</tbody></table>')
        parts.append("</div>")
        self.templates.append(f'<template id="{hid}">{"".join(parts)}</template>')
        return f' data-how="{hid}" tabindex="0"'

    def definition(self, text: str) -> str:
        """Register a bare definition (a column header's)."""
        return self.add(How(formula="", definition=text)) if text else ""


def _tile(t: Tile, hows: _Hows) -> str:
    attrs = hows.add(t.how)
    cls = "value explained" if attrs else "value"
    return (
        f'<div class="tile"><div class="label">{_esc(t.label)}</div>'
        f'<div class="{cls}"{attrs}>{_esc(show(t.value, t.unit))}</div>'
        f'<div class="detail">{_esc(t.detail)}</div></div>'
    )


def _table(t: Table, hows: _Hows) -> str:
    head = "".join(
        f'<th class="{"num " if c.unit else ""}{"explained" if c.definition else ""}"'
        f"{hows.definition(c.definition)}>{_esc(c.name)}</th>"
        for c in t.columns
    )
    body = []
    for row in t.rows:
        cells = []
        for col, raw in zip(t.columns, row, strict=False):
            if isinstance(raw, Link):
                cells.append(f'<td><a href="{_esc(raw.href)}">{_esc(raw.text)}</a></td>')
                continue
            attrs = hows.add(raw.how) if isinstance(raw, Explained) else ""
            cell: Cell = raw.value if isinstance(raw, Explained) else raw
            if attrs:
                text = "n/a" if cell is None else show(cell, col.unit)
                kind = "num" if col.unit or isinstance(cell, int | float) else ""
                gap = " gap" if cell is None else ""
                cells.append(f'<td class="{kind} explained{gap}"{attrs}>{_esc(text)}</td>')
                continue
            if cell is None:
                cls = "num gap" if col.unit else "gap"
                cells.append(f'<td class="{cls}">n/a</td>')
            elif isinstance(cell, int | float) and not isinstance(cell, bool):
                cells.append(f'<td class="num">{_esc(show(cell, col.unit))}</td>')
            else:
                text = str(cell)
                cls = ' class="wrap"' if len(text) > 48 else ""
                cells.append(f"<td{cls}>{_esc(text)}</td>")
        body.append("<tr>" + "".join(cells) + "</tr>")
    return (
        f'<div class="table"><h3>{_esc(t.title)}</h3><table><thead><tr>{head}</tr></thead>'
        f"<tbody>{''.join(body)}</tbody></table></div>"
    )


_SOURCE_SLOT = {"handle": 1, "asyncflow": 2, "worker": 3, "coordinator": 7}


def _lifecycle_svg(d: dict[str, Any]) -> str:
    """The attempt lifecycle as a fixed SVG: event ticks on a line, intervals as brackets."""
    events = d["events"]
    left, step = 70, 860 / (len(events) - 1)
    x = {e["name"]: left + i * step for i, e in enumerate(events)}
    parts = [
        '<svg class="lifecycle" viewBox="0 0 1000 350" role="img" '
        'aria-label="Lifecycle of an attempt">'
    ]
    parts.append(f'<line x1="{left}" y1="84" x2="{left + 860}" y2="84" class="lc-axis"/>')
    for i, e in enumerate(events):
        cx, slot = x[e["name"]], _SOURCE_SLOT[e["source"]]
        dy = 26 if i % 2 else 44  # stagger the names so long ones do not collide
        parts.append(f'<circle cx="{cx:.0f}" cy="84" r="7" class="lc-dot s{slot}"/>')
        parts.append(f'<text x="{cx:.0f}" y="{84 - dy}" class="lc-event">{_esc(e["name"])}</text>')
    for iv in d["intervals"]:
        x1, x2 = x[iv["from"]] + 4, x[iv["to"]] - 4
        y = 130 + 46 * iv["row"]
        cls = {"all": "lc-span", "coordinator": "lc-span lc-coord", "unmeasured": "lc-span lc-unm"}[
            iv["kind"]
        ]
        parts.append(
            f'<path d="M{x1:.0f} {y - 7} V{y} H{x2:.0f} V{y - 7}" class="{cls}"/>'
            f'<text x="{(x1 + x2) / 2:.0f}" y="{y + 16}" class="lc-label">'
            f"{_esc(iv['label'])}</text>"
        )
    for k, (key, label) in enumerate(d["sources"].items()):  # legend: two columns, two rows
        lx, ly = left + 450 * (k % 2), 306 + 26 * (k // 2)
        slot = _SOURCE_SLOT[key]
        parts.append(
            f'<circle cx="{lx}" cy="{ly - 4}" r="6" class="lc-dot s{slot}"/>'
            f'<text x="{lx + 12}" y="{ly}" class="lc-legend">{_esc(label)}</text>'
        )
    parts.append("</svg>")
    return "".join(parts)


def _figure(f: Figure, fig_id: str) -> str:
    if f.kind == "lifecycle":  # a fixed diagram, drawn here rather than by Plotly
        return (
            f'<figure><h3>{_esc(f.title)}</h3><div class="lifecycle-box">{_lifecycle_svg(f.data)}'
            f"</div><figcaption>{_esc(f.caption)}</figcaption></figure>"
        )
    payload = json.dumps({"kind": f.kind, "data": f.data}).replace("</", "<\\/")
    scroll = ' class="chart-scroll"' if f.kind == "timeline" else ""
    return (
        f'<figure><h3>{_esc(f.title)}</h3><div{scroll}><div class="chart" data-fig="{fig_id}" '
        f'role="img" aria-label="{_esc(f.title)}"></div></div>'
        f"<figcaption>{_esc(f.caption)}</figcaption>"
        f'<script type="application/json" id="{fig_id}">{payload}</script></figure>'
    )


def _section(s: Section, number: int, counter: Iterable[int], hows: _Hows) -> str:
    ids = iter(counter)
    badge = {"placeholder": "not yet measured", "not_applicable": "not applicable"}.get(s.status)
    parts = [
        f'<section id="{_esc(s.id)}" class="{_esc(s.status)}">',
        '<div class="section-head">'
        f'<span class="section-number">{number:02d}</span>'
        f"<h2>{_esc(s.title)}</h2>"
        + (f'<span class="badge">{badge}</span>' if badge else "")
        + "</div>",
        '<div class="section-body">',
        f'<p class="summary">{_esc(s.summary)}</p>',
    ]
    if s.tiles:
        parts.append('<div class="tiles">' + "".join(_tile(t, hows) for t in s.tiles) + "</div>")
    parts += [_figure(f, f"fig-{next(ids)}") for f in s.figures]
    parts += [_table(t, hows) for t in s.tables]
    parts += [f'<p class="note">{_esc(n)}</p>' for n in s.notes]
    parts.append("</div></section>")
    return "".join(parts)


_IMAGE_TYPES = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".svg": "image/svg+xml",
}


def _logos(paths: list[Path]) -> str:
    """The logos as one strip, each image embedded as a data URI (PNG, JPEG or SVG)."""
    imgs = "".join(
        f'<img src="data:{_IMAGE_TYPES[p.suffix.lower()]};base64,'
        f'{base64.b64encode(p.read_bytes()).decode()}" alt="{_esc(p.stem)}">'
        for p in paths
    )
    return f'<div class="logos">{imgs}</div>' if imgs else ""


def _plotly_script(offline: bool) -> str:
    if not offline:
        return f'<script src="{PLOTLY_CDN}"></script>'
    plotly_offline = importlib.import_module("plotly.offline")  # the ``report`` extra
    return f"<script>{plotly_offline.get_plotlyjs()}</script>"


def render_html(
    title: str,
    subtitle: str,
    sections: list[Section],
    offline: bool,
    report_format: int = 0,
    footer: str = "",
    logos: list[Path] | None = None,
    back: Link | None = None,
) -> str:
    """The report page.

    Args:
        title: The page's heading, e.g. ``Run 45161_r0 (S)`` or ``Campaign debug-overhead``.
        subtitle: One line under the heading saying what the page is.
        sections: The sections, in page order.
        offline: Embed the chart library instead of loading it from the CDN.
        report_format: The report's schema version, shown in the footer.
        footer: Where the page comes from, shown in the footer before the format.
        logos: Image files shown at the top right, embedded in the page so it stays one file.
        back: A link shown above the heading, e.g. from a run's report to its campaign.

    Returns:
        A complete HTML document.

    Raises:
        ModuleNotFoundError: If ``offline`` and the ``report`` extra (plotly) is not installed.
    """
    counter = iter(range(1, 10_000))
    nav = "".join(
        f'<a href="#{_esc(s.id)}" data-target="{_esc(s.id)}">'
        f"<span>{i:02d}</span> {_esc(s.title)}</a>"
        for i, s in enumerate(sections, start=1)
    )
    hows = _Hows()
    body = "".join(_section(s, i, counter, hows) for i, s in enumerate(sections, start=1))
    body += "".join(hows.templates) + '<div id="how-pop" role="tooltip" hidden></div>'
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">'
        f"<title>{_esc(title)} report</title><style>{_CSS}</style>{_plotly_script(offline)}</head>"
        f'<body><div class="page"><header><div class="heading">'
        + (
            f'<a class="back" href="{_esc(back.href)}" title="Works only when the whole campaign '
            f'folder is downloaded">{_esc(back.text)}</a>'
            if back
            else ""
        )
        + f"<h1>{_esc(title)}</h1><p>{_esc(subtitle)}</p></div>"
        + _logos(logos or [])
        + f'</header><nav aria-label="Report sections">{nav}</nav>{body}'
        f"<footer>{_esc(footer)} Report format {report_format}."
        "</footer>"
        f"</div><script>{_JS}</script></body></html>"
    )
