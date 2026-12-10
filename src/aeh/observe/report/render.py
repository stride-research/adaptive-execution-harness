"""Turn report sections into one self-contained HTML page.

Layout and colours are fixed here; sections only supply data. Charts are drawn in the browser by
Plotly from each figure's data, with colours read from the page's CSS tokens, so they follow the
viewer's light or dark theme. The categorical slots are the reference palette's (validated for
colour-vision deficiency, light and dark); slot 0 is a neutral for idle or waiting time.
"""

from __future__ import annotations

import html
import importlib
import json
from collections.abc import Iterable
from pathlib import Path

from aeh.observe.report.section import Figure, Section, Table, Tile, show

PLOTLY_CDN = "https://cdn.jsdelivr.net/npm/plotly.js-dist-min@2.35.2/plotly.min.js"

# The page's styles and chart recipes live beside this module, as plain CSS and JavaScript.
_CSS = (Path(__file__).parent / "report.css").read_text()
_JS = (Path(__file__).parent / "report.js").read_text()


def _esc(value: object) -> str:
    return html.escape(str(value))


def _tile(t: Tile) -> str:
    return (
        f'<div class="tile"><div class="label">{_esc(t.label)}</div>'
        f'<div class="value">{_esc(show(t.value, t.unit))}</div>'
        f'<div class="detail">{_esc(t.detail)}</div></div>'
    )


def _table(t: Table) -> str:
    head = "".join(
        f'<th class="num">{_esc(c.name)}</th>' if c.unit else f"<th>{_esc(c.name)}</th>"
        for c in t.columns
    )
    body = []
    for row in t.rows:
        cells = []
        for col, cell in zip(t.columns, row, strict=False):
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


def _figure(f: Figure, fig_id: str) -> str:
    payload = json.dumps({"kind": f.kind, "data": f.data}).replace("</", "<\\/")
    scroll = ' class="chart-scroll"' if f.kind == "timeline" else ""
    return (
        f'<figure><h3>{_esc(f.title)}</h3><div{scroll}><div class="chart" data-fig="{fig_id}" '
        f'role="img" aria-label="{_esc(f.title)}"></div></div>'
        f"<figcaption>{_esc(f.caption)}</figcaption>"
        f'<script type="application/json" id="{fig_id}">{payload}</script></figure>'
    )


def _section(s: Section, number: int, counter: Iterable[int]) -> str:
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
        parts.append('<div class="tiles">' + "".join(_tile(t) for t in s.tiles) + "</div>")
    parts += [_figure(f, f"fig-{next(ids)}") for f in s.figures]
    parts += [_table(t) for t in s.tables]
    parts += [f'<p class="note">{_esc(n)}</p>' for n in s.notes]
    parts.append("</div></section>")
    return "".join(parts)


def _plotly_script(offline: bool) -> str:
    if not offline:
        return f'<script src="{PLOTLY_CDN}"></script>'
    plotly_offline = importlib.import_module("plotly.offline")  # the ``report`` extra
    return f"<script>{plotly_offline.get_plotlyjs()}</script>"


def render_html(run_id: str, config: str | None, sections: list[Section], offline: bool) -> str:
    """The report page.

    Args:
        run_id: The run's name, shown in the title.
        config: The configuration letter, shown in the title.
        sections: The sections, in page order.
        offline: Embed the chart library instead of loading it from the CDN.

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
    body = "".join(_section(s, i, counter) for i, s in enumerate(sections, start=1))
    title = f"Run {run_id}" + (f" ({config})" if config else "")
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">'
        f"<title>{_esc(title)} report</title><style>{_CSS}</style>{_plotly_script(offline)}</head>"
        f'<body><div class="page"><header><h1>{_esc(title)}</h1>'
        "<p>Execution report from AEH: allocation, use, timing and data quality of one run.</p>"
        f'</header><nav aria-label="Report sections">{nav}</nav>{body}'
        "<footer>Generated by <code>python -m aeh.observe.report</code>. Numbers come from the "
        "run's events and Slurm capture; report.json next to this page holds the same data."
        "</footer>"
        f"</div><script>{_JS}</script></body></html>"
    )
