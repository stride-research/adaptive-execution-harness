# AEH

## Conventions

- Type hints everywhere they can be written.
- Google-style docstrings on functions and classes.
- A concise module docstring at the very top of every module.
- Branches carry a category prefix (`feat/...`, `refactor/...`).
- No em dashes in code, comments, docs or commit messages.
- Prefer explicit error handling over broad `try/except`.

## Run report

Every run directory (`events/`, `slurm/`, `manifest.json`) can be turned into one page:

```bash
python -m aeh.observe.reports.individual <run_dir>            # report.html (loads Plotly from a CDN) + report.json
python -m aeh.observe.reports.individual <run_dir> --offline  # embeds Plotly; needs the extra: aeh[report]
```

`report.json` holds the same content as data, with a `schema_version`, for cross-run comparisons.

Every report carries a **validation verdict** (the first Summary tile, section 10, and
`verdict` at the top of `report.json`): **PASS**, **WARN** (usable, with caveats) or **FAIL**
(broken or incomplete records, not usable as evidence). It comes from 15 checks in five gates:
trace, identity, timing, completeness and allocation (`sections/validation.py`, one `Validation`
class). `--discord --env-file <.env>` also posts report.html with a message led by the verdict.

Sections, in order: summary, environment, cost, cost by stage, timeline, concurrency, GPU per task,
stages, attempts, validation, data quality. Observation overhead needs paired runs with observation
on and off, so it is measured across a campaign, not in a single run's report.
Every configuration gets the same sections; one that does not apply to a run says so instead of
disappearing, and every value that is not plainly measured is listed in data quality with its
reason, never shown as zero.

Code: `src/aeh/observe/reports/individual/`. `data.py` loads a run once (`RunData`); each module in
`sections/` is a `build(run) -> Section` returning tiles, tables and figures as data; `render.py`
(with `reports/common/page.css` and `page.js`) draws them. **To add a section:** write a new module in
`sections/` with a `build` function and add it to `SECTIONS` in `sections/__init__.py`. If its
chart needs a new kind of drawing, add a recipe to `page.js` and its name to `Figure.kind`; bump
`SCHEMA_VERSION` in `build.py` when a section's id or a table's columns change meaning.
