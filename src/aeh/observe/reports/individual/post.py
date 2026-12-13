"""Post a run's report to Discord: report.html as a file, its message led by the verdict.

Used by ``python -m aeh.observe.reports.individual <run_dir> --discord --env-file <.env>`` at the
end of every cluster job. The webhook comes from the ``.env`` file the job names (the same one
the pipeline reads); without a webhook nothing is sent, and nothing here ever raises.

Example message::

    **PASS** Execution report, run 44594_r0 (configuration S)
    Validation: all 15 checks passed
    Download report.html and open it in a browser ...
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from aeh.observe.notify import discord
from aeh.observe.reports.individual.build import HTML_FILE, JSON_FILE


def load_env_file(path: Path) -> None:
    """Add ``KEY=VALUE`` lines of a ``.env`` file to the environment, without overriding.

    Blank lines and ``#`` comments are skipped; an ``export`` prefix and surrounding quotes are
    removed. A missing or unreadable file adds nothing.

    Args:
        path: The ``.env`` file, e.g. ``~/software/cnio_usecase/.env``; ``/dev/null`` in CI.
    """
    try:
        lines = Path(path).read_text().splitlines()
    except OSError:
        return
    for line in lines:
        line = line.strip().removeprefix("export ").strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def message(run_dir: Path) -> str:
    """The message posted with the report, built from ``report.json``."""
    report = json.loads((Path(run_dir) / JSON_FILE).read_text())
    config = report.get("config") or "unknown"
    return (
        f"**{report['verdict']}** Execution report, run {report['run_id']} "
        f"(configuration {config})\n"
        f"Validation: {report['verdict_detail']}\n"
        "Download report.html and open it in a browser (it needs internet to draw the charts; "
        "hover any number to see how it was computed). One page per run: summary, environment "
        "and configuration, cost, cost by stage, a timeline of every task, concurrency, GPU per "
        "task, stages, attempts, validation, data quality.\n"
        f"Same numbers as data: report.json in {run_dir} on the cluster."
    )


def post(run_dir: Path) -> None:
    """Post ``report.html`` with its message, if a webhook is configured. Never raises."""
    try:
        text = message(run_dir)
    except (OSError, ValueError, KeyError) as err:
        print(f"[report] no report.json to post from in {run_dir}: {err}", flush=True)
        return
    discord.send_file(Path(run_dir) / HTML_FILE, text)
