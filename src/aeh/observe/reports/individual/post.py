"""Post a run's report to Discord: report.html as a file, its message led by the verdict.

Used by ``python -m aeh.observe.reports.individual <run_dir> --discord --env-file <.env>`` at the
end of every cluster job. The webhook comes from the ``.env`` file the job names (the same one
the pipeline reads); without a webhook nothing is sent, and nothing here ever raises.

Example message, one line with the file attached::

    **PASS** run 44594_r0 (S): all 15 checks passed
"""

from __future__ import annotations

import json
from pathlib import Path

from aeh.observe.notify import discord
from aeh.observe.reports.individual.build import HTML_FILE, JSON_FILE


def message(run_dir: Path) -> str:
    """The one line posted with the report, built from ``report.json``.

    Example: ``**PASS** run 44594_r0 (S): all 15 checks passed``.
    """
    report = json.loads((Path(run_dir) / JSON_FILE).read_text())
    config = report.get("config") or "?"
    return f"**{report['verdict']}** run {report['run_id']} ({config}): {report['verdict_detail']}"


def post(run_dir: Path) -> None:
    """Post ``report.html`` with its message, if a webhook is configured. Never raises."""
    try:
        text = message(run_dir)
    except (OSError, ValueError, KeyError) as err:
        print(f"[report] no report.json to post from in {run_dir}: {err}", flush=True)
        return
    discord.send_file(Path(run_dir) / HTML_FILE, text)
