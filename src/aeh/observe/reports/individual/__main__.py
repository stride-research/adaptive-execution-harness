"""Command line for one run's report.

``python -m aeh.observe.reports.individual <run_dir> [--offline] [--discord --env-file F]``
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from aeh.observe.notify import discord
from aeh.observe.reports.individual.build import write_report


def main() -> None:
    """Write ``report.html`` and ``report.json`` for one run, and optionally post it to Discord."""
    parser = argparse.ArgumentParser(prog="python -m aeh.observe.reports.individual")
    parser.add_argument("run_dir", type=Path, help="a run's results directory")
    parser.add_argument(
        "--offline", action="store_true", help="embed the chart library (needs aeh[report])"
    )
    parser.add_argument(
        "--discord", action="store_true", help="post report.html to the Discord webhook"
    )
    parser.add_argument("--env-file", type=Path, help=".env file holding DISCORD_WEBHOOK_URL")
    parser.add_argument(
        "--logo", type=Path, action="append", default=[], help="image at the top right; repeatable"
    )
    args = parser.parse_args()
    html, data = write_report(args.run_dir, offline=args.offline, logos=args.logo)
    print(f"wrote {html}\nwrote {data}")
    if args.discord:
        if args.env_file:
            discord.load_env_file(args.env_file)
        report = json.loads(data.read_text())
        verdict = discord.verdict_embed(report["verdict"], report["verdict_detail"])
        discord.send_file(html, about(data), embeds=[verdict])


def about(report_json: Path) -> str:
    """The sentence posted above the report: which run, and what the page contains."""
    report = json.loads(report_json.read_text())
    return (
        f"Execution report of run {report['run_id']} ({report.get('config') or '?'}): what the job "
        "was allocated and used, a timeline of every task, timings per stage and per attempt, and "
        "a validation verdict. Open it in a browser; hover any number to see how it was computed."
    )


if __name__ == "__main__":
    main()
