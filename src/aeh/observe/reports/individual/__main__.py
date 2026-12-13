"""Command line for one run's report.

``python -m aeh.observe.reports.individual <run_dir> [--offline] [--discord --env-file F]``
"""

from __future__ import annotations

import argparse
from pathlib import Path

from aeh.observe.notify.discord import load_env_file
from aeh.observe.reports.individual.build import write_report
from aeh.observe.reports.individual.post import post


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
    args = parser.parse_args()
    for path in write_report(args.run_dir, offline=args.offline):
        print(f"wrote {path}")
    if args.discord:
        if args.env_file:
            load_env_file(args.env_file)
        post(args.run_dir)


if __name__ == "__main__":
    main()
