"""Command line for a campaign's comparison.

``python -m aeh.observe.reports.campaign <campaign.json> [--results-root DIR]``
``[--discord --env-file F]``
"""

from __future__ import annotations

import argparse
from pathlib import Path

from aeh.observe.notify import discord
from aeh.observe.reports.campaign.build import build_comparison, headline, write_comparison


def main() -> None:
    """Write comparison.html and comparison.json next to campaign.json; post it if asked."""
    parser = argparse.ArgumentParser(prog="python -m aeh.observe.reports.campaign")
    parser.add_argument("campaign_json", type=Path, help="the campaign's campaign.json")
    parser.add_argument(
        "--results-root", type=Path, help="where the run folders are, if copied elsewhere"
    )
    parser.add_argument("--discord", action="store_true", help="post comparison.html to Discord")
    parser.add_argument("--env-file", type=Path, help=".env file holding DISCORD_WEBHOOK_URL")
    parser.add_argument(
        "--logo", type=Path, action="append", default=[], help="image at the top right; repeatable"
    )
    args = parser.parse_args()
    html, data = write_comparison(args.campaign_json, args.results_root, args.logo)
    print(f"wrote {html}\nwrote {data}")
    if args.discord:
        if args.env_file:
            discord.load_env_file(args.env_file)
        comparison = build_comparison(args.campaign_json, args.results_root)
        discord.campaign(
            f"{comparison.campaign} finished",
            headline(comparison),
            html,
            f"Comparison of campaign {comparison.campaign}: which runs counted and why, and the "
            "observation overhead from paired on/off runs. Open it in a browser; hover any number "
            "to see how it was computed. Its links to each run's report work only if you download "
            "the whole campaign folder from the cluster, not this file alone.",
        )


if __name__ == "__main__":
    main()
