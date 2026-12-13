"""Command line for a campaign's comparison.

``python -m aeh.observe.reports.campaign <campaign.json> [--results-root DIR] [--offline]``
"""

from __future__ import annotations

import argparse
from pathlib import Path

from aeh.observe.reports.campaign.build import write_comparison


def main() -> None:
    """Write ``comparison.html`` and ``comparison.json`` next to ``campaign.json``."""
    parser = argparse.ArgumentParser(prog="python -m aeh.observe.reports.campaign")
    parser.add_argument("campaign_json", type=Path, help="the campaign's campaign.json")
    parser.add_argument(
        "--results-root", type=Path, help="where the run folders are, if copied elsewhere"
    )
    parser.add_argument(
        "--offline", action="store_true", help="embed the chart library (needs aeh[report])"
    )
    args = parser.parse_args()
    for path in write_comparison(args.campaign_json, args.results_root, args.offline):
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
