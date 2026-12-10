"""Command line: ``python -m aeh.observe.report <run_dir> [--offline]``."""

from __future__ import annotations

import argparse
from pathlib import Path

from aeh.observe.report.build import write_report


def main() -> None:
    """Write ``report.html`` and ``report.json`` for one run."""
    parser = argparse.ArgumentParser(prog="python -m aeh.observe.report")
    parser.add_argument("run_dir", type=Path, help="a run's results directory")
    parser.add_argument(
        "--offline", action="store_true", help="embed the chart library (needs aeh[report])"
    )
    args = parser.parse_args()
    for path in write_report(args.run_dir, offline=args.offline):
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
