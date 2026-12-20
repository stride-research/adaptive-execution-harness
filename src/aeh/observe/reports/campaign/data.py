"""Everything a campaign comparison reads: campaign.json, and a few files from each run's folder.

Per run: ``wall_s.txt`` (the measurement), ``manifest.json`` (its configuration letter),
``config.used.json`` (whether it observed), ``slurm/cgroup_memory.events`` (processes killed at
the memory limit, captured with observation on or off) and, for observing runs, ``report.json``
(the validator's verdict). A run that cannot count is kept, with the reason it is excluded, so the
page shows every run the campaign submitted.

Example row of campaign.json, as written by cnio_usecase's ``e2e/campaign.py``::

    {"job": "45377", "configuration": "S", "params": "e2e/.../config.debug.json",
     "observe": true, "rep": 1, "results": "/home/.../results/45377_r0", ...}
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.run.allocation import oom_kills


@dataclass(frozen=True, config=ConfigDict(strict=True))
class CampaignRun:
    """One run of a campaign: what the campaign meant, what the run recorded, and if it counts.

    Attributes:
        job: The Slurm job id, e.g. ``45377``.
        run_id: The results folder's name, e.g. ``45377_r0``.
        results: The run's results folder.
        configuration: S, A, H, D or G, as the campaign submitted it.
        params: The parameter file the campaign gave it.
        observe: Whether the campaign meant it to observe.
        rep: Its repetition number, from 1.
        wall_s: ``wall_s.txt``, or None if missing.
        manifest_letter: The configuration letter in its ``manifest.json``, or None.
        config_observe: ``observe`` in its ``config.used.json`` (true when the key is absent),
            or None if the file is missing.
        verdict: The validator's verdict in its ``report.json`` (observing runs only), or None.
        oom_kills: Processes the kernel killed at the job's memory limit, or None if
            ``memory.events`` was not captured.
        excluded: Why it does not count, or None if it does.
    """

    job: str
    run_id: str
    results: Path
    configuration: str
    params: str
    observe: bool
    rep: int
    wall_s: float | None
    manifest_letter: str | None
    config_observe: bool | None
    verdict: str | None
    oom_kills: int | None
    excluded: str | None


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Campaign:
    """A campaign: its spec and every run it submitted, in submission order."""

    name: str
    path: Path
    spec: dict[str, Any]
    runs: list[CampaignRun]


def _json(path: Path) -> dict[str, Any] | None:
    return json.loads(path.read_text()) if path.is_file() else None


def _why_excluded(
    row: dict[str, Any],
    wall_s: float | None,
    letter: str | None,
    config_observe: bool | None,
    verdict: str | None,
    kills: int | None,
) -> str | None:
    """The first reason a run cannot count, or None."""
    if wall_s is None:
        return "no wall_s.txt: the run did not finish"
    if kills:  # checked for observation-off runs too, which have no verdict
        return f"the kernel killed {kills} process(es) at the memory limit: less work, maybe"
    if letter != row["configuration"]:
        return f"manifest says configuration {letter}, campaign says {row['configuration']}"
    if config_observe is not row["observe"]:
        return f"ran with observe {config_observe}, campaign says {row['observe']}"
    if row["observe"] and verdict is None:
        return "observing run without report.json"
    if verdict == "FAIL":
        return "validation verdict FAIL"
    return None


def load_run(row: dict[str, Any], results_root: Path | None = None) -> CampaignRun:
    """Read one row of campaign.json and the files in its run's folder.

    Args:
        row: The row.
        results_root: Where the run folders are, when not at the paths campaign.json recorded
            (e.g. copied from the cluster); each run is then ``results_root / <job>_r0``.

    Returns:
        The run.
    """
    recorded = Path(row["results"])
    results = results_root / recorded.name if results_root else recorded
    wall_file = results / "wall_s.txt"
    wall_s = float(wall_file.read_text().strip()) if wall_file.is_file() else None
    manifest = _json(results / "manifest.json") or {}
    used = _json(results / "config.used.json")
    # Since 2026-12-13 config.used.json has science, run and deployment sections; observe is in run.
    config_observe = bool(used.get("run", used).get("observe", True)) if used is not None else None
    report = _json(results / "report.json") or {}
    letter, verdict = manifest.get("config"), report.get("verdict")
    kills = oom_kills(results)
    return CampaignRun(
        job=str(row["job"]),
        run_id=results.name,
        results=results,
        configuration=row["configuration"],
        params=row["params"],
        observe=row["observe"],
        rep=row["rep"],
        wall_s=wall_s,
        manifest_letter=letter,
        config_observe=config_observe,
        verdict=verdict,
        oom_kills=kills,
        excluded=_why_excluded(row, wall_s, letter, config_observe, verdict, kills),
    )


def load_campaign(path: Path, results_root: Path | None = None) -> Campaign:
    """Read ``campaign.json`` and every run it lists.

    Args:
        path: The campaign's ``campaign.json``.
        results_root: See ``load_run``.

    Returns:
        The campaign.

    Raises:
        FileNotFoundError: If ``path`` does not exist.
    """
    data = json.loads(Path(path).read_text())
    spec = data["spec"]
    return Campaign(
        name=spec["name"],
        path=Path(path),
        spec=spec,
        runs=[load_run(row, results_root) for row in data["runs"]],
    )
