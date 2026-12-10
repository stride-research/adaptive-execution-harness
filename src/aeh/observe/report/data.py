"""Everything a report reads from a run directory, loaded once and shared by every section."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.events.reader import read_run_events
from aeh.observe.events.schema import Event, RunEvent, TaskEvent
from aeh.observe.measures.run.cost import CostProfile, cost_profile
from aeh.observe.run.allocation import Allocation, read_allocation
from aeh.observe.run.slurm import SLURM_DIR
from aeh.observe.state.rebuild import rebuild_tasks
from aeh.observe.state.task import Task


@dataclass(frozen=True, config=ConfigDict(strict=True, arbitrary_types_allowed=True))
class RunData:
    """One run, read from its directory.

    Attributes:
        run_dir: The run's results directory.
        run_id: Its name, e.g. ``44594_r0``.
        config: The configuration letter from the manifest (``S``, ``A``, ``H``, ``D``, ``G``).
        manifest: ``manifest.json``, or None if missing.
        config_used: ``config.used.json``, the pipeline configuration the run used, or None.
        slurm: The Slurm capture's text files by name (``job.txt``, ``node.txt``...).
        events: Every event of the run.
        event_problems: Event files that were cut off or had unparsable lines.
        tasks: The rebuilt tasks, in no particular order.
        allocation: What Slurm allocated, or None.
        allocation_error: Why ``allocation`` is None.
        cost: The cost profile (T25).
        t0: The run's time origin: ``run_started`` on the driver's monotonic clock.
        clock_id: The clock ``t0`` is on; events on another clock cannot be placed on the axis.
        stages: Stage names in pipeline order (by first payload start).
    """

    run_dir: Path
    run_id: str
    config: str | None
    manifest: dict[str, Any] | None
    config_used: dict[str, Any] | None
    slurm: dict[str, str]
    events: list[Event]
    event_problems: list[str]
    tasks: list[Task]
    allocation: Allocation | None
    allocation_error: str | None
    cost: CostProfile
    t0: int | None
    clock_id: str | None
    stages: list[str]

    def at(self, ev: Event | None) -> float | None:
        """Seconds from the run's start to ``ev``, or None if it is not on the run's clock."""
        if ev is None or ev.t_mono is None or self.t0 is None or ev.clock_id != self.clock_id:
            return None
        return (ev.t_mono - self.t0) / 1e9


def load_run(run_dir: Path) -> RunData:
    """Read a run directory.

    Args:
        run_dir: A run's results directory, with ``events/`` and usually ``slurm/`` and
            ``manifest.json``.

    Returns:
        The run.

    Raises:
        FileNotFoundError: If it has no events directory.
    """
    run_dir = Path(run_dir)
    run = read_run_events(run_dir / "events")
    tasks = list(rebuild_tasks(run.events).values())
    manifest_file = run_dir / "manifest.json"
    manifest = json.loads(manifest_file.read_text()) if manifest_file.exists() else None
    config_file = run_dir / "config.used.json"
    config_used = json.loads(config_file.read_text()) if config_file.exists() else None
    slurm_dir = run_dir / SLURM_DIR
    slurm = (
        {p.name: p.read_text() for p in sorted(slurm_dir.glob("*"))} if slurm_dir.is_dir() else {}
    )
    try:
        allocation, allocation_error = read_allocation(run_dir), None
    except (FileNotFoundError, ValueError) as err:
        allocation, allocation_error = None, str(err)

    started = [e for e in run.events if e.event_type is RunEvent.RUN_STARTED and e.t_mono]
    origin = started[0] if started else None
    first_start: dict[str, int] = {}
    for task in tasks:
        for attempt in task.attempts.values():
            ev = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_START)
            if task.stage is not None and ev is not None and ev.t_mono is not None:
                first_start[task.stage] = min(first_start.get(task.stage, ev.t_mono), ev.t_mono)
    return RunData(
        run_dir=run_dir,
        run_id=run_dir.name,
        config=manifest.get("config") if manifest else None,
        manifest=manifest,
        config_used=config_used,
        slurm=slurm,
        events=run.events,
        event_problems=run.problems,
        tasks=tasks,
        allocation=allocation,
        allocation_error=allocation_error,
        cost=cost_profile(run_dir),
        t0=origin.t_mono if origin else None,
        clock_id=origin.clock_id if origin else None,
        stages=sorted(first_start, key=lambda s: first_start[s]),
    )
