"""Validation: can this run's numbers count as evidence? One verdict, from five gates of checks.

The measurement spec's acceptance gates, kept thin: the checks read what the report already
loaded. Each passes, warns (usable, with a caveat) or fails (the records are broken or
incomplete); the verdict is the worst result, PASS, WARN or FAIL. Comparisons (S against A) use
only PASS and WARN runs, and ``report.json`` carries the verdict at its top so scripts can filter
many runs without opening them. Gaps that do not apply to a configuration (the Coordinator's
phases in S and A) never count against a run.

Usage::

    v = Validation(run)
    v.verdict    # "PASS"
    v.summary    # "all 16 checks passed"
    v.section()  # section 10 of the report

Example: a job killed mid-fold leaves payload starts without finishes, so "every payload start has
a finish" fails and the verdict is FAIL; a run from before the cgroup capture only warns, because
its whole-job CPU is unknown but its timings are sound.
"""

from __future__ import annotations

from typing import Literal

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.events.schema import Outcome, RunEvent, Source, TaskEvent
from aeh.observe.reports.common.section import Column, How, Section, Table, TableCell, Tile
from aeh.observe.reports.individual.data import RunData

Result = Literal["pass", "warn", "fail"]
Verdict = Literal["PASS", "WARN", "FAIL"]

_AEH_SOURCES = (Source.HANDLE, Source.WORKER, Source.DRIVER)  # events on a monotonic clock
_LISTED = 5  # names listed in a detail before "and N more"


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Check:
    """One check: its gate, what it checks, its result, and what was found."""

    gate: str
    name: str
    result: Result
    detail: str


def _check(gate: str, name: str, problems: list[str], ok: str, severity: Result = "fail") -> Check:
    """A check that passes when ``problems`` is empty; otherwise it gets ``severity``.

    Args:
        gate: The gate it belongs to.
        name: What it checks.
        problems: What was found wrong; empty means the check passed.
        ok: The detail shown when it passed, e.g. ``all 24 tasks``.
        severity: ``fail`` (the run is not usable) or ``warn`` (usable, with a caveat).

    Returns:
        The check, its detail listing the problems (at most ``_LISTED``, then "and N more").
    """
    if not problems:
        return Check(gate, name, "pass", ok)
    listed = ", ".join(problems[:_LISTED])
    more = f", and {len(problems) - _LISTED} more" if len(problems) > _LISTED else ""
    return Check(gate, name, severity, listed + more)


def _name(task_id: object) -> str:
    return str(task_id).removeprefix("t-")


class Validation:
    """Every check of one run, and the verdict they lead to.

    Attributes:
        checks: The checks, gate by gate: trace, identity, timing, completeness, allocation.
    """

    def __init__(self, run: RunData) -> None:
        """Run every check on ``run``."""
        self._run = run
        self.checks: list[Check] = [
            *self._trace(),
            *self._identity(),
            *self._timing(),
            *self._completeness(),
            *self._allocation(),
        ]

    @property
    def verdict(self) -> Verdict:
        """The worst result: FAIL if any check fails, else WARN if any warns, else PASS."""
        results = {c.result for c in self.checks}
        return "FAIL" if "fail" in results else "WARN" if "warn" in results else "PASS"

    @property
    def summary(self) -> str:
        """One line: what failed (or else what warned), or that every check passed."""
        failures = [c for c in self.checks if c.result == "fail"]
        warnings = [c for c in self.checks if c.result == "warn"]
        reported = failures or warnings  # the failures if any, else the warnings
        if not reported:
            return f"all {len(self.checks)} checks passed"
        first = "; ".join(f"{c.name}: {c.detail}" for c in reported[:3])
        rest = f"; and {len(reported) - 3} more" if len(reported) > 3 else ""
        return first + rest

    @property
    def how(self) -> How:
        """How the verdict was reached, for its hover."""
        n = {r: sum(c.result == r for c in self.checks) for r in ("pass", "warn", "fail")}
        return How(
            "the worst result of the validation checks",
            f"{n['pass']} passed, {n['warn']} warned, {n['fail']} failed",
            definition="PASS: usable as evidence. WARN: usable, with caveats. FAIL: broken or "
            "incomplete records, excluded from comparisons.",
        )

    def section(self) -> Section:
        """Section 10: the verdict as a tile, and one row per check."""
        rows: list[list[TableCell]] = [
            [c.gate, c.name, c.result.upper(), c.detail] for c in self.checks
        ]
        return Section(
            id="validation",
            title="Validation",
            status="shown",
            summary=(
                "Whether this run's records are complete and consistent enough to count as "
                "evidence. FAIL: broken or incomplete records, excluded from comparisons. WARN: "
                "usable, with the caveats listed. PASS: every check passed. Gaps that do not "
                "apply to this configuration never count against the run."
            ),
            tiles=[Tile("Verdict", self.verdict, "text", self.summary, self.how)],
            tables=[
                Table(
                    "Checks",
                    [Column("Gate"), Column("Check"), Column("Result"), Column("Detail")],
                    rows,
                )
            ],
        )

    # ---- the five gates ------------------------------------------------------------------
    def _trace(self) -> list[Check]:
        run = self._run
        return [
            _check(
                "trace",
                "event files read completely",
                run.event_problems,
                f"{len(run.events)} events read",
            ),
            _check(
                "trace",
                "tasks rebuild without breaking lifecycle rules",
                [run.trace_error] if run.trace_error else [],
                f"{len(run.tasks)} tasks rebuilt; event order respected",
            ),
        ]

    def _identity(self) -> list[Check]:
        m = self._run.manifest or {}
        checkouts = m.get("versions", {}).get("checkouts", {})
        repos = ("aeh", "cnio_usecase")
        unrecorded = [r for r in repos if checkouts.get(r, {}).get("sha") in (None, "none")]
        dirty = [r for r in repos if r not in unrecorded and checkouts[r].get("state") != "clean"]
        shas = ", ".join(f"{r} {checkouts[r]['sha'][:10]}" for r in repos if r not in unrecorded)
        config = self._run.config_used
        return [
            _check(
                "identity",
                "manifest present with a configuration letter",
                [] if m.get("config") else ["manifest.json missing or without a configuration"],
                f"configuration {m.get('config')}",
            ),
            _check(
                "identity",
                "AEH and cnio_usecase commits recorded",
                [f"no commit for {r}" for r in unrecorded],
                shas,
            ),
            _check(
                "identity",
                "AEH and cnio_usecase checkouts clean",
                [f"uncommitted changes in {r}" for r in dirty],
                "both clean",
                severity="warn",
            ),
            _check(
                "identity",
                "config.used.json present",
                [] if config is not None else ["missing: the run's parameters are unknown"],
                f"{len(config.get('science', {}))} science, {len(config.get('run', {}))} run "
                "parameters"
                if config and "science" in config
                else f"{len(config or {})} parameters",
                severity="warn",
            ),
        ]

    def _timing(self) -> list[Check]:
        events = self._run.events
        starts = sum(e.event_type is RunEvent.RUN_STARTED for e in events)
        ends = sum(e.event_type is RunEvent.RUN_ENDED for e in events)
        clocks = sorted({str(e.clock_id) for e in events if e.source in _AEH_SOURCES})
        return [
            _check(
                "timing",
                "run_started and run_ended recorded once each",
                []
                if (starts, ends) == (1, 1)
                else [f"{starts} run_started, {ends} run_ended (the run never ended?)"],
                "both recorded",
            ),
            _check(
                "timing",
                "AEH events on one monotonic clock",
                [] if len(clocks) == 1 and clocks[0] != "None" else [f"clocks: {clocks}"],
                f"clock {clocks[0] if clocks else 'none'}",
            ),
        ]

    def _completeness(self) -> list[Check]:
        run = self._run
        ends = [e for e in run.events if e.event_type is RunEvent.RUN_ENDED]
        outcome = str(ends[0].attrs.get("outcome")) if ends else "never ended"
        last = [(t, t.attempts[max(t.attempts)]) for t in run.tasks if t.attempts]
        return [
            _check(
                "completeness",
                "the run completed",
                [] if outcome == Outcome.COMPLETED.value else [f"outcome: {outcome}"],
                "outcome: completed",
            ),
            _check(
                "completeness",
                "every task reached terminal",
                [_name(t.id) for t, a in last if TaskEvent.TERMINAL not in a.aeh_lifecycle],
                f"all {len(run.tasks)} tasks",
            ),
            _check(
                "completeness",
                "every payload start has a finish",
                [
                    f"{_name(t.id)} (attempt {k})"
                    for t in run.tasks
                    for k, a in t.attempts.items()
                    if TaskEvent.PAYLOAD_START in a.aeh_lifecycle
                    and TaskEvent.PAYLOAD_FINISH not in a.aeh_lifecycle
                ],
                "all payloads finished",
            ),
            _check(
                "completeness",
                "no task failed",
                [_name(t.id) for t, a in last if a.outcome is Outcome.FAILED],
                "none failed",
                severity="warn",
            ),
        ]

    def _allocation(self) -> list[Check]:
        run, a = self._run, self._run.allocation
        gpu_finishes = [
            (t, x.aeh_lifecycle[TaskEvent.PAYLOAD_FINISH])
            for t in run.tasks
            if t.created is not None and t.created.attrs.get("resource") == "gpu"
            for x in t.attempts.values()
            if TaskEvent.PAYLOAD_FINISH in x.aeh_lifecycle
        ]
        cgroup_ok = a is not None and a.job_cpu_s is not None
        kills = a.job_oom_kills if a else None
        limit = f"{a.mem_mb / 1024:.0f} GiB " if a and a.mem_mb else ""
        if kills is None:  # not captured: unknown, so a warning, never a pass
            memory = _check(
                "allocation",
                "no process killed for memory",
                ["memory.events not captured: kills at the memory limit are unknown"],
                "",
                severity="warn",
            )
        else:  # a stage may catch its process's death and go on, so a kill can hide in a PASS
            memory = _check(
                "allocation",
                "no process killed for memory",
                [
                    f"the kernel killed {kills} process(es) at the {limit}memory limit (oom_kill):"
                    " the run may have done less work than asked"
                ]
                if kills
                else [],
                "0 killed (memory.events)",
            )
        return [
            _check(
                "allocation",
                "Slurm allocation readable",
                [] if a else [f"unreadable: {run.allocation_error}"],
                f"{a.cpus} CPUs, {a.gpus} GPUs, {a.window_s:.0f} s" if a else "",
            ),
            _check(
                "allocation",
                "whole-job CPU captured (cgroup)",
                [] if cgroup_ok else ["missing: CPU used outside tasks and idle CPU are unknown"],
                f"{a.job_cpu_s:,.1f} CPU-s" if a and a.job_cpu_s is not None else "",
                severity="warn",
            ),
            _check(
                "allocation",
                "every GPU task has a GPU reading",
                [
                    _name(t.id)
                    for t, f in gpu_finishes
                    if not isinstance(f.attrs.get("gpu_busy_s"), int | float)
                ],
                f"all {len(gpu_finishes)} GPU payloads" if gpu_finishes else "no GPU task",
                severity="warn",
            ),
            memory,
        ]


def build(run: RunData) -> Section:
    """Section 10, for the report's ``SECTIONS`` list."""
    return Validation(run).section()
