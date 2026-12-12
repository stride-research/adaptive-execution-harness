"""Validation: can this run's numbers count as evidence? One verdict, from five gates of checks.

The measurement spec's acceptance gates, kept thin: most checks read what the report already
loaded. Each check passes, warns (usable, with a caveat) or fails (the records are broken or
incomplete). The verdict is the worst result: PASS, WARN or FAIL. Comparisons (S against A) use
only PASS and WARN runs; ``report.json`` carries the verdict at its top so a script can filter
thousands of runs without opening them. Gaps that do not apply to a configuration (the
Coordinator's phases in S and A) never count against a run.

Example: a run whose job was killed mid-fold has payload starts without finishes, so
"every payload start has a finish" fails and the verdict is FAIL; a run from before the cgroup
capture only warns, because its whole-job CPU is unknown but its timings are sound.
"""

from __future__ import annotations

from typing import Literal

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.events.schema import Outcome, RunEvent, Source, TaskEvent
from aeh.observe.report.data import RunData
from aeh.observe.report.section import Column, How, Section, Table, TableCell, Tile

Result = Literal["pass", "warn", "fail"]
Verdict = Literal["PASS", "WARN", "FAIL"]

_AEH_SOURCES = (Source.HANDLE, Source.WORKER, Source.DRIVER)  # events stamped on a monotonic clock
_MAX_LISTED = 5  # names listed in a detail before "and N more"


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Check:
    """One check of one gate.

    Attributes:
        gate: ``trace``, ``identity``, ``timing``, ``completeness`` or ``allocation``.
        name: What is checked, e.g. ``every payload start has a finish``.
        result: ``pass``, ``warn`` or ``fail``.
        detail: What was found, e.g. ``2 of 24 never finished: fold_oligomer-dock1-0, ...``.
    """

    gate: str
    name: str
    result: Result
    detail: str


def _listed(names: list[str]) -> str:
    shown = ", ".join(names[:_MAX_LISTED])
    return shown + (f", and {len(names) - _MAX_LISTED} more" if len(names) > _MAX_LISTED else "")


def _label(task_id: object) -> str:
    return str(task_id).removeprefix("t-")


def _trace(run: RunData) -> list[Check]:
    return [
        Check(
            "trace",
            "event files read completely",
            "fail" if run.event_problems else "pass",
            "; ".join(run.event_problems) or f"{len(run.events)} events read",
        ),
        Check(
            "trace",
            "tasks rebuild without breaking lifecycle rules",
            "fail" if run.trace_error else "pass",
            run.trace_error or f"{len(run.tasks)} tasks rebuilt; event order respected",
        ),
    ]


def _identity(run: RunData) -> list[Check]:
    m = run.manifest
    checks = [
        Check(
            "identity",
            "manifest present with a configuration letter",
            "pass" if m and m.get("config") else "fail",
            f"configuration {m.get('config')}"
            if m and m.get("config")
            else "manifest.json missing or without a configuration",
        ),
    ]
    checkouts = (m or {}).get("versions", {}).get("checkouts", {})
    missing = [
        r
        for r in ("aeh", "cnio_usecase")
        if not checkouts.get(r, {}).get("sha") or checkouts[r]["sha"] == "none"
    ]
    dirty = [
        r
        for r in ("aeh", "cnio_usecase")
        if r not in missing and checkouts[r].get("state") != "clean"
    ]
    result: Result = "fail" if missing else "warn" if dirty else "pass"
    detail = (
        f"no commit recorded for {_listed(missing)}"
        if missing
        else f"uncommitted changes in {_listed(dirty)}"
        if dirty
        else ", ".join(f"{r} {checkouts[r]['sha'][:10]}" for r in ("aeh", "cnio_usecase"))
    )
    checks.append(
        Check("identity", "AEH and cnio_usecase commits recorded and clean", result, detail)
    )
    checks.append(
        Check(
            "identity",
            "config.used.json present",
            "pass" if run.config_used is not None else "warn",
            f"{len(run.config_used)} parameters"
            if run.config_used is not None
            else "missing: the run's parameters are unknown",
        )
    )
    return checks


def _timing(run: RunData) -> list[Check]:
    starts = [e for e in run.events if e.event_type is RunEvent.RUN_STARTED]
    ends = [e for e in run.events if e.event_type is RunEvent.RUN_ENDED]
    bounds_ok = len(starts) == 1 and len(ends) == 1
    clocks = {e.clock_id for e in run.events if e.source in _AEH_SOURCES}
    return [
        Check(
            "timing",
            "run_started and run_ended recorded once each",
            "pass" if bounds_ok else "fail",
            "both recorded"
            if bounds_ok
            else f"{len(starts)} run_started, {len(ends)} run_ended (the run never ended?)",
        ),
        Check(
            "timing",
            "AEH events on one monotonic clock",
            "pass" if len(clocks) == 1 and None not in clocks else "fail",
            f"clock {next(iter(clocks))}"
            if len(clocks) == 1 and None not in clocks
            else f"{len(clocks)} clocks: {_listed(sorted(map(str, clocks)))}",
        ),
    ]


def _completeness(run: RunData) -> list[Check]:
    ends = [e for e in run.events if e.event_type is RunEvent.RUN_ENDED]
    outcome = str(ends[0].attrs.get("outcome")) if ends else "never ended"
    not_terminal = [
        _label(t.id)
        for t in run.tasks
        if TaskEvent.TERMINAL not in t.attempts[max(t.attempts)].aeh_lifecycle
    ]
    unfinished = [
        f"{_label(t.id)} (attempt {k})"
        for t in run.tasks
        for k, a in t.attempts.items()
        if TaskEvent.PAYLOAD_START in a.aeh_lifecycle
        and TaskEvent.PAYLOAD_FINISH not in a.aeh_lifecycle
    ]
    failed = [
        _label(t.id) for t in run.tasks if t.attempts[max(t.attempts)].outcome is Outcome.FAILED
    ]
    return [
        Check(
            "completeness",
            "the run completed",
            "pass" if outcome == Outcome.COMPLETED.value else "fail",
            f"outcome: {outcome}",
        ),
        Check(
            "completeness",
            "every task reached terminal",
            "fail" if not_terminal else "pass",
            f"{len(not_terminal)} of {len(run.tasks)} did not: {_listed(not_terminal)}"
            if not_terminal
            else f"all {len(run.tasks)} tasks",
        ),
        Check(
            "completeness",
            "every payload start has a finish",
            "fail" if unfinished else "pass",
            f"{len(unfinished)} never finished: {_listed(unfinished)}"
            if unfinished
            else "all payloads finished",
        ),
        Check(
            "completeness",
            "no task failed",
            "warn" if failed else "pass",
            f"{len(failed)} failed (a real outcome, kept in the numbers): {_listed(failed)}"
            if failed
            else "none failed",
        ),
    ]


def _allocation(run: RunData) -> list[Check]:
    a = run.allocation
    gpu_attempts = [
        (t, a2)
        for t in run.tasks
        if t.created is not None and t.created.attrs.get("resource") == "gpu"
        for a2 in t.attempts.values()
        if TaskEvent.PAYLOAD_FINISH in a2.aeh_lifecycle
    ]
    unread = [
        _label(t.id)
        for t, a2 in gpu_attempts
        if not isinstance(
            a2.aeh_lifecycle[TaskEvent.PAYLOAD_FINISH].attrs.get("gpu_busy_s"), int | float
        )
    ]
    return [
        Check(
            "allocation",
            "Slurm allocation readable",
            "pass" if a else "fail",
            f"{a.cpus} CPUs, {a.gpus} GPUs, {a.window_s:.0f} s"
            if a
            else f"unreadable: {run.allocation_error}",
        ),
        Check(
            "allocation",
            "whole-job CPU captured (cgroup)",
            "pass" if a and a.job_cpu_s is not None else "warn",
            f"{a.job_cpu_s:,.1f} CPU-s"
            if a and a.job_cpu_s is not None
            else "missing: CPU used outside tasks and idle CPU are unknown",
        ),
        Check(
            "allocation",
            "every GPU task has a GPU reading",
            "warn" if unread else "pass",
            f"{len(unread)} of {len(gpu_attempts)} without: {_listed(unread)}"
            if unread
            else f"all {len(gpu_attempts)} GPU payloads"
            if gpu_attempts
            else "no GPU task",
        ),
    ]


def checks(run: RunData) -> list[Check]:
    """Every check, gate by gate."""
    return _trace(run) + _identity(run) + _timing(run) + _completeness(run) + _allocation(run)


def verdict(found: list[Check]) -> Verdict:
    """The worst result: FAIL if any check fails, else WARN if any warns, else PASS."""
    results = {c.result for c in found}
    return "FAIL" if "fail" in results else "WARN" if "warn" in results else "PASS"


def summary_line(found: list[Check]) -> str:
    """One line for the verdict: what failed or warned, or that everything passed."""
    bad = [c for c in found if c.result == "fail"] or [c for c in found if c.result == "warn"]
    if not bad:
        return f"all {len(found)} checks passed"
    return "; ".join(f"{c.name}: {c.detail}" for c in bad[:3]) + (
        f"; and {len(bad) - 3} more" if len(bad) > 3 else ""
    )


def verdict_how(found: list[Check]) -> How:
    """How the verdict was reached, for its hover."""
    count = {r: sum(c.result == r for c in found) for r in ("pass", "warn", "fail")}
    return How(
        "the worst result of the validation checks",
        f"{count['pass']} passed, {count['warn']} warned, {count['fail']} failed",
        definition="PASS: usable as evidence. WARN: usable, with caveats. FAIL: broken or "
        "incomplete records, excluded from comparisons.",
    )


def build(run: RunData) -> Section:
    """The verdict as a tile, and one row per check."""
    found = checks(run)
    v = verdict(found)
    rows: list[list[TableCell]] = [[c.gate, c.name, c.result.upper(), c.detail] for c in found]
    return Section(
        id="validation",
        title="Validation",
        status="shown",
        summary=(
            "Whether this run's records are complete and consistent enough to count as evidence. "
            "FAIL: broken or incomplete records, excluded from comparisons. WARN: usable, with the "
            "caveats listed. PASS: every check passed. Gaps that do not apply to this "
            "configuration never count against the run."
        ),
        tiles=[Tile("Verdict", v, "text", summary_line(found), verdict_how(found))],
        tables=[
            Table(
                "Checks",
                [Column("Gate"), Column("Check"), Column("Result"), Column("Detail")],
                rows,
            )
        ],
    )
