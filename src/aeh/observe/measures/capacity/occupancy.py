"""Worker-slot occupancy: used slot-seconds over provisioned slot-seconds."""

from __future__ import annotations

from collections.abc import Iterable

from aeh.observe.measures.status import Measurement, Status
from aeh.observe.measures.utils.gap import gap
from aeh.observe.measures.utils.intervals import NS_PER_S
from aeh.observe.measures.utils.payloads import mono, one_clock, payloads
from aeh.observe.state.task import Task


def worker_slot_occupancy(
    tasks: Iterable[Task], slots: int | None, provisioned_s: float | None
) -> Measurement:
    """Share of the provisioned worker slots that held a payload.

    Definition: occupied slot-seconds divided by provisioned slot-seconds. A running payload holds
    one slot, so occupied slot-seconds are the payload seconds of every attempt, added up.
    Provisioned slot-seconds are ``slots`` times ``provisioned_s``, the time the pool existed.

    Interpretation: how busy the capacity we held was, idle time included. The denominator is what
    was provisioned, never what was used: peak concurrency is not the pool size, and a lower desired
    limit does not shrink it. Unknown capacity gives ``not_collected``; it is never guessed. More
    occupied than provisioned is ``invalid``, which means the capacity or the window is wrong. A
    ratio, usually below 1.

    Example: two 10 s payloads are 20 slot-seconds. In a 4-slot pool provisioned for 10 s that is
    20 / 40 = 0.5; provisioned for 30 s, 20 / 120 = 1/6. A single task in a known 16-slot pool is
    10 / 160, not 1.

    Args:
        tasks: The run's tasks.
        slots: How many slots were provisioned, or None if unknown.
        provisioned_s: How long they were provisioned, in seconds, or None if unknown. Its source
            (the Slurm allocation, or the backend's pool) is a separate question.

    Returns:
        The occupancy ratio, or the reason there is none. An attempt that never finished makes it an
        ``incomplete`` lower bound.
    """
    if slots is None or provisioned_s is None:
        return gap(Status.NOT_COLLECTED, "pool capacity or provisioning window unknown", "run")
    if slots <= 0 or provisioned_s <= 0:
        return gap(
            Status.INVALID, f"capacity {slots} slots for {provisioned_s} s is not positive", "run"
        )
    items = payloads(tasks)
    if not items:
        return gap(Status.NOT_COLLECTED, "no payload recorded", "run")
    clock_error = one_clock([e for p in items for e in (p.start, p.finish) if e is not None])
    if clock_error is not None:
        return gap(*clock_error, scope="run")

    occupied_s = sum(
        (mono(p.finish) - mono(p.start)) / NS_PER_S for p in items if p.finish is not None
    )
    ratio = occupied_s / (slots * provisioned_s)
    if ratio > 1:
        return gap(
            Status.INVALID,
            f"{occupied_s} occupied slot-seconds exceed {slots * provisioned_s} provisioned",
            "run",
        )
    unfinished = sum(1 for p in items if p.finish is None)
    if unfinished:
        return Measurement(
            Status.INCOMPLETE,
            ratio,
            "ratio",
            f"{unfinished} of {len(items)} attempts never finished: a lower bound",
            scope="run",
        )
    return Measurement(Status.MEASURED, ratio, "ratio", scope="run")
