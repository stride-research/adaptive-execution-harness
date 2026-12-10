"""Intervals between two events, and the order of events, under the clock discipline.

A duration is exact only between two monotonic readings of one clock domain. Readings from
different domains cannot be subtracted, and an inconsistent interval is reported ``invalid``,
never clamped to zero. Events with no monotonic clock (AsyncFlow's) fall back to wall-clock time
on one host, and the result says so in ``basis``.
"""

from __future__ import annotations

from collections import defaultdict

from aeh.observe.events.schema import Event
from aeh.observe.measures.status import Measurement, Status

# t_mono is in nanoseconds (time.monotonic_ns); dividing by this turns a difference into seconds.
NS_PER_S = 1_000_000_000


def interval(start: Event, end: Event) -> Measurement:
    """Measure the time from ``start`` to ``end``.

    Args:
        start: The earlier event.
        end: The later event.

    Returns:
        ``measured`` in seconds with ``basis="monotonic"`` when both share a clock domain;
        ``measured`` with ``basis="wall_clock"`` when either lacks a monotonic clock but both have
        wall time on the same host; ``invalid`` when the clocks differ or time runs backwards;
        ``not_collected`` when no shared clock exists.
    """
    if start.clock_id is not None and end.clock_id is not None:
        if start.clock_id != end.clock_id:
            return Measurement(
                Status.INVALID, reason=f"different clocks: {start.clock_id} and {end.clock_id}"
            )
        assert start.t_mono is not None and end.t_mono is not None  # enforced by Event
        nanos = end.t_mono - start.t_mono
        if nanos < 0:
            return Measurement(Status.INVALID, reason="end is before start on the same clock")
        return Measurement(Status.MEASURED, nanos / NS_PER_S, "s", basis="monotonic")
    if start.host != end.host or start.t_utc is None or end.t_utc is None:
        return Measurement(Status.NOT_COLLECTED, reason="no shared clock")
    seconds = (end.t_utc - start.t_utc).total_seconds()
    if seconds < 0:
        return Measurement(Status.INVALID, reason="end is before start on the wall clock")
    return Measurement(Status.MEASURED, seconds, "s", basis="wall_clock")


def order(events: list[Event]) -> dict[str, list[Event]]:
    """Group events by what can be ordered, and order each group.

    Within one clock domain events are ordered by ``(t_mono, host, pid, counter)``. Events with
    no monotonic clock are grouped per process and ordered by ``counter``. There is deliberately
    no single order across groups: different clocks do not say which came first.

    Args:
        events: Events from any number of processes and hosts.

    Returns:
        ``{clock_id: events}`` and ``{"<host>:<pid>": events}`` for events without a clock.
    """
    groups: dict[str, list[Event]] = defaultdict(list)
    for event in events:
        key = event.clock_id if event.clock_id is not None else f"{event.host}:{event.pid}"
        groups[key].append(event)
    for group in groups.values():
        if group[0].clock_id is not None:
            group.sort(key=lambda e: (e.t_mono, e.host, e.pid, e.counter))
        else:
            group.sort(key=lambda e: e.counter)
    return dict(groups)
