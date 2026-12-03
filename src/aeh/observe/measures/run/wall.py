"""Wall time of the whole run."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import replace

from aeh.observe.events.schema import Event, RunEvent
from aeh.observe.measures.intervals import interval
from aeh.observe.measures.payloads import unavailable
from aeh.observe.measures.status import Measurement, Status


def run_wall_s(events: Iterable[Event]) -> Measurement:
    """Time from the start of the run to its recorded end.

    Definition: ``run_ended`` minus ``run_started``, both written by the driver (the script that
    runs the pipeline), so setup, decisions and final output handling are inside it.

    Interpretation: the run's makespan as the driver saw it. Shutdown and allocation release, if
    they happen later, are not part of it. The run's outcome is on the ``run_ended`` event. A run
    that never ended (a crash, or a time limit) is ``incomplete``, not zero.

    Example: ``run_started`` at 0.0 s and ``run_ended`` at 1832.5 s give 1832.5 s, exact (both on
    the driver's monotonic clock).

    Args:
        events: Every event of the run; only the run events are used.

    Returns:
        The wall seconds, or the reason there is none. Two starts or two ends are ``invalid``.
    """
    starts = [e for e in events if e.event_type is RunEvent.RUN_STARTED]
    ends = [e for e in events if e.event_type is RunEvent.RUN_ENDED]
    if len(starts) > 1 or len(ends) > 1:
        return unavailable(
            Status.INVALID, f"{len(starts)} run_started and {len(ends)} run_ended events", "run"
        )
    if not starts:
        return unavailable(Status.NOT_COLLECTED, "run_started was not recorded", "run")
    if not ends:
        return unavailable(
            Status.INCOMPLETE, "run_ended was not recorded: the run never reached it", "run"
        )
    return replace(interval(starts[0], ends[0]), scope="run")
