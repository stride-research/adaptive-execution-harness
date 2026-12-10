"""Time series of resource samples: the job's GPU, and the node as context.

The samples are ``resource_sample`` events: RHAPSODY's collector reads psutil (CPU, memory, for the
whole node) and NVML (each GPU the job can see) every ``telemetry_poll_s`` seconds, and the
AsyncFlow bridge records them. They carry wall-clock time only, so every value here is on the
host's wall clock.

How a series is turned into numbers (the measurement spec: time-weighted means over covered
intervals, with coverage, cadence and maximum gap; missing intervals are never zero):

* **cadence**: the usual spacing between samples, the median spacing unless given.
* **hold**: a sample's value holds until the next sample, but for at most 1.5 cadences; beyond
  that the stretch is a **gap**, unobserved. The last sample holds one cadence, or to the window's
  end.
* **coverage**: covered seconds over window seconds.
* **max gap**: the longest stretch without a sample, counting the window's start and end.
* **mean**: busy-seconds over covered seconds. A sample of 99 % held for 30 s is 29.7
  busy-seconds; the mean is their sum divided by the seconds actually observed, never by the
  whole window.

Example (job 44256, 215 s): 8 GPU samples 30 s apart, 99 % once and 0 % otherwise. Coverage
0.992 (the 1.8 s before the first poll is unobserved), max gap 30 s, mean 13.9 %.

Caveats: NVML's ``gpu_percent`` is the share of roughly the last second in which a kernel ran on
the GPU, not the share of its capacity used, and holding it for a whole cadence is an estimate. A
GPU's ``device`` is its index as the job sees its GPUs (from 0), not the node's index: job 44256
held the node's GPU 1 and the collector reported it as 0. Mapping it back needs the Slurm capture.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from statistics import median
from typing import Literal

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.events.schema import Event, ObservationEvent, RunEvent
from aeh.observe.measures.status import Measurement, Status

_STRICT = ConfigDict(strict=True)

# A value holds until the next sample, up to this many cadences; past it the stretch is a gap.
HOLD_CADENCES = 1.5

NODE_NOTE = (
    "NODE LEVEL: measures the whole node, other users' jobs included. Context only, not "
    "attributable to this run; the run's own CPU use is in the workers' payload_finish events."
)
GPU_NOTE = (
    "JOB GPU: a GPU Slurm gave this job exclusively, so attributable to the run. The device is "
    "its index as the job sees it, not the node's."
)

Window = tuple[datetime, datetime]


@dataclass(frozen=True, config=_STRICT)
class SamplePoint:
    """One sample: when, and the value read."""

    t: datetime
    value: float


@dataclass(frozen=True, config=_STRICT)
class SampleSeries:
    """A resource's samples over a window, and how well they cover it.

    Attributes:
        level: ``job_gpu`` (the job's own GPU, attributable) or ``node`` (the whole node, context
            only, not attributable).
        attributable: Whether the values belong to this run alone.
        note: What the level means, in words, for anyone reading the series.
        node: The node the samples are from.
        device: The GPU index as the job sees it; None for node series.
        field: What was sampled, e.g. ``gpu_percent`` or ``cpu_percent``.
        points: The samples inside the window, in time order.
        window_s: The window's length.
        cadence_s: The spacing used for holding values; None if it could not be known.
        max_gap_s: The longest stretch without a sample, window start and end included.
        covered_s: Seconds the samples cover.
        coverage: ``covered_s`` over ``window_s``.
        mean: The time-weighted mean over covered seconds, in percent, on the wall clock.
    """

    level: Literal["job_gpu", "node"]
    attributable: bool
    note: str
    node: str | None
    device: int | None
    field: str
    points: tuple[SamplePoint, ...]
    window_s: float
    cadence_s: float | None
    max_gap_s: float
    covered_s: float
    coverage: float
    mean: Measurement


def run_window(events: Iterable[Event]) -> Window | None:
    """The run's window: ``run_started`` to ``run_ended``, on the wall clock.

    Args:
        events: The run's events.

    Returns:
        ``(start, end)``, or None if either event or its wall time is missing.
    """
    times: dict[RunEvent, datetime] = {}
    for ev in events:
        if isinstance(ev.event_type, RunEvent) and ev.t_utc is not None:
            times[ev.event_type] = ev.t_utc
    if RunEvent.RUN_STARTED not in times or RunEvent.RUN_ENDED not in times:
        return None
    return times[RunEvent.RUN_STARTED], times[RunEvent.RUN_ENDED]


def gpu_series(
    events: Iterable[Event],
    gpu: int,
    window: Window,
    cadence_s: float | None = None,
    node: str | None = None,
) -> SampleSeries:
    """The job's GPU utilization over the window. Attributable: the GPU is the job's alone.

    Args:
        events: The run's events; only ``per_gpu`` resource samples of this GPU are used.
        gpu: The GPU's index as the job sees it (the collector's ``gpu_id``).
        window: The time to cover, usually ``run_window(events)``.
        cadence_s: The sampling interval (``telemetry_poll_s``); inferred if None.
        node: The node, if samples from several nodes are present.

    Returns:
        The series, with ``level="job_gpu"``.

    Raises:
        ValueError: If the window is empty, or samples span several nodes and none is named.
    """
    chosen = [ev for ev in _samples(events, "per_gpu", node) if ev.attrs.get("af.gpu_id") == gpu]
    return _series(chosen, "gpu_percent", window, cadence_s, "job_gpu", gpu)


def node_series(
    events: Iterable[Event],
    field: Literal["cpu_percent", "memory_percent"],
    window: Window,
    cadence_s: float | None = None,
    node: str | None = None,
) -> SampleSeries:
    """The WHOLE NODE's CPU or memory use over the window. NODE LEVEL: not attributable.

    The values include every job on the node, other users' included: on job 44256, 64 busy CPUs
    of a 512-CPU node read about 1.3 %. Use it as context for the run, never as the run's own use.

    Args:
        events: The run's events; only ``per_node`` resource samples are used.
        field: ``cpu_percent`` or ``memory_percent``.
        window: The time to cover, usually ``run_window(events)``.
        cadence_s: The sampling interval (``telemetry_poll_s``); inferred if None.
        node: The node, if samples from several nodes are present.

    Returns:
        The series, with ``level="node"`` and ``attributable=False``.

    Raises:
        ValueError: If the window is empty, or samples span several nodes and none is named.
    """
    return _series(_samples(events, "per_node", node), field, window, cadence_s, "node", None)


def _samples(events: Iterable[Event], scope: str, node: str | None) -> list[Event]:
    """Resource samples of one scope, from one node.

    Raises:
        ValueError: If they span several nodes and ``node`` is None.
    """
    chosen = [
        ev
        for ev in events
        if ev.event_type is ObservationEvent.RESOURCE_SAMPLE
        and ev.attrs.get("af.resource_scope") == scope
        and (node is None or ev.node == node)
    ]
    nodes = {ev.node for ev in chosen}
    if len(nodes) > 1:
        raise ValueError(
            f"samples come from {len(nodes)} nodes {sorted(map(str, nodes))}: name one"
        )
    return chosen


def _series(
    samples: list[Event],
    field: str,
    window: Window,
    cadence_s: float | None,
    level: Literal["job_gpu", "node"],
    device: int | None,
) -> SampleSeries:
    """Build a series from samples already chosen: points, cadence, holds, coverage, mean."""
    start, end = window
    window_s = (end - start).total_seconds()
    if window_s <= 0:
        raise ValueError(f"the window must be positive, got {window_s} s")

    # 1. The points: samples inside the window that carry a number for this field.
    points = sorted(
        (
            SamplePoint(t=ev.t_utc, value=float(value))
            for ev in samples
            if ev.t_utc is not None
            and start <= ev.t_utc <= end
            and isinstance(value := ev.attrs.get(f"af.{field}"), int | float)
            and not isinstance(value, bool)
        ),
        key=lambda p: p.t,
    )
    times = [p.t for p in points]

    # 2. The cadence: given, or the median spacing (needs two samples).
    spacings = [(b - a).total_seconds() for a, b in zip(times, times[1:], strict=False)]
    cadence = cadence_s if cadence_s is not None else (median(spacings) if spacings else None)

    # 3. The longest stretch without a sample, counting the window's edges.
    edges = [start, *times, end]
    max_gap_s = max((b - a).total_seconds() for a, b in zip(edges, edges[1:], strict=False))

    # 4. Each value holds to the next sample, up to HOLD_CADENCES; the last holds one cadence.
    covered_s = busy = 0.0
    if cadence is not None:
        for i, point in enumerate(points):
            until = point.t.timestamp() + cadence
            if i + 1 < len(points):
                gap = (points[i + 1].t - point.t).total_seconds()
                if gap <= HOLD_CADENCES * cadence:
                    until = points[i + 1].t.timestamp()
            held = min(until, end.timestamp()) - point.t.timestamp()
            covered_s += held
            busy += point.value * held

    # 5. The mean over covered seconds only; nothing covered is not_collected, never zero.
    if covered_s > 0:
        mean = Measurement(Status.MEASURED, busy / covered_s, "%", basis="wall_clock", scope="run")
    elif not points:
        mean = Measurement(
            Status.NOT_COLLECTED, reason=f"no {field} sample in the window", scope="run"
        )
    else:
        mean = Measurement(
            Status.NOT_COLLECTED,
            reason="a single sample and no cadence given: nothing to hold it for",
            scope="run",
        )

    return SampleSeries(
        level=level,
        attributable=level == "job_gpu",
        note=GPU_NOTE if level == "job_gpu" else NODE_NOTE,
        node=samples[0].node if samples else None,
        device=device,
        field=field,
        points=tuple(points),
        window_s=window_s,
        cadence_s=cadence,
        max_gap_s=max_gap_s,
        covered_s=covered_s,
        coverage=covered_s / window_s,
        mean=mean,
    )
