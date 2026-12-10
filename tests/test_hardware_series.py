"""Tests for the hardware sample series: the job's GPU (attributable) and the node (context only).

``fixtures/hardware/run_44256.jsonl`` holds job 44256's real run events and its 16 resource samples
(8 per node, 8 for the job's GPU, one poll every 30 s, the GPU at 99 % once, at 01:25:02).
"""

from datetime import UTC, datetime, timedelta
from itertools import count
from pathlib import Path
from typing import Any

import pytest

from aeh.observe.events.reader import read_events
from aeh.observe.events.schema import Event, ObservationEvent, RunEvent, Source
from aeh.observe.measures.hardware.series import gpu_series, node_series, run_window
from aeh.observe.measures.status import Status

REAL = read_events(Path(__file__).parent / "fixtures" / "hardware" / "run_44256.jsonl").events
T0 = datetime(2026, 12, 10, 1, 22, tzinfo=UTC)
_n = count()


def sample(t: float, scope: str, node: str = "fortran", **values: Any) -> Event:
    """A resource_sample ``t`` seconds after T0, as the AsyncFlow bridge records it."""
    attrs: dict[str, Any] = {"af.resource_scope": scope}
    attrs.update({f"af.{k}": v for k, v in values.items()})
    n = next(_n)
    return Event(
        event_id=f"s{n}",
        event_type=ObservationEvent.RESOURCE_SAMPLE,
        run_id="r",
        source=Source.ASYNCFLOW,
        schema_version=2,
        host="fortran",
        pid=1,
        clock_id=None,
        counter=n,
        t_mono=None,
        t_utc=T0 + timedelta(seconds=t),
        t_received=None,
        node=node,
        attrs=attrs,
    )


def window(start: float, end: float) -> tuple[datetime, datetime]:
    return T0 + timedelta(seconds=start), T0 + timedelta(seconds=end)


# ----------------------------------------------------------------------- the real run, 44256
def test_the_run_window_is_run_started_to_run_ended() -> None:
    start, end = run_window(REAL)  # type: ignore[misc]
    assert (end - start).total_seconds() == pytest.approx(214.788, abs=1e-3)


def test_job_gpu_series_of_the_real_run() -> None:
    s = gpu_series(REAL, gpu=0, window=run_window(REAL))  # type: ignore[arg-type]
    assert (s.level, s.attributable, s.device, s.field) == ("job_gpu", True, 0, "gpu_percent")
    assert len(s.points) == 8
    assert s.cadence_s == pytest.approx(30.0, abs=0.01)
    assert s.max_gap_s == pytest.approx(30.0, abs=0.01)
    # only the 1.8 s before the first poll is unobserved
    assert s.coverage == pytest.approx(0.9917, abs=1e-3)
    # 99 % held for one 30 s interval, 0 % elsewhere, over the 213 covered seconds
    assert (s.mean.status, s.mean.unit, s.mean.basis) == (Status.MEASURED, "%", "wall_clock")
    assert s.mean.value == pytest.approx(13.94, abs=0.05)


def test_node_series_of_the_real_run_says_it_is_node_level() -> None:
    s = node_series(REAL, field="cpu_percent", window=run_window(REAL))  # type: ignore[arg-type]
    assert (s.level, s.attributable, s.device) == ("node", False, None)
    assert "whole node" in s.note and "other users" in s.note
    assert s.mean.status is Status.MEASURED and 1.0 < (s.mean.value or 0) < 2.0


# --------------------------------------------------------------------------- the definitions
def test_missed_polls_are_a_gap_never_a_zero() -> None:
    # polls at 0, 30, 60, then nothing until 180: 60 to 180 is unobserved
    events = [
        sample(t, "per_gpu", gpu_id=0, gpu_percent=v)
        for t, v in [(0, 50), (30, 50), (60, 50), (180, 50)]
    ]
    s = gpu_series(events, gpu=0, window=window(0, 210))
    assert s.max_gap_s == 120.0
    # 0-30, 30-60 held; 60 holds one cadence (60-90); 180 holds to 210: 120 of 210 s covered
    assert s.covered_s == 120.0 and s.coverage == pytest.approx(120 / 210)
    assert s.mean.value == 50.0  # zero-filling would have said 50 x 120 / 210 = 28.6


def test_an_explicit_cadence_replaces_the_inferred_one() -> None:
    events = [sample(t, "per_gpu", gpu_id=0, gpu_percent=10) for t in (0, 10, 20, 30)]
    assert gpu_series(events, gpu=0, window=window(0, 40)).cadence_s == 10.0
    s = gpu_series(events, gpu=0, window=window(0, 40), cadence_s=5.0)
    assert s.cadence_s == 5.0 and s.covered_s == 20.0  # each sample now holds only 5 s


def test_samples_outside_the_window_and_of_other_gpus_are_ignored() -> None:
    events = [
        sample(-30, "per_gpu", gpu_id=0, gpu_percent=99),
        sample(0, "per_gpu", gpu_id=0, gpu_percent=20),
        sample(0, "per_gpu", gpu_id=1, gpu_percent=99),
        sample(30, "per_gpu", gpu_id=0, gpu_percent=20),
    ]
    s = gpu_series(events, gpu=0, window=window(0, 60))
    assert [p.value for p in s.points] == [20.0, 20.0] and s.mean.value == 20.0


def test_no_samples_is_not_collected_not_zero() -> None:
    s = gpu_series([], gpu=0, window=window(0, 60))
    assert s.mean.status is Status.NOT_COLLECTED and s.mean.value is None
    assert (s.coverage, s.cadence_s, s.max_gap_s) == (0.0, None, 60.0)


def test_one_sample_without_a_cadence_covers_nothing() -> None:
    s = gpu_series([sample(10, "per_gpu", gpu_id=0, gpu_percent=40)], gpu=0, window=window(0, 60))
    assert s.mean.status is Status.NOT_COLLECTED and "cadence" in (s.mean.reason or "")


def test_samples_from_two_nodes_need_the_node_named() -> None:
    events = [
        sample(0, "per_node", node="fortran", cpu_percent=1),
        sample(0, "per_node", node="julia", cpu_percent=9),
    ]
    with pytest.raises(ValueError, match="2 nodes"):
        node_series(events, field="cpu_percent", window=window(0, 30))
    assert (
        node_series(
            events, field="cpu_percent", window=window(0, 30), node="julia", cadence_s=30.0
        ).mean.value
        == 9.0
    )


def test_an_empty_window_is_refused() -> None:
    with pytest.raises(ValueError, match="window"):
        gpu_series([], gpu=0, window=window(10, 10))


def test_a_run_without_run_ended_has_no_window() -> None:
    assert run_window([e for e in REAL if e.event_type is not RunEvent.RUN_ENDED]) is None
