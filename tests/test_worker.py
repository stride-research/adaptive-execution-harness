"""Tests for run_payload: what payload_finish records when a payload returns, raises or exits."""

import asyncio
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from aeh.handle.worker import STAGE_ERROR_MARKER, StageError, WorkerContext, run_payload

ATTEMPT = "t-fold_oligomer-dock1-3-a1"


def finish_attrs(events_dir: Path) -> dict[str, Any]:
    """The attrs of the one payload_finish this test wrote."""
    rows = [json.loads(line) for f in events_dir.glob("worker-*.jsonl") for line in f.open()]
    (finish,) = [r for r in rows if r["event_type"] == "payload_finish"]
    assert [r["event_type"] for r in rows] == ["payload_start", "payload_finish"]
    return finish["attrs"]


def ctx(tmp_path: Path) -> WorkerContext:
    return WorkerContext(run_id="r", events_dir=str(tmp_path), sys_paths=(), log_path=None)


def test_a_payload_that_returns_records_no_exception(tmp_path: Path) -> None:
    async def fn() -> str:
        return "folded"

    assert asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path))) == "folded"
    assert finish_attrs(tmp_path)["raised"] is None


def test_payload_finish_reports_cpu_and_both_memory_peaks(tmp_path: Path) -> None:
    async def fn() -> None:
        return None

    asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
    attrs = finish_attrs(tmp_path)
    assert {"cpu_user_s", "cpu_sys_s", "cpu_children_s"} <= set(attrs)
    assert attrs["rss_peak_self_mb"] > 0  # this process has some resident memory
    assert attrs["rss_peak_children_mb"] >= 0  # 0 when no child has been waited for
    assert "process_peak_rss_mb" not in attrs  # the old field mixed the two


def test_a_payload_that_raises_is_wrapped_as_a_stage_error(tmp_path: Path) -> None:
    async def fn() -> None:
        raise ValueError("bad PDB")

    with pytest.raises(StageError, match=f"{STAGE_ERROR_MARKER} ValueError: bad PDB"):
        asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
    assert finish_attrs(tmp_path)["raised"] == "ValueError"


def test_a_cancelled_payload_is_recorded_and_not_wrapped(tmp_path: Path) -> None:
    async def fn() -> None:
        await asyncio.sleep(30)

    async def scenario() -> None:
        task = asyncio.ensure_future(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
        await asyncio.sleep(0.05)  # let it start
        task.cancel()
        await task

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(scenario())
    assert finish_attrs(tmp_path)["raised"] == "CancelledError"


def test_an_exit_is_recorded_and_not_wrapped(tmp_path: Path) -> None:
    async def fn() -> None:
        raise SystemExit(3)

    with pytest.raises(SystemExit):
        asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
    assert finish_attrs(tmp_path)["raised"] == "SystemExit"


def test_memory_used_by_a_child_shows_in_the_children_peak(tmp_path: Path) -> None:
    # What ColabFold or Rosetta look like to the worker: the memory is in a process it starts.
    async def fn() -> None:
        subprocess.run(
            [sys.executable, "-c", "x = bytearray(150_000_000); x[::4096] = b'1' * len(x[::4096])"],
            check=True,
        )

    asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
    attrs = finish_attrs(tmp_path)
    assert attrs["rss_peak_children_mb"] > 100
    assert attrs["rss_peak_self_mb"] < attrs["rss_peak_children_mb"]


def test_with_observation_off_nothing_is_written_and_errors_are_not_wrapped(tmp_path: Path) -> None:
    off = WorkerContext(
        run_id="r", events_dir=str(tmp_path), sys_paths=(), log_path=None, observe=False
    )

    async def returns() -> str:
        return "folded"

    async def raises() -> None:
        raise ValueError("bad PDB")

    assert asyncio.run(run_payload(returns, (), {}, attempt=ATTEMPT, ctx=off)) == "folded"
    with pytest.raises(ValueError, match="bad PDB") as err:
        asyncio.run(run_payload(raises, (), {}, attempt=ATTEMPT, ctx=off))
    assert not isinstance(err.value, StageError)
    assert list(tmp_path.glob("worker-*.jsonl")) == []


def test_a_gpu_worker_records_its_gpu_busy_seconds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fake_nvml import FakeNVML

    FakeNVML(monkeypatch)  # a GPU with nothing running on it

    async def fn() -> None:
        return None

    asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path), uses_gpu=True))
    assert finish_attrs(tmp_path)["gpu_busy_s"] == 0.0


def test_a_cpu_worker_has_no_gpu_fields(tmp_path: Path) -> None:
    async def fn() -> None:
        return None

    asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
    assert not {"gpu_busy_s", "gpu_error"} & set(finish_attrs(tmp_path))
