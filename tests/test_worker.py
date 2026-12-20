"""Tests for run_payload: what payload_finish records when a payload returns, raises or exits."""

import asyncio
import json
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


def test_payload_finish_reports_cpu_and_the_memory_of_its_process_tree(tmp_path: Path) -> None:
    async def fn() -> None:
        return None

    asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
    attrs = finish_attrs(tmp_path)
    assert {"cpu_user_s", "cpu_sys_s", "cpu_children_s"} <= set(attrs)
    # Sampled from the payload's start, so a warm worker's earlier tasks do not leak in.
    assert 0 < attrs["mem_start_mb"] <= attrs["mem_peak_mb"]
    assert attrs["child_names"] == [] and attrs["child_peaks_mb"] == []
    assert not any("rss" in key for key in attrs)  # no process-lifetime peak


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


def test_each_payload_records_its_position_in_its_process(tmp_path: Path) -> None:
    # A long-lived worker (Batch backend) runs several payloads: the first pays the imports.
    async def fn() -> None:
        return None

    for _ in range(2):
        asyncio.run(run_payload(fn, (), {}, attempt=ATTEMPT, ctx=ctx(tmp_path)))
    starts = [
        json.loads(line)["attrs"]
        for path in tmp_path.glob("**/*.jsonl")
        for line in path.read_text().splitlines()
        if json.loads(line)["event_type"] == "payload_start"
    ]
    first, second = (s["process_payload_index"] for s in starts)
    assert second == first + 1
