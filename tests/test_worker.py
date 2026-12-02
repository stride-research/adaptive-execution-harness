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
