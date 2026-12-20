"""Tests for the memory samplers: a payload's process tree, and the job's cgroup over time."""

import json
import subprocess
import sys
from pathlib import Path

from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import AttrValue
from aeh.observe.events.sink import JsonlSink
from aeh.observe.sources.memory import JobMemoryWatch, payload_memory

# A child that holds about 200 MB for 1.5 s, then exits: like colabfold_batch, a fresh process the
# payload starts, whose peak must be attributed to that payload.
HOLD_200_MB = (
    "import time; x = bytearray(200 * 2**20); x[::4096] = b'1' * len(x[::4096]); time.sleep(1.5)"
)


def test_a_childs_peak_is_kept_after_it_exits() -> None:
    mem: dict[str, AttrValue] = {}
    with payload_memory(mem, poll_s=0.2):
        subprocess.run([sys.executable, "-c", HOLD_200_MB], check=True)
    assert mem["child_names"] and isinstance(mem["child_peaks_mb"], list)
    assert mem["child_peaks_mb"][0] >= 190  # type: ignore[operator]
    assert mem["mem_peak_mb"] >= mem["mem_start_mb"] + 190  # type: ignore[operator]
    assert "mem_error" not in mem


def test_the_fields_are_written_even_when_the_block_raises() -> None:
    mem: dict[str, AttrValue] = {}
    try:
        with payload_memory(mem, poll_s=0.2):
            raise ValueError("payload failed")
    except ValueError:
        pass
    assert isinstance(mem["mem_peak_mb"], float)


def fake_cgroup(root: Path) -> Path:
    root.mkdir()
    (root / "memory.current").write_text(f"{12 * 2**30}\n")
    (root / "memory.stat").write_text(f"anon {11 * 2**30}\nfile {2**29}\nkernel 0\nshmem {2**28}\n")
    return root


def samples(path: Path) -> list[dict]:
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert {r["event_type"] for r in rows} == {"memory_sample"}
    return [r["attrs"] for r in rows]


def test_the_job_watch_emits_the_cgroups_memory(tmp_path: Path) -> None:
    out = tmp_path / "parent.jsonl"
    watch = JobMemoryWatch(Emitter("r", JsonlSink(out).write), 0.05, fake_cgroup(tmp_path / "cg"))
    watch.start()
    watch.stop()  # the first sample is taken at start, before any wait
    first = samples(out)[0]
    assert first == {"current_mb": 12288.0, "anon_mb": 11264.0, "shmem_mb": 256.0, "file_mb": 512.0}


def test_outside_a_job_the_watch_says_why_and_stops(tmp_path: Path) -> None:
    out = tmp_path / "parent.jsonl"
    watch = JobMemoryWatch(Emitter("r", JsonlSink(out).write), 0.05)
    watch.start()  # this machine is not inside a Slurm job cgroup
    watch.stop()
    (only,) = samples(out)
    assert str(only["error"]).startswith("no job cgroup")
