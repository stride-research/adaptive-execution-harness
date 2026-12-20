"""Tests for cost_profile, on job 44548's real files and edited copies of them.

Expected numbers were computed from the raw JSON independently of the code: payload CPU 1000.614 s,
GPU busy 14.804 + 15.758 + 14.535 + 12.449 = 57.546 s, payload seconds 787.8 over a 252 s window.
"""

import json
import shutil
from pathlib import Path

import pytest

from aeh.observe.measures.run.cost import COST_FILE, cost_profile, write_cost_profile
from aeh.observe.measures.status import Measurement, Status

RUN = Path(__file__).parent / "fixtures" / "runs" / "44548"


@pytest.fixture
def run(tmp_path: Path) -> Path:
    shutil.copytree(RUN, tmp_path / "run")
    return tmp_path / "run"


def value(m: Measurement) -> float | None:
    assert m.status is Status.MEASURED, m
    return m.value


def edit_first_gpu_finish(
    run: Path, set_to: dict[str, object] | None = None, drop: tuple[str, ...] = ()
) -> float:
    """Edit the attrs of the first GPU payload_finish; return its original gpu_busy_s."""
    for path in sorted((run / "events").glob("*.jsonl")):
        lines = path.read_text().splitlines()
        for i, line in enumerate(lines):
            row = json.loads(line)
            if row["event_type"] == "payload_finish" and "gpu_busy_s" in row["attrs"]:
                original = float(row["attrs"]["gpu_busy_s"])
                row["attrs"].update(set_to or {})
                for key in drop:
                    del row["attrs"][key]
                lines[i] = json.dumps(row)
                path.write_text("\n".join(lines) + "\n")
                return original
    raise AssertionError("no GPU payload_finish found")


def test_the_real_run(run: Path) -> None:
    p = cost_profile(run)
    assert value(p.cpu_allocated_s) == 64 * 252
    assert value(p.cpu_payloads_s) == 1000.614
    assert value(p.gpu_allocated_s) == 252.0
    assert value(p.gpu_busy_s) == 57.546
    assert value(p.gpu_idle_s) == 194.454
    assert value(p.gpu_utilization) == 0.228
    assert value(p.average_concurrency) == 3.126
    assert p.event_problems == []


def test_without_the_cgroup_file_the_whole_job_figures_are_not_collected(run: Path) -> None:
    p = cost_profile(run)  # job 44548 predates the cgroup capture
    for m in (p.cpu_job_s, p.cpu_outside_payloads_s, p.cpu_idle_s, p.cpu_utilization):
        assert m.status is Status.NOT_COLLECTED and m.value is None


def test_with_the_cgroup_file_idle_and_outside_payloads_are_measured(run: Path) -> None:
    (run / "slurm" / "cgroup_cpu.stat").write_text("usage_usec 1600614000\n")  # 1600.614 s
    p = cost_profile(run)
    assert value(p.cpu_job_s) == 1600.614
    assert value(p.cpu_outside_payloads_s) == 600.0  # 1600.614 - 1000.614
    assert value(p.cpu_idle_s) == 16128 - 1600.614
    assert value(p.cpu_utilization) == round(1600.614 / 16128, 3)


def test_without_a_slurm_capture_only_the_event_figures_remain(run: Path) -> None:
    shutil.rmtree(run / "slurm")
    p = cost_profile(run)
    assert value(p.cpu_payloads_s) == 1000.614
    assert p.allocation is None
    for m in (p.cpu_allocated_s, p.gpu_allocated_s, p.gpu_busy_s, p.average_concurrency):
        assert m.status is Status.NOT_COLLECTED and "no Slurm allocation" in str(m.reason)


def test_a_gpu_payload_without_a_reading_makes_gpu_busy_a_lower_bound(run: Path) -> None:
    lost = edit_first_gpu_finish(run, {"gpu_busy_s": None, "gpu_error": "NVML did not start"})
    p = cost_profile(run)
    assert p.gpu_busy_s.status is Status.INCOMPLETE
    assert p.gpu_busy_s.value == round(57.546 - lost, 3)  # the three readings that remain
    assert p.gpu_idle_s.status is Status.NOT_COLLECTED  # never computed from a lower bound


def test_a_run_from_before_gpu_accounting_is_not_collected_not_zero(run: Path) -> None:
    edit_first_gpu_finish(run, drop=("gpu_held_s", "gpu_busy_s", "gpu_util_pct"))
    p = cost_profile(run)
    assert p.gpu_busy_s.status is Status.NOT_COLLECTED
    assert "before GPU accounting" in str(p.gpu_busy_s.reason)


def test_a_job_without_a_gpu_has_no_gpu_figures(run: Path) -> None:
    job = run / "slurm" / "job.txt"
    job.write_text(job.read_text().replace(",gres/gpu=1", ""))
    p = cost_profile(run)
    for m in (p.gpu_allocated_s, p.gpu_busy_s, p.gpu_idle_s, p.gpu_utilization):
        assert m.status in (Status.NOT_APPLICABLE, Status.NOT_COLLECTED) and m.value is None
    assert p.gpu_allocated_s.status is Status.NOT_APPLICABLE


def test_a_torn_event_file_is_reported(run: Path) -> None:
    worker = sorted((run / "events").glob("worker-*.jsonl"))[0]
    worker.write_text(worker.read_text() + '{"event_type": "payload_fin')  # a crash mid-write
    assert cost_profile(run).event_problems == [f"{worker.name}: incomplete, unparsable lines []"]


def test_the_command_writes_cost_profile_json(run: Path) -> None:
    out = write_cost_profile(run)
    assert out == run / COST_FILE
    data = json.loads(out.read_text())
    assert data["gpu_busy_s"] == {
        "status": "measured",
        "value": 57.546,
        "unit": "s",
        "reason": None,
        "basis": None,
        "scope": "run",
    }
    assert data["allocation"] == {
        "cpus": 64,
        "gpus": 1,
        "window_s": 252.0,
        "job_cpu_s": None,
        "mem_mb": 98304.0,
        "job_memory_peak_mb": None,
        "job_oom_kills": None,
    }
