"""Tests for read_allocation, on job 44548's real Slurm capture."""

import shutil
from pathlib import Path

import pytest

from aeh.observe.run.allocation import Allocation, read_allocation

RUN = Path(__file__).parent / "fixtures" / "runs" / "44548"


@pytest.fixture
def run(tmp_path: Path) -> Path:
    shutil.copytree(RUN / "slurm", tmp_path / "slurm")
    return tmp_path


def test_the_real_capture(run: Path) -> None:
    # AllocTRES=cpu=64,...,gres/gpu=1; StartTime 22:36:02; end.txt 22:40:14; no cgroup file yet
    assert read_allocation(run) == Allocation(
        cpus=64, gpus=1, window_s=252.0, job_cpu_s=None, mem_mb=98304.0, job_memory_peak_mb=None
    )


def test_the_cgroup_counter_is_the_whole_jobs_cpu(run: Path) -> None:
    (run / "slurm" / "cgroup_cpu.stat").write_text("usage_usec 3600123456\nuser_usec 1\n")
    assert read_allocation(run).job_cpu_s == 3600.123456


def test_a_job_without_a_gpu_has_zero_gpus(run: Path) -> None:
    job = run / "slurm" / "job.txt"
    job.write_text(job.read_text().replace(",gres/gpu=1", ""))
    assert read_allocation(run).gpus == 0


def test_a_missing_end_is_reported(run: Path) -> None:
    (run / "slurm" / "end.txt").unlink()
    with pytest.raises(FileNotFoundError):
        read_allocation(run)


def test_a_window_that_is_not_positive_is_refused(run: Path) -> None:
    (run / "slurm" / "end.txt").write_text("2026-12-10T22:36:02\n")
    with pytest.raises(ValueError, match="not positive"):
        read_allocation(run)


def test_a_job_file_without_alloc_tres_is_refused(run: Path) -> None:
    job = run / "slurm" / "job.txt"
    job.write_text(job.read_text().replace("AllocTRES=", "Other="))
    with pytest.raises(ValueError, match="AllocTRES"):
        read_allocation(run)


def test_the_job_memory_peak_is_read_in_megabytes(run: Path) -> None:
    (run / "slurm" / "cgroup_memory.peak").write_text(f"{12 * 2**30}\n")  # 12 GiB in bytes
    alloc = read_allocation(run)
    assert (alloc.mem_mb, alloc.job_memory_peak_mb) == (98304.0, 12288.0)


def test_the_cost_profile_reports_memory_against_the_allocation() -> None:
    from aeh.observe.measures.run.cost import cost_profile

    run = Path(__file__).parent / "fixtures" / "runs" / "44594"
    c = cost_profile(run)
    assert c.memory_allocated_mb.value == 98304.0
    assert c.memory_peak_mb.status.value == "not_collected"  # captured only from now on
    assert c.memory_peak_share.value is None


def test_kills_at_the_memory_limit_are_counted(run: Path) -> None:
    assert read_allocation(run).job_oom_kills is None  # not captured: unknown, never 0
    (run / "slurm" / "cgroup_memory.events").write_text("oom 4\noom_kill 4\noom_group_kill 0\n")
    assert read_allocation(run).job_oom_kills == 4
