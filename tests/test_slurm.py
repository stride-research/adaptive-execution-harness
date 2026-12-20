"""Tests for the Slurm capture: it writes Slurm's own text, and it never fails the job.

``scontrol`` is faked by a script on ``PATH`` that prints ``fixtures/slurm/gpu_run``: this
cluster's exact output format (Slurm 24.11.5) with job 41054's values.
"""

import os
import stat
from datetime import datetime
from pathlib import Path

import pytest

from aeh.observe.run.slurm import (
    CGROUP_FILE,
    EVENTS_FILE,
    MEMORY_FILE,
    SLURM_DIR,
    _job_cgroup_file,
    capture,
)

FIXTURES = Path(__file__).parent / "fixtures" / "slurm" / "gpu_run"


@pytest.fixture
def fake_slurm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A PATH with a fake `scontrol`, and the environment of a Slurm job; returns the run dir."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    script = bin_dir / "scontrol"
    script.write_text(
        "#!/bin/sh\n"  # scontrol show <what> ...: print the fixture for <what>
        f'case "$2" in job) cat {FIXTURES}/job.txt;; node) cat {FIXTURES}/node.txt;;\n'
        f"  partition) cat {FIXTURES}/partition.txt;;\n"
        "esac\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("SLURM_JOB_ID", "41054")
    monkeypatch.setenv("SLURM_JOB_NODELIST", "fortran")
    monkeypatch.setenv("SLURM_JOB_PARTITION", "stride-priority")
    return tmp_path / "run"


def test_start_writes_slurms_own_text_unchanged(fake_slurm: Path) -> None:
    capture(fake_slurm, "start")
    out = fake_slurm / SLURM_DIR
    assert sorted(p.name for p in out.iterdir()) == [
        "env.txt",
        "job.txt",
        "node.txt",
        "partition.txt",
    ]
    for name in ("job.txt", "node.txt", "partition.txt"):
        assert (out / name).read_text() == (FIXTURES / name).read_text()
    env = (out / "env.txt").read_text()
    assert "SLURM_JOB_ID=41054" in env and "PATH=" not in env  # only SLURM_* variables


def test_end_writes_the_scripts_exit_time(fake_slurm: Path) -> None:
    capture(fake_slurm, "end")
    stamp = (fake_slurm / SLURM_DIR / "end.txt").read_text().strip()
    assert abs((datetime.now() - datetime.fromisoformat(stamp)).total_seconds()) < 5


def test_a_failing_scontrol_call_is_recorded_and_the_others_still_run(
    fake_slurm: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLURM_JOB_PARTITION", "no-such-partition")
    script = next(p for p in os.environ["PATH"].split(os.pathsep) if Path(p, "scontrol").exists())
    Path(script, "scontrol").write_text(
        "#!/bin/sh\n"
        'if [ "$2" = partition ]; then echo "invalid partition" >&2; exit 1; fi\n'
        f"cat {FIXTURES}/job.txt\n"
    )
    capture(fake_slurm, "start")
    out = fake_slurm / SLURM_DIR
    assert (out / "job.txt").exists() and not (out / "partition.txt").exists()
    assert (
        "partition.txt: scontrol show partition no-such-partition exited 1: invalid partition"
        in (out / "errors.txt").read_text()
    )


def test_outside_slurm_the_reason_is_recorded_and_nothing_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    capture(tmp_path / "run", "start")
    assert "not running under Slurm" in (tmp_path / "run" / SLURM_DIR / "errors.txt").read_text()


def test_without_scontrol_the_reason_is_recorded_and_nothing_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLURM_JOB_ID", "41054")
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    capture(tmp_path / "run", "start")
    assert "scontrol is not installed" in (tmp_path / "run" / SLURM_DIR / "errors.txt").read_text()


def test_the_job_cgroup_is_found_above_the_step(tmp_path: Path) -> None:
    own = tmp_path / "self_cgroup"
    own.write_text("0::/system.slice/fortran_slurmstepd.scope/job_44551/step_0/user/task_0\n")
    job = tmp_path / "cg" / "system.slice" / "fortran_slurmstepd.scope" / "job_44551"
    job.mkdir(parents=True)
    (job / "cpu.stat").write_text("usage_usec 3407865\n")
    assert _job_cgroup_file("cpu.stat", own, tmp_path / "cg") == ("usage_usec 3407865\n", None)
    (job / "memory.peak").write_text("5368709120\n")
    assert _job_cgroup_file("memory.peak", own, tmp_path / "cg") == ("5368709120\n", None)


def test_outside_a_job_cgroup_the_reason_is_returned(tmp_path: Path) -> None:
    own = tmp_path / "self_cgroup"
    own.write_text("0::/user.slice/user-1000.slice/session-3.scope\n")
    text, why = _job_cgroup_file("cpu.stat", own, tmp_path)
    assert text is None and "not inside a Slurm job cgroup" in str(why)


def test_the_end_capture_records_why_the_cgroup_counter_is_missing(fake_slurm: Path) -> None:
    capture(fake_slurm, "end")  # this machine is not inside a Slurm job cgroup
    out = fake_slurm / SLURM_DIR
    assert (out / "end.txt").exists() and not (out / CGROUP_FILE).exists()
    assert not (out / MEMORY_FILE).exists() and not (out / EVENTS_FILE).exists()
    errors = (out / "errors.txt").read_text()
    assert CGROUP_FILE in errors and MEMORY_FILE in errors and EVENTS_FILE in errors
