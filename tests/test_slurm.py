"""Tests for the Slurm allocation capture and reader.

The fixtures under ``fixtures/slurm`` are in the exact format this cluster's Slurm 24.11.5 prints
(captured 2026-12-09). ``gpu_run`` carries the values of job 41054 (64 CPUs, one rtx6000bb, no
billing weights, as on the real cluster). ``cpu_only`` is a CPU job whose partition has billing
weights set; the real cluster has none, so that path is otherwise untested.
"""

import os
import shutil
import stat
from pathlib import Path

import pytest

from aeh.observe.measures.status import Status
from aeh.observe.run.slurm import SLURM_DIR, capture, read_allocation

FIXTURES = Path(__file__).parent / "fixtures" / "slurm"


def run_dir_with(tmp_path: Path, case: str, drop: tuple[str, ...] = ()) -> Path:
    """A run directory whose slurm/ folder holds the fixture files of ``case``, minus ``drop``."""
    target = tmp_path / "run" / SLURM_DIR
    shutil.copytree(FIXTURES / case, target)
    for name in drop:
        (target / name).unlink()
    return tmp_path / "run"


# ----------------------------------------------------------------------------- reading
def test_a_gpu_run_on_fortran_is_read_in_full(tmp_path: Path) -> None:
    a = read_allocation(run_dir_with(tmp_path, "gpu_run"))
    assert (a.job_id.value, a.node.value, a.partition.value) == (
        "41054",
        "fortran",
        "stride-priority",
    )
    assert (a.cpus.value, a.cpu_unit.value, a.threads_per_core.value) == (64, "thread", 2)
    assert (a.memory_mb.value, a.memory_mb.unit) == (98304, "MB")
    assert (a.gpus.value, a.gpu_type.value, a.gpu_ids.value) == (1, "rtx6000bb", (0,))
    assert a.billing.value == 64
    assert a.provisioning_start.value == "2026-12-01T03:13:53"
    assert a.provisioning_end.value == "2026-12-01T03:18:01"
    assert (a.provisioned_s.status, a.provisioned_s.value, a.provisioned_s.unit) == (
        Status.MEASURED,
        248.0,
        "s",
    )


def test_with_no_billing_weights_the_policy_says_so_and_names_its_source(tmp_path: Path) -> None:
    policy = read_allocation(run_dir_with(tmp_path, "gpu_run")).billing_policy
    assert policy.status is Status.MEASURED
    assert "no TRESBillingWeights" in str(policy.value) and "allocated CPUs" in str(policy.value)
    assert "stride-priority" in (policy.source or "")


def test_without_the_cluster_config_no_weights_is_only_known_for_the_partition(
    tmp_path: Path,
) -> None:
    # Job 44256: scontrol show config exited 1 inside the job, so only the partition was checked.
    run = run_dir_with(tmp_path, "gpu_run", drop=("config.txt",))
    (run / SLURM_DIR / "errors.txt").write_text("config.txt: scontrol show config exited 1: \n")
    policy = read_allocation(run).billing_policy
    assert policy.status is Status.INCOMPLETE
    assert "partition" in str(policy.value)
    assert "config.txt" in (policy.reason or "")
    assert read_allocation(run).billing.value == 64  # the billed amount itself is still known


def test_billing_weights_are_recorded_as_the_policy_when_set(tmp_path: Path) -> None:
    a = read_allocation(run_dir_with(tmp_path, "cpu_only"))
    assert a.billing_policy.value == "TRESBillingWeights=CPU=1.0,Mem=0.25G,GRES/gpu=8.0"
    assert a.billing.value == 2


def test_a_cpu_only_job_has_no_gpu_by_design_not_by_accident(tmp_path: Path) -> None:
    a = read_allocation(run_dir_with(tmp_path, "cpu_only"))
    for fact in (a.gpus, a.gpu_type, a.gpu_ids):
        assert fact.status is Status.NOT_APPLICABLE and "no GPU" in (fact.reason or "")


def test_slurms_own_endtime_is_never_used_it_is_the_time_limit(tmp_path: Path) -> None:
    # job.txt says EndTime=03:43:53 (StartTime plus the 30 min limit); the run ended at 03:18:01.
    a = read_allocation(run_dir_with(tmp_path, "gpu_run"))
    assert a.provisioning_end.value == "2026-12-01T03:18:01"
    assert "script" in (a.provisioning_end.source or "")


def test_a_run_killed_before_its_exit_trap_has_an_incomplete_window(tmp_path: Path) -> None:
    a = read_allocation(run_dir_with(tmp_path, "gpu_run", drop=("end.txt",)))
    assert a.provisioning_end.status is Status.NOT_COLLECTED
    assert a.provisioned_s.status is Status.INCOMPLETE and a.provisioned_s.value is None
    assert a.provisioning_start.status is Status.MEASURED


def test_a_missing_node_file_leaves_the_cpu_unit_unknown_not_guessed(tmp_path: Path) -> None:
    a = read_allocation(run_dir_with(tmp_path, "gpu_run", drop=("node.txt",)))
    assert a.cpus.value == 64
    assert a.cpu_unit.status is Status.NOT_COLLECTED and "node.txt" in (a.cpu_unit.reason or "")


def test_no_capture_at_all_is_not_collected_everywhere(tmp_path: Path) -> None:
    a = read_allocation(tmp_path)
    assert all(f.status is Status.NOT_COLLECTED for f in a.facts().values())


def test_a_capture_error_is_given_as_the_reason(tmp_path: Path) -> None:
    run = tmp_path / "run"
    (run / SLURM_DIR).mkdir(parents=True)
    (run / SLURM_DIR / "errors.txt").write_text(
        "job.txt: not running under Slurm (no SLURM_JOB_ID)\n"
    )
    a = read_allocation(run)
    assert "not running under Slurm" in (a.cpus.reason or "")


# ----------------------------------------------------------------------------- capturing
@pytest.fixture
def fake_slurm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A PATH with a fake `scontrol` that prints the gpu_run fixtures, and a Slurm job's env."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    script = bin_dir / "scontrol"
    src = FIXTURES / "gpu_run"
    script.write_text(
        "#!/bin/sh\n"  # scontrol show <what> ...: print the fixture for <what>
        f'case "$2" in job) cat {src}/job.txt;; node) cat {src}/node.txt;;\n'
        f"  partition) cat {src}/partition.txt;; config) cat {src}/config.txt;;\n"
        "esac\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("SLURM_JOB_ID", "41054")
    monkeypatch.setenv("SLURM_JOB_NODELIST", "fortran")
    monkeypatch.setenv("SLURM_JOB_PARTITION", "stride-priority")
    return tmp_path / "run"


def test_capturing_start_and_end_gives_a_readable_allocation(fake_slurm: Path) -> None:
    capture(fake_slurm, "start")
    capture(fake_slurm, "end")
    files = sorted(p.name for p in (fake_slurm / SLURM_DIR).iterdir())
    assert files == ["config.txt", "end.txt", "env.txt", "job.txt", "node.txt", "partition.txt"]
    assert "SLURM_JOB_ID=41054" in (fake_slurm / SLURM_DIR / "env.txt").read_text()
    a = read_allocation(fake_slurm)
    assert (a.cpus.value, a.gpu_ids.value) == (64, (0,))
    assert a.provisioned_s.status is Status.MEASURED  # the real end time, from the script


def test_capture_outside_slurm_records_why_and_never_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SLURM_JOB_ID", raising=False)
    capture(tmp_path / "run", "start")
    errors = (tmp_path / "run" / SLURM_DIR / "errors.txt").read_text()
    assert "not running under Slurm" in errors


def test_capture_with_no_scontrol_records_why_and_never_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLURM_JOB_ID", "41054")
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    capture(tmp_path / "run", "start")
    assert "scontrol" in (tmp_path / "run" / SLURM_DIR / "errors.txt").read_text()
