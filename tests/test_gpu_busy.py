"""Tests for gpu_busy: GPU busy-seconds of the processes a payload starts.

The GPU is faked (``fake_nvml``); the processes are real, so the parent check is the real one.
"""

import os
import subprocess
import time
from collections import Counter

import psutil
import pytest

from aeh.observe.events.schema import AttrValue
from aeh.observe.sources.gpu import gpu_busy
from fake_nvml import FakeNVML


@pytest.fixture
def nvml(monkeypatch: pytest.MonkeyPatch) -> FakeNVML:
    return FakeNVML(monkeypatch)


def child_of(pid: int) -> int:
    """The first child of ``pid``, once it exists."""
    for _ in range(200):
        kids = psutil.Process(pid).children()
        if kids:
            return kids[0].pid
        time.sleep(0.01)
    raise AssertionError(f"process {pid} started no child")


def test_a_child_on_the_gpu_is_counted(nvml: FakeNVML) -> None:
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):
        fold = subprocess.Popen(["sleep", "0.3"])  # stands in for colabfold_batch
        nvml.running[0] = {fold.pid}
        nvml.records[(0, fold.pid)] = (60_000, 14)  # held the GPU 60 s, a kernel ran 14 % of it
        fold.wait()
    assert attrs == {"gpu_held_s": 60.0, "gpu_busy_s": 8.4, "gpu_util_pct": 14.0}
    assert (nvml.inits, nvml.shutdowns) == (1, 1)


def test_a_grandchild_is_counted(nvml: FakeNVML) -> None:
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):
        shell = subprocess.Popen(["sh", "-c", "sleep 0.5; true"])  # '; true' keeps sh alive
        grandchild = child_of(shell.pid)
        nvml.running[0] = {grandchild}
        nvml.records[(0, grandchild)] = (10_000, 50)
        shell.wait()
    assert attrs == {"gpu_held_s": 10.0, "gpu_busy_s": 5.0, "gpu_util_pct": 50.0}


def test_a_process_someone_else_started_is_ignored(nvml: FakeNVML) -> None:
    stranger = os.getppid()  # on the GPU, but not started by this process
    nvml.running[0] = {stranger}
    nvml.records[(0, stranger)] = (60_000, 90)
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):
        time.sleep(0.1)
    assert attrs == {"gpu_held_s": 0.0, "gpu_busy_s": 0.0, "gpu_util_pct": None}


def test_a_process_on_two_gpus_counts_both(monkeypatch: pytest.MonkeyPatch) -> None:
    nvml = FakeNVML(monkeypatch, gpus=2)
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):
        child = subprocess.Popen(["sleep", "0.3"])
        nvml.running = {0: {child.pid}, 1: {child.pid}}
        nvml.records = {(0, child.pid): (10_000, 50), (1, child.pid): (4_000, 25)}
        child.wait()
    # held 10 + 4 = 14 s, busy 5 + 1 = 6 s; utilization from the totals, not an average of 50 and 25
    assert attrs == {"gpu_held_s": 14.0, "gpu_busy_s": 6.0, "gpu_util_pct": 42.9}


def test_no_process_on_the_gpu_is_a_measured_zero(nvml: FakeNVML) -> None:
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):
        subprocess.run(["true"], check=True)
    assert attrs == {"gpu_held_s": 0.0, "gpu_busy_s": 0.0, "gpu_util_pct": None}


def test_each_gpu_process_is_checked_once(nvml: FakeNVML, monkeypatch: pytest.MonkeyPatch) -> None:
    checked: Counter[int] = Counter()  # parent walks per process
    real_parents = psutil.Process.parents

    def counting(self: psutil.Process) -> list[psutil.Process]:
        checked[self.pid] += 1
        return real_parents(self)

    monkeypatch.setattr(psutil.Process, "parents", counting)
    stranger = os.getppid()
    nvml.running[0] = {stranger}
    with gpu_busy({}):
        time.sleep(0.3)  # about 15 looks at the GPU
    assert checked[stranger] == 1


def test_if_nvml_does_not_start_the_payload_runs_and_the_reason_is_kept() -> None:
    ran = []
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):  # conftest makes NVML refuse to start
        ran.append(True)
    assert ran == [True]
    assert (attrs["gpu_held_s"], attrs["gpu_busy_s"], attrs["gpu_util_pct"]) == (None, None, None)
    assert str(attrs["gpu_error"]).startswith("NVML did not start")


def test_a_claimed_process_without_a_record_is_not_a_silent_zero(nvml: FakeNVML) -> None:
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):
        child = subprocess.Popen(["sleep", "0.3"])
        nvml.running[0] = {child.pid}  # on the GPU, but its record is gone
        child.wait()
    assert attrs["gpu_busy_s"] is None
    assert "1 GPU process(es) have no accounting record" in str(attrs["gpu_error"])


def test_a_failing_gpu_query_is_reported_not_raised(nvml: FakeNVML) -> None:
    nvml.fail_listing = True
    attrs: dict[str, AttrValue] = {}
    with gpu_busy(attrs):
        time.sleep(0.1)
    assert attrs["gpu_busy_s"] is None
    assert str(attrs["gpu_error"]).startswith("listing GPU processes failed")


def test_the_payloads_exception_passes_through_unchanged(nvml: FakeNVML) -> None:
    attrs: dict[str, AttrValue] = {}
    with pytest.raises(ValueError, match="bad PDB"), gpu_busy(attrs):
        raise ValueError("bad PDB")
    assert attrs == {"gpu_held_s": 0.0, "gpu_busy_s": 0.0, "gpu_util_pct": None}
    assert nvml.shutdowns == 1
