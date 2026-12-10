"""A fake NVML: GPUs, the processes running on them, and their accounting records.

The processes are real ones the test starts, so ``gpu_busy``'s parent check runs for real.
"""

from types import SimpleNamespace

import pynvml
import pytest

from aeh.observe.sources import gpu as gpu_module


class FakeNVML:
    """Installs itself in place of the NVML calls ``gpu_busy`` makes.

    Attributes:
        running: Per GPU, the process ids the GPU reports as running.
        records: Accounting records, ``(gpu, pid) -> (time_ms, gpu_utilization_pct)``.
        inits: Calls to ``nvmlInit``.
        shutdowns: Calls to ``nvmlShutdown``.
        fail_listing: Make the running-process query raise.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, gpus: int = 1) -> None:
        self.running: dict[int, set[int]] = {i: set() for i in range(gpus)}
        self.records: dict[tuple[int, int], tuple[int, int]] = {}
        self.inits = 0
        self.shutdowns = 0
        self.fail_listing = False
        monkeypatch.setattr(gpu_module, "POLL_S", 0.02)
        for name in (
            "nvmlInit",
            "nvmlShutdown",
            "nvmlDeviceGetCount",
            "nvmlDeviceGetHandleByIndex",
            "nvmlDeviceGetComputeRunningProcesses",
            "nvmlDeviceGetAccountingStats",
        ):
            monkeypatch.setattr(pynvml, name, getattr(self, name))

    def nvmlInit(self) -> None:
        self.inits += 1

    def nvmlShutdown(self) -> None:
        self.shutdowns += 1

    def nvmlDeviceGetCount(self) -> int:
        return len(self.running)

    def nvmlDeviceGetHandleByIndex(self, index: int) -> int:
        return index

    def nvmlDeviceGetComputeRunningProcesses(self, gpu: int) -> list[SimpleNamespace]:
        if self.fail_listing:
            raise pynvml.NVMLError(pynvml.NVML_ERROR_GPU_IS_LOST)
        return [SimpleNamespace(pid=pid) for pid in self.running[gpu]]

    def nvmlDeviceGetAccountingStats(self, gpu: int, pid: int) -> SimpleNamespace:
        if (gpu, pid) not in self.records:
            raise pynvml.NVMLError_NotFound()
        time_ms, util = self.records[(gpu, pid)]
        return SimpleNamespace(time=time_ms, gpuUtilization=util)
