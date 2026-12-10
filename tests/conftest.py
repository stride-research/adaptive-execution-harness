"""Shared test settings: no test ever reaches a real GPU."""

from collections.abc import Iterator

import pynvml
import pytest


@pytest.fixture(autouse=True)
def no_real_gpu(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """NVML refuses to start unless a test installs ``fake_nvml.FakeNVML``."""

    def refuse() -> None:
        raise pynvml.NVMLError(pynvml.NVML_ERROR_LIBRARY_NOT_FOUND)

    monkeypatch.setattr(pynvml, "nvmlInit", refuse)
    yield
