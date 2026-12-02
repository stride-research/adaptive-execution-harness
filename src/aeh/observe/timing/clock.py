"""The process's clocks: ``clock_id``, a stamp of monotonic and wall time, and the resolution.

A ``clock_id`` names one monotonic clock domain: one host since one boot. Every process on a host
shares it, so monotonic readings from different processes on one node can be subtracted. Readings
from different hosts, or from before and after a reboot, cannot.
"""

from __future__ import annotations

import functools
import re
import socket
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

_LINUX_BOOT_ID = Path("/proc/sys/kernel/random/boot_id")


@dataclass(frozen=True, config=ConfigDict(strict=True))
class Stamp:
    """When something happened, on the clocks the writer has.

    Attributes:
        clock_id: The monotonic clock domain, or None when the writer has no monotonic clock.
        t_mono: Monotonic nanoseconds on that clock, or None with it.
        t_utc: Wall-clock time, or None when the source gave none.
    """

    clock_id: str | None
    t_mono: int | None
    t_utc: datetime | None


def _boot_id() -> str:
    """Identify the current boot of this host.

    Returns:
        Linux's boot id, or on macOS the boot time in seconds.

    Raises:
        RuntimeError: If neither source is available.
    """
    if _LINUX_BOOT_ID.exists():
        return _LINUX_BOOT_ID.read_text().strip()
    try:
        out = subprocess.run(
            ["sysctl", "-n", "kern.boottime"], capture_output=True, text=True, check=True
        ).stdout
    except (OSError, subprocess.CalledProcessError) as err:
        raise RuntimeError("cannot identify this boot: no boot_id and no sysctl") from err
    match = re.search(r"sec = (\d+)", out)
    if match is None:
        raise RuntimeError(f"cannot parse kern.boottime: {out!r}")
    return f"boot-{match.group(1)}"


@functools.cache
def clock_id() -> str:
    """Name this host's monotonic clock domain, e.g. ``fortran:7a3e...``.

    Returns:
        ``<hostname>:<boot id>``, computed once per process.
    """
    return f"{socket.gethostname()}:{_boot_id()}"


def resolution_ns() -> int:
    """Report the monotonic clock's resolution, as the operating system states it.

    Returns:
        The resolution in nanoseconds (1 on Linux).
    """
    return round(time.get_clock_info("monotonic").resolution * 1e9)


def stamp() -> Stamp:
    """Read both clocks now.

    Returns:
        This host's clock_id with ``time.monotonic_ns()`` and the current UTC time.
    """
    return Stamp(clock_id(), time.monotonic_ns(), datetime.now(UTC))
