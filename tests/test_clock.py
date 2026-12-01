"""Tests for the process clock: clock_id, stamp and resolution."""

import time
from datetime import UTC

from aeh.observe.timing.clock import clock_id, resolution_ns, stamp


def test_clock_id_names_host_and_boot_and_is_stable() -> None:
    host, _, boot = clock_id().partition(":")
    assert host and boot
    assert clock_id() == clock_id()


def test_stamp_reads_both_clocks() -> None:
    first, second = stamp(), stamp()
    assert first.clock_id == clock_id()
    assert first.t_mono is not None and second.t_mono is not None
    assert second.t_mono >= first.t_mono
    assert first.t_utc is not None and first.t_utc.tzinfo is UTC
    assert abs(first.t_mono - time.monotonic_ns()) < 10**9


def test_resolution_is_a_positive_number_of_nanoseconds() -> None:
    assert resolution_ns() >= 1
