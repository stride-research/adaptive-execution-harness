"""Memory over time: per payload (worker side) and for the whole job (parent side).

Why both: the job's ``memory.peak`` says the job reached its limit, not who used it. Pilot 463c39
(2026-12-14) had 19 of 20 runs hit ``--mem=96G`` with no way to tell from the report that eight
ColabFold predictions at 13-14 GB each were the cause; a diagnostic run had to find it.

``payload_memory`` (worker side, around every payload) samples the payload's process tree: this
worker plus every process it started. Sampling starts with the payload, so what a reused (warm)
worker ran before does not leak in, which a process-lifetime peak would (the measurement spec's
caveat). Per child it also keeps the kernel's own high-water mark (``VmHWM``), exact and spike-proof
for a child the payload started, such as ``colabfold_batch``.

``JobMemoryWatch`` (parent side, one per run) reads the job cgroup's ``memory.current`` and
``memory.stat`` every ``poll_s`` and emits them as ``memory_sample`` events: the job's true total,
``/dev/shm`` and page cache included, which per-process numbers cannot add up to.

What the numbers are not:

* RSS counts a shared page in every process that maps it, so per-payload numbers attribute memory
  to tasks; they do not add up to the job's total. ``memory_sample`` is the total.
* Sampling misses a peak shorter than ``poll_s`` in the tree total, and a child that lives less than
  ``poll_s`` entirely. A child seen at least once has its exact peak up to its last sample.
* Like the CPU figures, it assumes one payload at a time per process.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Generator
from contextlib import contextmanager, suppress
from pathlib import Path

import psutil

from aeh.observe.events.emitter import Emitter
from aeh.observe.events.schema import AttrValue, ObservationEvent, Source
from aeh.observe.run.slurm import job_cgroup_dir
from aeh.observe.timing.clock import stamp

POLL_S = 1.0  # default seconds between two samples; a run sets its own (memory_poll_s)
MB = 2**20
_STAT_KEYS = ("anon", "shmem", "file")  # memory.stat: process memory, /dev/shm, page cache


def _vm_hwm(pid: int) -> int | None:
    """A process's peak resident memory in bytes, as the kernel keeps it (``VmHWM``).

    Read from ``/proc/<pid>/status``: psutil does not expose it. None where there is no such file
    (not Linux) or the process is gone.
    """
    try:
        text = Path(f"/proc/{pid}/status").read_text()
    except OSError:
        return None
    match = re.search(r"^VmHWM:\s+(\d+) kB$", text, re.MULTILINE)
    return int(match.group(1)) * 1024 if match else None


class _Tree:
    """What one payload's process tree held: the tree's total over time, and each child's peak."""

    def __init__(self) -> None:
        self.me = psutil.Process()
        self.peak = 0  # bytes, the largest tree total sampled
        self.children: dict[int, tuple[str, int]] = {}  # pid: (name, peak bytes)

    def sample(self) -> int:
        """Look once: update the tree's peak and each child's; return the tree's total now."""
        total = self.me.memory_info().rss
        for child in self.me.children(recursive=True):
            with suppress(psutil.Error):  # it exited between listing and reading
                rss = child.memory_info().rss
                total += rss
                name, best = self.children.get(child.pid, (child.name(), 0))
                self.children[child.pid] = (name, max(best, rss, _vm_hwm(child.pid) or 0))
        self.peak = max(self.peak, total)
        return total


@contextmanager
def payload_memory(
    attrs: dict[str, AttrValue], poll_s: float = POLL_S
) -> Generator[None, None, None]:
    """Write into ``attrs`` the memory of this process and its children while the block runs.

    Fields: ``mem_start_mb`` (the tree's total at the start: a warm worker's baseline),
    ``mem_peak_mb`` (the largest total sampled during the block, start and end included), and
    ``child_names`` / ``child_peaks_mb``: every child process seen, largest peak first. A child's
    peak is the larger of its sampled RSS and the kernel's ``VmHWM``. Never raises, and never
    changes what the block raises: if memory cannot be read, the fields are None and
    ``mem_error`` says why.

    Example:
        mem: dict[str, AttrValue] = {}
        with payload_memory(mem):
            run_fold()  # starts colabfold_batch
        mem  # {"mem_start_mb": 1410.2, "mem_peak_mb": 15102.7,
             #  "child_names": ["colabfold_batch", "python"], "child_peaks_mb": [13688.0, 610.3]}

    Args:
        attrs: Receives the fields as the block ends.
        poll_s: Seconds between two samples.

    Yields:
        Nothing: the block is the payload.
    """
    errors: list[str] = []
    try:
        tree = _Tree()
        start = tree.sample()
    except psutil.Error as err:
        attrs.update(mem_start_mb=None, mem_peak_mb=None, mem_error=f"cannot read memory: {err}")
        yield
        return

    stop = threading.Event()

    def watch() -> None:
        while not stop.wait(poll_s):
            try:
                tree.sample()
            except psutil.Error as err:
                errors.append(str(err))
                return

    watcher = threading.Thread(target=watch, name="aeh-payload-memory", daemon=True)
    watcher.start()
    try:
        yield
    finally:
        stop.set()
        watcher.join()
        with suppress(psutil.Error):
            tree.sample()  # the end: a peak between the last sample and now
        ranked = sorted(tree.children.values(), key=lambda c: c[1], reverse=True)
        attrs.update(
            mem_start_mb=round(start / MB, 1),
            mem_peak_mb=round(tree.peak / MB, 1),
            child_names=[name for name, _ in ranked],
            child_peaks_mb=[round(peak / MB, 1) for _, peak in ranked],
        )
        if errors:
            attrs["mem_error"] = f"sampling stopped early: {errors[0]}"


class JobMemoryWatch:
    """The job's memory every ``poll_s``, from its cgroup, as ``memory_sample`` events.

    Each event's attrs: ``current_mb`` (``memory.current``: what counts against ``--mem``), and
    from ``memory.stat`` ``anon_mb`` (process memory), ``shmem_mb`` (``/dev/shm``, Dragon's pools)
    and ``file_mb`` (page cache). Outside a Slurm job cgroup it emits one event with ``error`` and
    stops, so the report can say why there is no timeline.

    Example:
        watch = JobMemoryWatch(emitter, poll_s=1.0)
        watch.start()
        ...  # the run
        watch.stop()
    """

    def __init__(self, emitter: Emitter, poll_s: float = POLL_S, cgroup: Path | None = None):
        """Prepare the watch; nothing is read until ``start``.

        Args:
            emitter: The parent's emitter.
            poll_s: Seconds between two samples.
            cgroup: The job's cgroup directory; found from this process when None.
        """
        self._emitter = emitter
        self._poll_s = poll_s
        self._cgroup = cgroup
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _emit(self, attrs: dict[str, AttrValue]) -> None:
        self._emitter.emit(
            event_type=ObservationEvent.MEMORY_SAMPLE,
            source=Source.DRIVER,
            stamp=stamp(),
            attrs=attrs,
        )

    def _read(self, cgroup: Path) -> dict[str, AttrValue]:
        stat = dict(line.split() for line in (cgroup / "memory.stat").read_text().splitlines())
        sample: dict[str, AttrValue] = {
            "current_mb": round(int((cgroup / "memory.current").read_text()) / MB, 1)
        }
        for key in _STAT_KEYS:
            sample[f"{key}_mb"] = round(int(stat[key]) / MB, 1) if key in stat else None
        return sample

    def start(self) -> None:
        """Sample now and then every ``poll_s`` on a background thread. Never raises."""
        cgroup, why = (self._cgroup, None) if self._cgroup else job_cgroup_dir()
        if cgroup is None:
            self._emit({"error": f"no job cgroup: {why}"})
            return

        def watch() -> None:
            while True:
                try:
                    self._emit(self._read(cgroup))
                except (OSError, ValueError, KeyError) as err:
                    self._emit({"error": f"cannot read {cgroup}: {err}"})
                    return
                if self._stop.wait(self._poll_s):
                    return

        self._thread = threading.Thread(target=watch, name="aeh-job-memory", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop sampling and wait for the thread (at most one ``poll_s``)."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
