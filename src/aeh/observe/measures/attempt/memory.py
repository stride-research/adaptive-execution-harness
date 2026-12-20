"""Payload memory: what one attempt's process tree held while its payload ran.

Read from ``payload_finish``, written by ``aeh.observe.sources.memory.payload_memory``. Sampled
every ``memory_poll_s`` from the payload's start, so a reused (warm) worker's earlier tasks do not
leak in. RSS counts a shared page in every process that maps it: these numbers attribute memory to
attempts and do not add up to the job's total, which is ``memory_sample`` and ``memory.peak``.

Example (a fold on a warm worker)::

    mem_start_mb = 1410.0      the worker before the payload (imports, caches of earlier tasks)
    mem_peak_mb  = 15100.0     worker + colabfold_batch at the sampled peak
    added        = 13690.0     mem_peak_mb - mem_start_mb
"""

from __future__ import annotations

from aeh.observe.events.schema import TaskEvent
from aeh.observe.measures.status import Measurement, Status
from aeh.observe.state.task import Attempt

_NO_FINISH = "no payload_finish: the worker never finished the payload"
_NOT_SAMPLED = "payload_finish has no mem_peak_mb: written before memory sampling (2026-12-20)"


def _attr(attempt: Attempt, key: str) -> float | Measurement:
    """``payload_finish``'s ``key`` as a number, or the Measurement saying why there is none."""
    finish = attempt.aeh_lifecycle.get(TaskEvent.PAYLOAD_FINISH)
    if finish is None:
        start = TaskEvent.PAYLOAD_START in attempt.aeh_lifecycle
        status = Status.INCOMPLETE if start else Status.NOT_COLLECTED
        return Measurement(status, reason=_NO_FINISH, scope="attempt")
    value = finish.attrs.get(key)
    if isinstance(value, int | float):
        return float(value)
    error = finish.attrs.get("mem_error")
    reason = f"memory not read: {error}" if error else _NOT_SAMPLED
    return Measurement(Status.NOT_COLLECTED, reason=reason, scope="attempt")


def payload_memory_peak_mb(attempt: Attempt) -> Measurement:
    """The most memory the attempt's process tree held at once while its payload ran.

    Definition: ``mem_peak_mb`` of ``payload_finish``: the largest sum of the RSS of the worker
    and every process it started, sampled every ``memory_poll_s`` from ``payload_start`` to
    ``payload_finish``, both ends included.

    Interpretation: how much memory running this attempt took, warm worker included. Use it to
    decide how many such attempts fit in the job's memory at once. A lower bound: a peak shorter
    than ``memory_poll_s`` can fall between two samples (a child's own peak in
    ``child_peaks_mb`` does not have that gap).

    Args:
        attempt: The attempt.

    Returns:
        Megabytes (2^20 bytes), or why there is no value.
    """
    peak = _attr(attempt, "mem_peak_mb")
    if isinstance(peak, Measurement):
        return peak
    return Measurement(Status.MEASURED, peak, "MB", scope="attempt")


def payload_memory_added_mb(attempt: Attempt) -> Measurement:
    """Roughly what the attempt itself added to its worker's memory.

    Definition: ``mem_peak_mb - mem_start_mb`` of ``payload_finish``.

    Interpretation: the memory this attempt's work needed on top of what the worker already
    held. Approximate, for four reasons: the peak is sampled; memory the payload freed before the
    peak is not subtracted; a module the payload imported for the first time is counted here and
    stays with the worker for later attempts (a cold attempt shows more than a warm one); and a
    page shared with another process counts in full.

    Args:
        attempt: The attempt.

    Returns:
        Megabytes (2^20 bytes), or why there is no value.
    """
    peak, start = _attr(attempt, "mem_peak_mb"), _attr(attempt, "mem_start_mb")
    if isinstance(peak, Measurement):
        return peak
    if isinstance(start, Measurement):
        return start
    return Measurement(Status.MEASURED, round(peak - start, 1), "MB", scope="attempt")
