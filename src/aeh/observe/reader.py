"""Reader for event JSONL files that tolerates a line cut off by a crash."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from aeh.observe.events import Event, load_event


@dataclass(frozen=True)
class ReadResult:
    """What a read of one JSONL file found.

    Attributes:
        events: Every event that parsed, in file order.
        incomplete: True when the file ends without a newline, i.e. the writer died mid-line.
            Whether that last line parsed or was dropped, the log may be missing its tail.
        bad_lines: 1-based numbers of lines before the last that failed to parse. That is
            corruption, not truncation, so those lines are reported instead of silently skipped.
    """

    events: list[Event]
    incomplete: bool
    bad_lines: list[int]


def read_events(path: Path) -> ReadResult:
    """Read one event file, tolerating a torn last line.

    The sink writes each event as a single ``write`` ending in a newline, so only the final line
    can be cut off by a crash. An unterminated final line is kept if it still parses as a whole
    event and dropped if not; either way ``incomplete`` is set.

    Args:
        path: An events JSONL file written by ``JsonlSink``.

    Returns:
        The events, the incomplete flag and any corrupt line numbers.

    Raises:
        FileNotFoundError: If the file does not exist.
    """
    raw = path.read_bytes()
    lines = raw.split(b"\n")
    incomplete = bool(raw) and not raw.endswith(b"\n")
    if not incomplete:
        lines.pop()  # the empty string after the final newline
    events: list[Event] = []
    bad: list[int] = []
    for number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        try:
            events.append(load_event(line.decode("utf-8")))
        except ValueError:  # bad UTF-8, bad JSON and schema errors are all ValueError
            if not (incomplete and number == len(lines)):
                bad.append(number)
    return ReadResult(events=events, incomplete=incomplete, bad_lines=bad)
