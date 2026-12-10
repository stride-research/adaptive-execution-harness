"""Reader for event JSONL files that tolerates a line cut off by a crash."""

from __future__ import annotations

from pathlib import Path

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from aeh.observe.events.schema import Event, load_event


@dataclass(frozen=True, config=ConfigDict(strict=True))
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

    The file is streamed one line at a time, so memory holds only the parsed events, not the raw
    file. The sink writes each event as a single ``write`` ending in a newline, so only the final
    line can be cut off by a crash. An unterminated final line is kept if it still parses as a whole
    event and dropped if not; either way ``incomplete`` is set.

    Args:
        path: An events JSONL file written by ``JsonlSink``.

    Returns:
        The events, the incomplete flag and any corrupt line numbers.

    Raises:
        FileNotFoundError: If the file does not exist.
    """
    events: list[Event] = []
    bad: list[int] = []
    torn = False
    with path.open("rb") as fh:
        for number, line in enumerate(fh, start=1):
            torn = not line.endswith(b"\n")  # only the very last line can lack its newline
            if not line.strip():
                continue
            try:
                events.append(load_event(line.decode("utf-8")))
            except ValueError:  # bad UTF-8, bad JSON and schema errors are all ValueError
                if not torn:
                    bad.append(number)
    return ReadResult(events=events, incomplete=torn, bad_lines=bad)


@dataclass(frozen=True, config=ConfigDict(strict=True))
class RunEvents:
    """Every event of one run, read from its events directory.

    Attributes:
        events: The events of all files, file by file in name order.
        problems: One line per file that was cut off or had unparsable lines, e.g.
            ``worker-fortran-123.jsonl: incomplete, unparsable lines [7]``.
    """

    events: list[Event]
    problems: list[str]


def read_run_events(events_dir: Path) -> RunEvents:
    """Read every ``*.jsonl`` file of a run: the parent's and one per worker process.

    Args:
        events_dir: The run's ``events`` directory.

    Returns:
        All the events, and what was wrong with any file.

    Raises:
        FileNotFoundError: If ``events_dir`` is not a directory.
    """
    if not events_dir.is_dir():
        raise FileNotFoundError(f"no events directory at {events_dir}")
    events: list[Event] = []
    problems: list[str] = []
    for path in sorted(events_dir.glob("*.jsonl")):
        result = read_events(path)
        events += result.events
        if result.incomplete or result.bad_lines:
            cut = "incomplete, " if result.incomplete else ""
            problems.append(f"{path.name}: {cut}unparsable lines {result.bad_lines}")
    return RunEvents(events=events, problems=problems)
