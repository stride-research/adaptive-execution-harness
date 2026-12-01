"""JSONL sink: appends one event per line to a file. One writer per file."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import IO

from aeh.observe.events.schema import Event, dump_event

log = logging.getLogger(__name__)


class JsonlSink:
    """Append-only JSONL writer for one source process.

    A failed write is counted and logged, never raised, so observation cannot break the run. The
    ``counter`` in the envelope then shows the gap to any reader.

    Attributes:
        path: The file being written.
        dropped: Number of events that could not be written.
    """

    def __init__(self, path: Path) -> None:
        """Open the file for appending, creating parent directories.

        Args:
            path: Destination file, e.g. ``<out_dir>/events/handle.jsonl``.
        """
        self.path = path
        self.dropped = 0
        path.parent.mkdir(parents=True, exist_ok=True)
        self._fh: IO[str] | None = path.open("a", encoding="utf-8")

    def write(self, event: Event) -> None:
        """Append one event, flush and fsync, so a crash loses at most the last line.

        ``flush`` survives our process dying; ``fsync`` also survives the node dying.

        Args:
            event: The event to write.
        """
        if self._fh is None:
            self.dropped += 1
            return
        try:
            self._fh.write(dump_event(event) + "\n")
            self._fh.flush()
            # EXPERIMENT: fsync per event is on trial. If its cost shows up in a real run (slow
            # shared filesystem, high event rate), roll back to the plain flush above, which
            # still survives a process crash and loses only the last line on a node crash.
            os.fsync(self._fh.fileno())
        except OSError as exc:
            self.dropped += 1
            log.warning("event dropped, cannot write %s: %s", self.path, exc)

    def close(self) -> None:
        """Close the file. Later writes count as dropped."""
        if self._fh is not None:
            self._fh.close()
            self._fh = None
