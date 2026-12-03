"""The one event writer of a process: it numbers events and hands them to the sink.

Every writer in a process (the AsyncFlow bridge, later the Handle) emits through the same
``Emitter``, so ``counter`` runs 0, 1, 2, ... across all of them and a gap means a lost event. Each
process has its own ``Emitter`` and its own file; nothing is shared across processes.
"""

from __future__ import annotations

import os
import socket
import threading
import uuid
from collections.abc import Callable
from datetime import datetime

from aeh.observe.events.schema import SCHEMA_VERSION, AttrValue, Event, EventType, Source
from aeh.observe.timing.clock import Stamp


class Emitter:
    """Build, number and write events for one process.

    Attributes:
        run_id: Run every event belongs to.
        host: This process's host name.
        pid: This process's id.
    """

    def __init__(self, run_id: str, write: Callable[[Event], None]) -> None:
        """Create the process's emitter.

        Args:
            run_id: Run every event belongs to.
            write: Receives each event, e.g. ``JsonlSink.write``.
        """
        self.run_id = run_id
        self.host = socket.gethostname()
        self.pid = os.getpid()
        self._write = write
        self._next = 0  # the counter the next event gets
        self._lock = threading.Lock()  # telemetry callbacks may arrive on other threads

    def emit(
        self,
        *,
        event_type: EventType,
        source: Source,
        stamp: Stamp,
        t_received: datetime | None = None,
        task_id: str | None = None,
        attempt_id: str | None = None,
        backend: str | None = None,
        node: str | None = None,
        stage: str | None = None,
        sub_stage: str | None = None,
        attrs: dict[str, AttrValue] | None = None,
    ) -> Event:
        """Build one event, give it the next number, and write it.

        The number is taken and the event written under one lock, so the file is in counter
        order. An event that fails validation raises and uses no number.

        Args:
            event_type: Registered type.
            source: Which writer emits it.
            stamp: When it happened, on the writer's clocks.
            t_received: When a collector received it, for events relayed from another source.
            task_id: The task it concerns.
            attempt_id: Which try of that task.
            backend: Execution backend it concerns.
            node: Node it concerns.
            stage: The pipeline stage the event is about.
            sub_stage: The worker's name, for a task event.
            attrs: Writer-specific details.

        Returns:
            The event written.
        """
        with self._lock:
            event = Event(
                event_id=uuid.uuid4().hex,
                event_type=event_type,
                run_id=self.run_id,
                source=source,
                schema_version=SCHEMA_VERSION,
                host=self.host,
                pid=self.pid,
                clock_id=stamp.clock_id,
                counter=self._next,
                t_mono=stamp.t_mono,
                t_utc=stamp.t_utc,
                t_received=t_received,
                task_id=task_id,
                attempt_id=attempt_id,
                backend=backend,
                node=node,
                stage=stage,
                sub_stage=sub_stage,
                attrs=attrs or {},
            )
            self._next += 1  # only after the event validated, so a rejected one leaves no gap
            self._write(event)
            return event
