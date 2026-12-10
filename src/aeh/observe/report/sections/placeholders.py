"""Sections that exist in the report's structure but are not built yet.

Each returns ``status="placeholder"`` and says what will fill it, so every report has the same
shape and a later run simply fills the section in.
"""

from __future__ import annotations

from aeh.observe.report.data import RunData
from aeh.observe.report.section import Section


def overhead(run: RunData) -> Section:
    """Observation overhead: not measured yet."""
    return Section(
        id="overhead",
        title="Observation overhead",
        status="placeholder",
        summary=(
            "Not yet measured. Planned: paired runs with observation on and off (the measurement "
            "spec's method), possibly alongside AEH timing its own calls as a lower bound. To be "
            "confirmed with Matteo."
        ),
    )


def validation(run: RunData) -> Section:
    """Validator verdict (T26): not built yet."""
    return Section(
        id="validation",
        title="Validation",
        status="placeholder",
        summary=(
            "Not yet built (T26). It will check the run's records for consistency, for example a "
            "GPU task without a GPU reading, or the whole job using less CPU than its tasks."
        ),
    )
