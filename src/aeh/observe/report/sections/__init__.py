"""The report's sections, in page order.

To add one: write ``build(run) -> Section`` in a new module and add it to ``SECTIONS``. Data
quality is built last, from the others' gaps.
"""

from __future__ import annotations

from collections.abc import Callable

from aeh.observe.report.data import RunData
from aeh.observe.report.section import Section
from aeh.observe.report.sections import (
    attempts,
    concurrency,
    cost,
    cost_by_stage,
    environment,
    gpu,
    placeholders,
    stages,
    summary,
    timeline,
    validation,
)

SECTIONS: list[Callable[[RunData], Section]] = [
    summary.build,
    environment.build,
    cost.build,
    cost_by_stage.build,
    timeline.build,
    concurrency.build,
    gpu.build,
    stages.build,
    attempts.build,
    placeholders.overhead,
    validation.build,
]
