"""The comparison's sections, in page order. Configurations and parity come later, as new files."""

from __future__ import annotations

from collections.abc import Callable

from aeh.observe.reports.campaign.data import Campaign
from aeh.observe.reports.campaign.sections import overhead, runs
from aeh.observe.reports.common.section import Section

SECTIONS: list[Callable[[Campaign], Section]] = [runs.build, overhead.build]
