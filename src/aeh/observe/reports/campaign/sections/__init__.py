"""The comparison's sections, in page order."""

from __future__ import annotations

from collections.abc import Callable

from aeh.observe.reports.campaign.data import Campaign
from aeh.observe.reports.campaign.sections import configurations, overhead, runs
from aeh.observe.reports.common.section import Section

SECTIONS: list[Callable[[Campaign], Section]] = [runs.build, configurations.build, overhead.build]
