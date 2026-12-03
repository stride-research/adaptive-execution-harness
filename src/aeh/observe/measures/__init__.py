"""Derived values and the status every one of them carries.

``status`` holds the missing-data statuses and ``Measurement``, the result every metric returns.
The metrics are grouped by what they cover, matching ``Measurement.scope``: ``attempt`` (one
module per stretch of an attempt's timeline), ``stage``, ``run`` and ``capacity``. ``utils`` holds
the helpers they share, including ``intervals`` (subtracting two events under the clock rules).
"""
