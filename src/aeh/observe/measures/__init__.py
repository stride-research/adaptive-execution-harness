"""Derived values and the status every one of them carries.

``status`` holds the missing-data statuses and ``Measurement``; ``intervals`` subtracts two events
under the clock rules; ``attempt`` has the per-attempt timing metrics, one module per stretch of an
attempt's timeline. Stage- and run-level metrics get their own subpackages, matching
``Measurement.scope``.
"""
