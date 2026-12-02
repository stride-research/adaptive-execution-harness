"""Instrumentation: events and metrics collected during execution.

Subpackages: ``events`` (schema, sink, reader), ``measures`` (statuses, derived values),
``sources`` (foreign runtime bridges), ``state`` (tasks folded from events), ``run`` (manifest),
``notify`` (Discord), ``timing`` (clocks). Nothing here
imports the Coordinator, so S and A are measured with the same code as H and D.
"""
