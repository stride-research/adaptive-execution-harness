"""Instrumentation: events and metrics collected during execution.

Subpackages: ``events`` (schema, sink, reader), ``measures`` (statuses, derived values),
``sources`` (foreign runtime bridges), ``state`` (tasks rebuilt from events), ``run``
(manifest), ``notify`` (Discord), ``timing`` (clocks). Nothing here imports the Coordinator or
the Handle, so S and A are measured with the same code as H and D.
"""
