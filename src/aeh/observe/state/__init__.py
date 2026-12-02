"""Task state folded from events: ``Task.apply`` is the only code that changes a task.

The same function serves the offline reading of a run's bundle (``fold``) and, later, the
Coordinator's live view, so S and A are measured by the same code as H and D.
"""
