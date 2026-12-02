"""Task state rebuilt from events: ``Task.apply`` is the only code that changes a task.

The same method serves the offline reading of a run's bundle (``rebuild_tasks``) and, later, the
Coordinator's live view, so S and A are measured by the same code as H and D.
"""
