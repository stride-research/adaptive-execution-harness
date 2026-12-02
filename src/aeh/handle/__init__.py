"""The Handle: the stage API every configuration uses, and its worker side.

``handle`` runs in the parent: stages register and call workers through it, and it writes
``created``, ``result_available`` and ``terminal``. ``worker`` runs inside each task's process and
writes ``payload_start`` and ``payload_finish``. It builds on ``aeh.observe`` and never imports
``aeh.core``, so S and A use it without the Coordinator, which will build on it in H and D.
"""
