"""Timing metrics of a stage: how much payload time it used, how long it took, how it overlapped.

Each function takes the run's tasks (``aeh.observe.state.task.Task``) and returns a
``Measurement``. "Stage" is the pipeline stage the Handle recorded on each task's ``created`` event
(``dock`` for the workers ``dock_setup``, ``prescore`` and ``dock_oligomer``). A task with none
recorded counts under its worker's name (the stage in its id, ``fold_oligomer``).

Three different quantities, never to be confused (the spec's two 10 s tasks running together)::

    fold  task 0:  |==========|          10 s of payload
    fold  task 1:  |==========|          10 s of payload

    stage_task_seconds("fold")      = 20 s   payload seconds added up: cost
    stage_execution_span_s("fold")  = 10 s   first payload start to last finish: elapsed

Stage spans overlap in A, H and D, so they are never added to get a makespan. How much stages ran
together is ``cross_stage_overlap_s``.

Missing values follow the attempt metrics: ``not_collected`` (nothing recorded), ``incomplete``
(some attempt never finished its payload, so the value is a lower bound, or absent), ``invalid``
(payloads on two clocks), ``not_applicable``.
"""
