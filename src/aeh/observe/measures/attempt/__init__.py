"""Timing metrics of one attempt: where its time went between submission and the result.

Each function takes an ``Attempt`` (see ``aeh.observe.state.task``) and returns a ``Measurement``
with ``scope="attempt"``. They are pure: the same attempt always gives the same answer.

One attempt, with every point these functions use (times in seconds from the start of the run)::

    t=0.0   submitted         AsyncFlow, wall clock
    t=5.0   backend_started   AsyncFlow, wall clock
    t=5.4   payload_start     the worker, monotonic
    t=15.4  payload_finish    the worker, monotonic
    t=15.6  terminal          the Handle, monotonic: the attempt's recorded end

    pre_start_delay_s     = 5.0    backend_started - submitted
    launch_delay_s        = 0.4    payload_start - backend_started
    payload_wall_s        = 10.0   payload_finish - payload_start
    payload_to_terminal_s = 0.2    terminal - payload_finish          (every configuration)
    time_to_terminal_s    = 15.6   terminal - submitted               (= 5.0 + 0.4 + 10.0 + 0.2)

H and D add the Coordinator's ``result_available`` (say at t=15.5, before the terminal), which
gives the spec's two result metrics. In S and A they do not exist, so they are ``not_applicable``::

    result_return_delay_s = 0.1    result_available - payload_finish
    attempt_e2e_s         = 15.5   result_available - submitted       (= 5.0 + 0.4 + 10.0 + 0.1)

Which clock a value used is in ``basis``. Two worker events are exact (``monotonic``). Anything
involving an AsyncFlow event falls back to wall time on the same host (``wall_clock``), because
AsyncFlow stamps no monotonic clock. Events from different hosts give ``invalid``.

How a value can be missing, the same in every function here:

* ``not_collected``: the first point was never recorded (no worker events, no AsyncFlow events).
* ``incomplete``: the first point exists but the last does not, so the attempt never got there
  (for example a worker that was killed has a ``payload_start`` and no ``payload_finish``).
* ``not_applicable``: the quantity does not exist for this attempt (no result for a failure, no
  admission step in S and A).
* ``invalid``: both points exist but cannot be subtracted (two clocks, or time running backwards).

A metric always has one definition: a name never changes meaning between configurations. Where a
configuration cannot supply a metric, the reason says which metric to use instead.
"""
