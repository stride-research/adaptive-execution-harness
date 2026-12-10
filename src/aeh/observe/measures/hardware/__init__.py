"""Hardware activity over time, from the resource samples RHAPSODY's collector records.

Two kinds, never mixed:

* ``gpu_series``: the job's own GPU. Slurm gives it to the job exclusively, so it is
  attributable to the run.
* ``node_series``: the **whole node** (CPU, memory). It includes other users' jobs, so it is
  context only and **not attributable to the run**. The run's own CPU use is in the workers'
  ``payload_finish`` events.
"""
