"""What Slurm allocated to a run, captured as Slurm's own text inside the job.

``capture`` runs inside the batch job and writes Slurm's view of it under ``<run_dir>/slurm/``
without interpreting anything. The manifest records what was *requested*; these files record what
was *allocated* and how it is *billed*. They are independent of AEH's events, so they are written
with observation off too. Parsing them is left to the analysis (the cost profile, T25), so nothing
is decided here about which facts matter.

Files written:

* ``start``: ``job.txt`` (``scontrol show job -d``: start time, ``AllocTRES``, GPU index),
  ``node.txt`` (``scontrol show node``: ``ThreadsPerCore``, GPU model), ``partition.txt``
  (``scontrol show partition``: ``TRESBillingWeights`` if any) and ``env.txt`` (``SLURM_*``).
* ``end``: ``end.txt``, the script's exit time in the node's local time.
* ``errors.txt``: anything that could not be captured, one line per file, with the reason.

Facts about this cluster a reader must respect (Slurm 24.11.5, job 44256, 2026-12-10):

* A "CPU" is a hardware thread (``ThreadsPerCore=2``, cores allocated whole): 64 CPUs = 32 cores.
* The partition sets no ``TRESBillingWeights`` and ``AllocTRES billing`` equals the CPU count.
  ``scontrol show config`` fails inside a job, so cluster-wide weights are not captured.
* ``EndTime`` in ``scontrol show job`` for a running job is the time limit, not the end. The end
  of the provisioning window is ``end.txt``, which matched ``sacct``'s ``End`` to the second.

Usage from a batch script::

    python3 -m aeh.observe.run.slurm capture "$OUT_DIR" --phase start   # before the run
    python3 -m aeh.observe.run.slurm capture "$OUT_DIR" --phase end     # in the EXIT trap
"""

from __future__ import annotations

import argparse
import os
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Literal

SLURM_DIR = "slurm"
_TIMEOUT_S = 30


def _scontrol(*args: str) -> tuple[str | None, str | None]:
    """Run ``scontrol``; return its output, or why there is none. Never raises.

    Args:
        *args: Arguments after ``scontrol``, e.g. ``("show", "node", "fortran")``.

    Returns:
        ``(output, None)`` on success, ``(None, reason)`` otherwise.
    """
    try:
        done = subprocess.run(
            ["scontrol", *args], capture_output=True, text=True, timeout=_TIMEOUT_S, check=False
        )
    except FileNotFoundError:
        return None, "scontrol is not installed here"
    except subprocess.TimeoutExpired:
        return None, f"scontrol {' '.join(args)} timed out after {_TIMEOUT_S} s"
    except OSError as err:
        return None, f"scontrol {' '.join(args)} could not run: {err}"
    if done.returncode != 0:
        return None, f"scontrol {' '.join(args)} exited {done.returncode}: {done.stderr.strip()}"
    return done.stdout, None


def capture(run_dir: Path, phase: Literal["start", "end"]) -> None:
    """Write Slurm's view of this job under ``<run_dir>/slurm/``. Never raises.

    Args:
        run_dir: The run's results directory.
        phase: ``start`` before the run begins, ``end`` when the script exits.
    """
    out = Path(run_dir) / SLURM_DIR
    out.mkdir(parents=True, exist_ok=True)

    if phase == "end":
        (out / "end.txt").write_text(datetime.now().isoformat(timespec="seconds") + "\n")
        return

    errors: list[str] = []
    job_id = os.environ.get("SLURM_JOB_ID")
    if not job_id:
        errors.append("job.txt: not running under Slurm (no SLURM_JOB_ID)")
    else:
        env = sorted(f"{k}={v}" for k, v in os.environ.items() if k.startswith("SLURM_"))
        (out / "env.txt").write_text("\n".join(env) + "\n")
        node = os.environ.get("SLURM_JOB_NODELIST", "")
        partition = os.environ.get("SLURM_JOB_PARTITION", "")
        for name, args in (
            ("job.txt", ("show", "job", "-d", job_id)),
            ("node.txt", ("show", "node", node)),
            ("partition.txt", ("show", "partition", partition)),
        ):
            text, why = _scontrol(*args)
            if text is None:
                errors.append(f"{name}: {why}")
            else:
                (out / name).write_text(text)
    if errors:
        with (out / "errors.txt").open("a") as fh:
            fh.write("\n".join(errors) + "\n")


def _main() -> None:
    """Command line: ``python -m aeh.observe.run.slurm capture <run_dir> --phase start|end``."""
    parser = argparse.ArgumentParser(prog="python -m aeh.observe.run.slurm")
    sub = parser.add_subparsers(dest="command", required=True)
    cap = sub.add_parser("capture", help="write Slurm's view of this job under <run_dir>/slurm/")
    cap.add_argument("run_dir", type=Path)
    cap.add_argument("--phase", choices=["start", "end"], required=True)
    args = parser.parse_args()
    capture(args.run_dir, args.phase)


if __name__ == "__main__":
    _main()
