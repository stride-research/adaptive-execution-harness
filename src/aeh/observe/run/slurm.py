"""What Slurm allocated and billed for a run: captured raw inside the job, parsed afterwards.

``capture`` runs inside the job and writes Slurm's own text under ``<run_dir>/slurm/`` without
interpreting it. ``read_allocation`` parses those files into an ``Allocation`` whenever the run is
analysed. The manifest records what was *requested*; this records what was *allocated* and how it
is *billed*. It is independent of AEH's events, so it works with observation off too.

Facts about this cluster that shape the reader (Slurm 24.11.5, checked 2026-12-09):

* A "CPU" is a hardware thread: ``ThreadsPerCore=2`` and cores are allocated whole, so a 64-CPU
  job holds 32 cores.
* No ``TRESBillingWeights`` is set, so Slurm bills the number of allocated CPUs.
* ``EndTime`` in ``scontrol show job`` for a running job is the time limit, not the end. The end
  of the provisioning window is therefore the script's own exit time, written by
  ``capture(..., "end")``. Slurm's real end (after its epilog) comes a few seconds later.

Usage from a batch script::

    python3 -m aeh.observe.run.slurm capture "$OUT_DIR" --phase start   # before the run
    python3 -m aeh.observe.run.slurm capture "$OUT_DIR" --phase end     # in the EXIT trap
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Literal, Self

from pydantic import ConfigDict, model_validator
from pydantic.dataclasses import dataclass

from aeh.observe.measures.status import Status

SLURM_DIR = "slurm"
_TIMEOUT_S = 30
_STRICT = ConfigDict(strict=True)

FactValue = str | int | float | tuple[int, ...] | None


# ------------------------------------------------------------------------------- capture
def _scontrol(*args: str) -> tuple[str | None, str | None]:
    """Run ``scontrol``; return its output, or why there is none. Never raises."""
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

    ``start`` writes ``job.txt`` (``scontrol show job -d``), ``node.txt``, ``partition.txt``,
    ``config.txt`` and ``env.txt`` (the ``SLURM_*`` variables). ``end`` writes ``end.txt``, the
    script's exit time in the node's local time, the same clock Slurm prints. Anything that
    cannot be captured is explained in ``errors.txt``, which the reader turns into reasons.

    Args:
        run_dir: The run's results directory.
        phase: ``start`` before the run begins, ``end`` when the script exits.
    """
    out = Path(run_dir) / SLURM_DIR
    out.mkdir(parents=True, exist_ok=True)
    errors: list[str] = []

    if phase == "end":
        (out / "end.txt").write_text(datetime.now().isoformat(timespec="seconds") + "\n")
        return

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
            ("config.txt", ("show", "config")),
        ):
            text, why = _scontrol(*args)
            if text is None:
                errors.append(f"{name}: {why}")
            else:
                (out / name).write_text(text)
    if errors:
        with (out / "errors.txt").open("a") as fh:
            fh.write("\n".join(errors) + "\n")


# ---------------------------------------------------------------------------------- read
@dataclass(frozen=True, config=_STRICT)
class Fact:
    """One fact about the allocation, or why it is not known.

    Attributes:
        status: ``measured``, or why there is no value (``not_collected``, ``incomplete``,
            ``not_applicable``).
        value: The fact, when known.
        unit: Unit of a numeric value.
        source: Where the value came from (file and field).
        reason: Why there is no plain value; required unless measured.
    """

    status: Status
    value: FactValue = None
    unit: str | None = None
    source: str | None = None
    reason: str | None = None

    @model_validator(mode="after")
    def _check_rules(self) -> Self:
        if self.status is Status.MEASURED and self.value is None:
            raise ValueError("a measured fact needs a value")
        if self.status is not Status.MEASURED and self.reason is None:
            raise ValueError(f"status {self.status.value} needs a reason")
        return self


@dataclass(frozen=True, config=_STRICT)
class Allocation:
    """What the job was given and how it is billed. Every field is a ``Fact``.

    Attributes:
        job_id: Slurm job id.
        node: The node the job ran on.
        partition: The partition it ran in.
        provisioning_start: When Slurm started the job (node local time, ISO).
        provisioning_end: When the batch script exited (node local time, ISO).
        provisioned_s: Seconds between the two: the provisioning window.
        cpus: Allocated CPUs, as Slurm counts them.
        cpu_unit: What one CPU is on this node: ``thread`` or ``core``.
        threads_per_core: Hardware threads per core on the node.
        memory_mb: Allocated memory.
        gpus: Allocated GPUs.
        gpu_type: GPU model, e.g. ``rtx6000bb``.
        gpu_ids: Indices of the GPUs on the node.
        billing: Billing units Slurm charged (``AllocTRES billing=``).
        billing_policy: How billing is computed (``TRESBillingWeights``, or Slurm's default).
    """

    job_id: Fact
    node: Fact
    partition: Fact
    provisioning_start: Fact
    provisioning_end: Fact
    provisioned_s: Fact
    cpus: Fact
    cpu_unit: Fact
    threads_per_core: Fact
    memory_mb: Fact
    gpus: Fact
    gpu_type: Fact
    gpu_ids: Fact
    billing: Fact
    billing_policy: Fact

    def facts(self) -> dict[str, Fact]:
        """Every field by name."""
        return {name: getattr(self, name) for name in self.__dataclass_fields__}


def _field(text: str, key: str) -> str | None:
    """The value of ``key=value`` in ``scontrol`` output; ``GRES`` never matches ``JOB_GRES``."""
    match = re.search(rf"(?<![A-Za-z_/]){re.escape(key)}=(\S+)", text)
    return match[1] if match else None


def _tres(text: str) -> dict[str, str]:
    """``cpu=64,mem=96G,billing=64,gres/gpu=1`` as a dict."""
    return dict(part.split("=", 1) for part in text.split(",") if "=" in part)


def _memory_mb(value: str) -> int:
    """Slurm memory (``96G``, ``98304M``, ``2T``) in MB."""
    factor = {"K": 1 / 1024, "M": 1, "G": 1024, "T": 1024 * 1024}
    unit = value[-1].upper()
    if unit in factor:
        return round(float(value[:-1]) * factor[unit])
    return round(float(value))


def _indices(spec: str) -> tuple[int, ...]:
    """``0``, ``0-1`` or ``0,2`` as a tuple of GPU indices."""
    out: list[int] = []
    for part in spec.split(","):
        low, _, high = part.partition("-")
        out.extend(range(int(low), int(high or low) + 1))
    return tuple(out)


def read_allocation(run_dir: Path) -> Allocation:
    """Parse what ``capture`` wrote into an ``Allocation``. Pure: runs no command.

    Args:
        run_dir: The run's results directory.

    Returns:
        The allocation. A missing file gives ``not_collected`` facts whose reason says which file
        and, if the capture recorded one, why it is missing.
    """
    folder = Path(run_dir) / SLURM_DIR
    errors_file = folder / "errors.txt"
    errors = errors_file.read_text() if errors_file.exists() else ""

    def read(name: str) -> str | None:
        path = folder / name
        return path.read_text() if path.exists() else None

    def missing(name: str) -> Fact:
        why = next((line for line in errors.splitlines() if line.startswith(f"{name}:")), "")
        return Fact(Status.NOT_COLLECTED, reason=why or f"{name} was not captured")

    def fact(value: FactValue, source: str, unit: str | None = None) -> Fact:
        return Fact(Status.MEASURED, value, unit, source)

    job, node, partition, config = (
        read("job.txt"),
        read("node.txt"),
        read("partition.txt"),
        read("config.txt"),
    )
    end = read("end.txt")

    # --- the job: identity, start, the allocation as TRES
    if job is None:
        no_job = missing("job.txt")
        job_id = node_name = part_name = start = cpus = memory = billing = no_job
        gpus = gpu_type = gpu_ids = no_job
        tres: dict[str, str] = {}
    else:
        tres = _tres(_field(job, "AllocTRES") or "")
        job_id = fact(_field(job, "JobId"), "job.txt JobId")
        node_name = fact(_field(job, "NodeList"), "job.txt NodeList")
        part_name = fact(_field(job, "Partition"), "job.txt Partition")
        start = fact(_field(job, "StartTime"), "job.txt StartTime (Slurm started the job)")
        cpus = (
            fact(int(tres["cpu"]), "job.txt AllocTRES cpu", "cpu")
            if "cpu" in tres
            else missing("job.txt")
        )
        memory = (
            fact(_memory_mb(tres["mem"]), "job.txt AllocTRES mem", "MB")
            if "mem" in tres
            else missing("job.txt")
        )
        billing = (
            fact(int(tres["billing"]), "job.txt AllocTRES billing", "billing units")
            if "billing" in tres
            else missing("job.txt")
        )
        if "gres/gpu" in tres:
            gpus = fact(int(tres["gres/gpu"]), "job.txt AllocTRES gres/gpu", "gpu")
            job_gres = _field(job, "JOB_GRES") or ""
            gpu_type = (
                fact(job_gres.split(":")[1], "job.txt JOB_GRES")
                if job_gres.count(":") >= 2
                else missing("job.txt")
            )
            idx = re.search(r"\(IDX:([0-9,\-]+)\)", job)
            gpu_ids = fact(_indices(idx[1]), "job.txt GRES IDX") if idx else missing("job.txt")
        else:
            gpus = gpu_type = gpu_ids = Fact(
                Status.NOT_APPLICABLE, reason="no GPU in the allocation"
            )

    # --- the node: what one CPU is
    if node is None:
        tpc = cpu_unit = missing("node.txt")
    else:
        threads = int(_field(node, "ThreadsPerCore") or "1")
        tpc = fact(threads, "node.txt ThreadsPerCore", "threads")
        cpu_unit = fact("thread" if threads > 1 else "core", "node.txt ThreadsPerCore")

    # --- the billing policy: partition weights, else the cluster-wide ones, else Slurm's default
    if partition is None and config is None:
        policy = missing("partition.txt")
    else:
        part_label = part_name.value if isinstance(part_name.value, str) else "the partition"
        weights = _field(partition or "", "TRESBillingWeights")
        cluster = re.search(r"^TRESBillingWeights\s*=\s*(\S+)", config or "", re.MULTILINE)
        if weights:
            policy = fact(f"TRESBillingWeights={weights}", f"partition.txt ({part_label})")
        elif cluster:
            policy = fact(f"TRESBillingWeights={cluster[1]}", "config.txt (cluster-wide)")
        elif config is None:
            # Only the partition was checked: a cluster-wide setting cannot be ruled out.
            reason = missing("config.txt").reason or "config.txt was not captured"
            policy = Fact(
                Status.INCOMPLETE,
                f"no TRESBillingWeights on the partition ({part_label})",
                source=f"partition.txt ({part_label})",
                reason=f"cluster-wide weights unknown: {reason}",
            )
        else:
            policy = fact(
                "no TRESBillingWeights: Slurm's default, billing = allocated CPUs",
                f"partition.txt ({part_label}) and config.txt",
            )

    # --- the provisioning window: Slurm's start to the script's exit
    if end is None:
        end_fact = missing("end.txt")
        window = (
            Fact(
                Status.INCOMPLETE,
                reason="the script's exit was not recorded (killed before its exit trap?)",
            )
            if start.status is Status.MEASURED
            else start
        )
    else:
        end_fact = fact(
            end.strip(), "end.txt: the batch script's exit; Slurm's own end is a few seconds later"
        )
        if start.status is Status.MEASURED and isinstance(start.value, str):
            seconds = (
                datetime.fromisoformat(end.strip()) - datetime.fromisoformat(start.value)
            ).total_seconds()
            window = fact(seconds, "StartTime to the script's exit (node local time)", "s")
        else:
            window = start

    return Allocation(
        job_id=job_id,
        node=node_name,
        partition=part_name,
        provisioning_start=start,
        provisioning_end=end_fact,
        provisioned_s=window,
        cpus=cpus,
        cpu_unit=cpu_unit,
        threads_per_core=tpc,
        memory_mb=memory,
        gpus=gpus,
        gpu_type=gpu_type,
        gpu_ids=gpu_ids,
        billing=billing,
        billing_policy=policy,
    )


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
