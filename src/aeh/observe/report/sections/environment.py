"""Environment: where and with what the run executed.

Sources: the Slurm capture (``node.txt``, ``job.txt``) and ``manifest.json`` (backend, commits,
packages, seeds).
"""

from __future__ import annotations

import re

from aeh.observe.report.data import RunData
from aeh.observe.report.section import Cell, Column, Section, Table


def _field(text: str, key: str) -> str | None:
    match = re.search(rf"\b{key}=(\S+)", text)
    return match.group(1) if match else None


def build(run: RunData) -> Section:
    """Node, allocation, backend, code versions and seeds."""
    node, job = run.slurm.get("node.txt", ""), run.slurm.get("job.txt", "")
    m = run.manifest or {}
    rows: list[list[Cell]] = [
        ["Node", _field(node, "NodeName")],
        ["Node CPUs", _field(node, "CPUTot")],
        ["Threads per core", _field(node, "ThreadsPerCore")],
        ["Node memory (MB)", _field(node, "RealMemory")],
        ["Node GPUs", _field(node, "Gres")],
        ["Partition", _field(job, "Partition")],
        ["QoS", _field(job, "QOS")],
        ["Allocated", _field(job, "AllocTRES")],
        ["Backend", m.get("backend", {}).get("name")],
        ["Configuration file", m.get("config_name")],
    ]
    versions = Table(
        "Code",
        [Column("Repository"), Column("Commit"), Column("State")],
        [
            [name, (c.get("sha") or "")[:10] or None, c.get("state")]
            for name, c in sorted(m.get("versions", {}).get("checkouts", {}).items())
        ],
    )
    packages = Table(
        "Packages and seeds",
        [Column("Name"), Column("Value")],
        [[k, v] for k, v in sorted(m.get("versions", {}).get("packages", {}).items())]
        + [[f"seed: {k}", str(v)] for k, v in sorted(m.get("seeds", {}).items())],
    )
    return Section(
        id="environment",
        title="Environment",
        status="shown",
        summary="Where the run executed and with which code: the Slurm capture and the manifest.",
        tables=[
            Table("Node and allocation", [Column("Field"), Column("Value")], rows),
            versions,
            packages,
        ],
    )
