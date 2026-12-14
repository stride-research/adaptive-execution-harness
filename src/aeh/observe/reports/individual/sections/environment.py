"""Environment and configuration: where, with what code and with which settings the run executed.

Sources: the Slurm capture (``node.txt``, ``job.txt``), ``manifest.json`` (backend, commits,
packages, seeds, the config file's SHA-256, cache state, the Slurm request, the clock) and
``config.used.json`` (every pipeline parameter the run used; ``_``-prefixed keys are comments
and are left out, as in the Discord run-start embed).
"""

from __future__ import annotations

import json
import re
from typing import Any

from aeh.observe.reports.common.section import Column, Section, Table, TableCell
from aeh.observe.reports.individual.data import RunData


def _field(text: str, key: str) -> str | None:
    match = re.search(rf"\b{key}=(\S+)", text)
    return match.group(1) if match else None


def _text(value: Any) -> str:
    """A manifest or config value as table text: scalars as they are, the rest as JSON."""
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True)


def build(run: RunData) -> Section:
    """Node, allocation, manifest, code versions, seeds and the pipeline configuration."""
    node, job = run.slurm.get("node.txt", ""), run.slurm.get("job.txt", "")
    m = run.manifest or {}
    rows: list[list[TableCell]] = [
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
    request = m.get("hardware", {}).get("request", {})
    manifest_rows: list[list[TableCell]] = [
        ["Configuration letter", m.get("config")],
        ["Configuration file", m.get("config_name")],
        ["Configuration SHA-256", m.get("config_sha256")],
        ["Cache", _text(m["cache"]) if "cache" in m else None],
        ["Policy", _text(m["policy"]) if "policy" in m else None],
        ["Backend facts", _text(m.get("backend", {}).get("facts", {}))],
        ["Clock", m.get("clock_id")],
        [
            "Clock resolution (ns)",
            _text(m["clock_resolution_ns"]) if "clock_resolution_ns" in m else None,
        ],
    ]
    manifest_rows += [[f"Requested: {k}", _text(v)] for k, v in sorted(request.items())]
    tables = [
        Table("Node and allocation", [Column("Field"), Column("Value")], rows),
        Table("Run manifest", [Column("Field"), Column("Value")], manifest_rows),
        versions,
        packages,
    ]
    used = run.config_used
    if used is None:
        params: list[list[TableCell]] = [
            ["(not available)", "", "config.used.json is not in the run folder"]
        ]
    elif "science" in used:  # sectioned, since 2026-12-13
        params = [
            [section, k, _text(v)]
            for section in ("science", "run", "deployment")
            for k, v in used.get(section, {}).items()
            if not k.startswith("_")
        ]
    else:  # an older flat file: the sections were not recorded
        params = [["(not split)", k, _text(v)] for k, v in used.items() if not k.startswith("_")]
    tables.append(  # always present, so every report has the same tables
        Table(
            "Pipeline configuration (config.used.json)",
            [
                Column(
                    "Section",
                    definition="science: changes what the pipeline computes (the science check "
                    "hashes exactly these). run: how it executes; must not change the results. "
                    "deployment: where the tools are installed and where the run writes.",
                ),
                Column("Parameter"),
                Column("Value"),
            ],
            params,
        )
    )
    return Section(
        id="environment",
        title="Environment and configuration",
        status="shown",
        summary=(
            "Where the run executed, with which code and with which settings: the Slurm capture, "
            "the run manifest and the pipeline configuration file the run used."
        ),
        tables=tables,
    )
