"""Run manifest: what a run was, written once at start so results stay comparable."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict

ConfigLetter = Literal["S", "A", "H", "D", "G"]
RevState = Literal["clean", "dirty", "not-a-git-checkout", "missing"]
_FREEZE_MARK = "[pip freeze --all]"
_PACKAGES = ("radical.asyncflow", "rhapsody-py", "dragonhpc")


class _Frozen(BaseModel):
    """Immutable, strictly typed base for manifest sections."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid")


class Rev(_Frozen):
    """One checkout as recorded by provenance.txt.

    Attributes:
        sha: Commit hash, or ``none`` when git could not report one.
        state: ``clean``, ``dirty`` (tracked files modified) or why no state exists.
        root: Repository root on the machine that ran.
    """

    sha: str
    state: RevState
    root: str


class Provenance(_Frozen):
    """Parsed provenance.txt.

    Attributes:
        facts: Plain ``key=value`` lines (host, slurm_job_id, python, ...).
        checkouts: One ``Rev`` per ``checkout.<name>`` line.
        pins: Package versions from the ``pip freeze`` section.
    """

    facts: dict[str, str]
    checkouts: dict[str, Rev]
    pins: dict[str, str]


class Revisions(_Frozen):
    """Exact code versions of the run.

    Attributes:
        aeh: The harness checkout.
        checkouts: ``cnio_usecase``, ``CageFlow``, ``ProteinBuilder`` and the rest of provenance.
        packages: asyncflow, rhapsody and dragon versions, ``None`` if not installed.
    """

    aeh: Rev
    checkouts: dict[str, Rev]
    packages: dict[str, str | None]


class Hardware(_Frozen):
    """Where the run executed and what was requested.

    Attributes:
        host: Node hostname.
        slurm_job_id: Job id, ``None`` outside Slurm.
        request: Allocation request as submitted (partition, qos, gres, cpus, mem).
    """

    host: str | None
    slurm_job_id: str | None
    request: dict[str, str]


class Policy(_Frozen):
    """Admission policy settings.

    Attributes:
        limit: Concurrency cap, ``None`` meaning ``limit=none`` (always for S).
        extra: Any further policy parameters, stringified.
    """

    limit: int | None
    extra: dict[str, str] = {}


class Backend(_Frozen):
    """Execution backend facts.

    Attributes:
        name: Backend class, e.g. ``DragonExecutionBackend``.
        facts: Further facts (version, pool size, affinity cap), stringified.
    """

    name: str
    facts: dict[str, str] = {}


class CacheState(_Frozen):
    """Cache and warmup state at run start.

    Attributes:
        cache: ``cold``, ``warm`` or ``unknown``.
        warmup: Whether a warmup run preceded this one.
    """

    cache: Literal["cold", "warm", "unknown"]
    warmup: bool


class RunManifest(_Frozen):
    """Everything needed to tell two runs apart.

    Attributes:
        config: Experiment configuration letter.
        config_name: File name of the config the run used.
        config_sha256: Hash of that file's bytes.
        revisions: Code versions.
        seeds: Seed mapping, stable task or stage name to seed.
        hardware: Host and allocation request.
        policy: Admission policy settings.
        backend: Execution backend facts.
        cache: Cache and warmup state.
    """

    config: ConfigLetter
    config_name: str
    config_sha256: str
    revisions: Revisions
    seeds: dict[str, int]
    hardware: Hardware
    policy: Policy
    backend: Backend
    cache: CacheState


def sha256_file(path: Path) -> str:
    """Hash a file's bytes.

    Args:
        path: File to hash.

    Returns:
        Lowercase hex SHA-256 digest.

    Raises:
        FileNotFoundError: If the file does not exist.
    """
    return hashlib.sha256(path.read_bytes()).hexdigest()


def parse_provenance(path: Path) -> Provenance:
    """Parse a provenance.txt written by run_sbatch.sh.

    Args:
        path: Location of provenance.txt.

    Returns:
        Host facts, one ``Rev`` per checkout and the pinned package versions.

    Raises:
        FileNotFoundError: If the file is missing.
        ValueError: If a checkout line does not have ``sha state root``.
    """
    head, _, freeze = path.read_text().partition(_FREEZE_MARK)
    facts: dict[str, str] = {}
    checkouts: dict[str, Rev] = {}
    for line in head.splitlines():
        if line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        if not key.startswith("checkout."):
            facts[key] = value
            continue
        name = key.removeprefix("checkout.")
        parts = value.split(" ", 2)
        if len(parts) != 3:
            raise ValueError(f"malformed checkout line for {name}: {line!r}")
        sha, state, root = parts
        if state not in ("clean", "dirty", "not-a-git-checkout", "missing"):
            raise ValueError(f"unknown checkout state {state!r} for {name}")
        checkouts[name] = Rev(sha=sha, state=state, root=root)  # type: ignore[arg-type]
    pins = dict(
        line.split("==", 1) for line in freeze.splitlines() if "==" in line and " " not in line
    )
    return Provenance(facts=facts, checkouts=checkouts, pins=pins)


def build_manifest(
    *,
    config: ConfigLetter,
    config_path: Path,
    provenance: Provenance,
    aeh: Rev,
    seeds: dict[str, int],
    request: dict[str, str],
    policy: Policy,
    backend: Backend,
    cache: CacheState,
) -> RunManifest:
    """Assemble a manifest, reusing what provenance already recorded.

    Args:
        config: Experiment configuration letter.
        config_path: Config file the run used. Only its name and hash are kept.
        provenance: Parsed provenance.txt.
        aeh: The harness checkout, which run_sbatch.sh does not record.
        seeds: Seed mapping by stable task or stage name.
        request: Allocation request as submitted.
        policy: Admission policy settings.
        backend: Execution backend facts.
        cache: Cache and warmup state.

    Returns:
        The run manifest.
    """
    slurm_id = provenance.facts.get("slurm_job_id")
    hardware = Hardware(
        host=provenance.facts.get("host"),
        slurm_job_id=None if slurm_id in (None, "none") else slurm_id,
        request=request,
    )
    revisions = Revisions(
        aeh=aeh,
        checkouts=provenance.checkouts,
        packages={name: provenance.pins.get(name) for name in _PACKAGES},
    )
    return RunManifest(
        config=config,
        config_name=config_path.name,
        config_sha256=sha256_file(config_path),
        revisions=revisions,
        seeds=seeds,
        hardware=hardware,
        policy=policy,
        backend=backend,
        cache=cache,
    )


def write_manifest(manifest: RunManifest, out_dir: Path) -> Path:
    """Write ``manifest.json`` into the run's results directory.

    Args:
        manifest: The manifest to store.
        out_dir: Existing results directory.

    Returns:
        Path of the written file.
    """
    path = out_dir / "manifest.json"
    path.write_text(json.dumps(manifest.model_dump(), indent=2, sort_keys=True) + "\n")
    return path
