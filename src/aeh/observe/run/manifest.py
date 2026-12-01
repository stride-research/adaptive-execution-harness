"""Run manifest: what a run was, written once at start so results stay comparable."""

from __future__ import annotations

import hashlib
import json
from dataclasses import field
from enum import StrEnum
from pathlib import Path
from typing import Literal

from pydantic import ConfigDict, TypeAdapter
from pydantic.dataclasses import dataclass

from aeh.observe.timing.clock import clock_id, resolution_ns

ConfigLetter = Literal["S", "A", "H", "D", "G"]
_FREEZE_MARK = "[pip freeze --all]"
_PACKAGES = ("radical.asyncflow", "rhapsody-py", "dragonhpc")
_STRICT = ConfigDict(strict=True, extra="forbid")


class CheckoutState(StrEnum):
    """State of one source checkout when the run started."""

    CLEAN = "clean"  # git reported a commit and no modified tracked files
    DIRTY = "dirty"  # git reported a commit, but tracked files differ from it (uncommitted code)
    NOT_A_GIT_CHECKOUT = "not-a-git-checkout"  # directory exists but git could not read it
    MISSING = "missing"  # the directory does not exist


@dataclass(frozen=True, config=_STRICT)
class Checkout:
    """One source checkout, as recorded by env_snapshot.txt.

    Attributes:
        sha: Commit hash, or ``none`` when git could not report one.
        state: Whether the tree matched that commit, or why that is unknown.
        root: Repository root on the machine that ran.
    """

    sha: str
    state: CheckoutState
    root: str


@dataclass(frozen=True, config=_STRICT)
class EnvSnapshot:
    """Parsed env_snapshot.txt, the environment the run script recorded before starting.

    Attributes:
        facts: Plain ``key=value`` lines (host, slurm_job_id, python, ...).
        checkouts: One ``Checkout`` per ``checkout.<name>`` line.
        pins: Package versions from the ``pip freeze`` section.
    """

    facts: dict[str, str]
    checkouts: dict[str, Checkout]
    pins: dict[str, str]


@dataclass(frozen=True, config=_STRICT)
class Versions:
    """Exact code versions of the run.

    Attributes:
        checkouts: Every checkout in the snapshot, e.g. ``aeh``, ``cnio_usecase``, ``CageFlow``.
        packages: asyncflow, rhapsody and dragon versions, ``None`` if not installed.
    """

    checkouts: dict[str, Checkout]
    packages: dict[str, str | None]


@dataclass(frozen=True, config=_STRICT)
class Hardware:
    """Where the run executed and what was requested.

    Attributes:
        host: Node hostname.
        slurm_job_id: Job id, ``None`` outside Slurm.
        request: Allocation request as submitted (partition, qos, gres, cpus, mem).
    """

    host: str | None
    slurm_job_id: str | None
    request: dict[str, str]


@dataclass(frozen=True, config=_STRICT)
class Backend:
    """Execution backend facts.

    Attributes:
        name: Backend class, e.g. ``DragonExecutionBackend``.
        facts: Further facts (version, pool size, affinity cap), stringified.
    """

    name: str
    facts: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, config=_STRICT)
class CacheState:
    """Cache and warmup state at run start.

    Attributes:
        cache: ``cold``, ``warm`` or ``unknown``.
        warmup: Whether a warmup run preceded this one.
    """

    cache: Literal["cold", "warm", "unknown"]
    warmup: bool


@dataclass(frozen=True, config=_STRICT)
class RunManifest:
    """Everything needed to tell two runs apart.

    Attributes:
        config: Experiment configuration letter.
        config_name: File name of the config the run used.
        config_sha256: Hash of that file's bytes.
        versions: Code versions.
        seeds: Seed mapping, stable task or stage name to seed.
        hardware: Host and allocation request.
        backend: Execution backend facts.
        cache: Cache and warmup state.
        clock_id: The driver process's monotonic clock domain.
        clock_resolution_ns: That clock's resolution, as the operating system states it.
        policy: Free-form policy settings, empty when no policy is in use.
    """

    config: ConfigLetter
    config_name: str
    config_sha256: str
    versions: Versions
    seeds: dict[str, int]
    hardware: Hardware
    backend: Backend
    cache: CacheState
    clock_id: str
    clock_resolution_ns: int
    policy: dict[str, str] = field(default_factory=dict)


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


def read_env_snapshot(path: Path) -> EnvSnapshot:
    """Parse an env_snapshot.txt written by run_sbatch.sh.

    Args:
        path: Location of env_snapshot.txt.

    Returns:
        Host facts, one ``Checkout`` per checkout line and the pinned package versions.

    Raises:
        FileNotFoundError: If the file is missing.
        ValueError: If a checkout line is malformed or has an unknown state.
    """
    head, _, freeze = path.read_text().partition(_FREEZE_MARK)
    facts: dict[str, str] = {}
    checkouts: dict[str, Checkout] = {}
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
        try:
            checkouts[name] = Checkout(sha=sha, state=CheckoutState(state), root=root)
        except ValueError as err:
            raise ValueError(f"unknown checkout state {state!r} for {name}") from err
    pins = dict(
        line.split("==", 1) for line in freeze.splitlines() if "==" in line and " " not in line
    )
    return EnvSnapshot(facts=facts, checkouts=checkouts, pins=pins)


def build_manifest(
    *,
    config: ConfigLetter,
    config_path: Path,
    snapshot: EnvSnapshot,
    seeds: dict[str, int],
    request: dict[str, str],
    backend: Backend,
    cache: CacheState,
    policy: dict[str, str] | None = None,
) -> RunManifest:
    """Assemble a manifest, reusing what the environment snapshot already recorded.

    Args:
        config: Experiment configuration letter.
        config_path: Config file the run used. Only its name and hash are kept.
        snapshot: Parsed env_snapshot.txt. Must contain a ``checkout.aeh`` line.
        seeds: Seed mapping by stable task or stage name.
        request: Allocation request as submitted.
        backend: Execution backend facts.
        cache: Cache and warmup state.
        policy: Free-form policy settings. Omit when no policy is in use.

    Returns:
        The run manifest.

    Raises:
        ValueError: If the snapshot has no ``aeh`` checkout.
    """
    if "aeh" not in snapshot.checkouts:
        raise ValueError("env snapshot has no checkout.aeh line")
    slurm_id = snapshot.facts.get("slurm_job_id")
    hardware = Hardware(
        host=snapshot.facts.get("host"),
        slurm_job_id=None if slurm_id in (None, "none") else slurm_id,
        request=request,
    )
    versions = Versions(
        checkouts=snapshot.checkouts,
        packages={name: snapshot.pins.get(name) for name in _PACKAGES},
    )
    return RunManifest(
        config=config,
        config_name=config_path.name,
        config_sha256=sha256_file(config_path),
        versions=versions,
        seeds=seeds,
        hardware=hardware,
        policy=policy or {},
        backend=backend,
        cache=cache,
        clock_id=clock_id(),
        clock_resolution_ns=resolution_ns(),
    )


def write_manifest(manifest: RunManifest, out_dir: Path) -> Path:
    """Write ``manifest.json`` into the run's results directory.

    Args:
        manifest: The manifest to store.
        out_dir: Existing results directory.

    Returns:
        Path of the written file.
    """
    data = TypeAdapter(RunManifest).dump_python(manifest, mode="json")
    path = out_dir / "manifest.json"
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
    return path
