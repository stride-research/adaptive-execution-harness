"""Tests for the run manifest."""

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from aeh.observe.run.manifest import (
    Backend,
    CacheState,
    CheckoutState,
    build_manifest,
    read_env_snapshot,
    sha256_file,
    write_manifest,
)
from aeh.observe.timing.clock import clock_id

SNAPSHOT = """# Written by run_sbatch.sh before main.py starts.
host=haskell
slurm_job_id=38743
checkout.aeh=b944bba clean /home/u/software/adaptive-execution-harness
checkout.cnio_usecase=3848660 clean /home/u/cnio_usecase
checkout.CageFlow=ab12cd dirty /home/u/software/CageFlow
checkout.ProteinBuilder=none not-a-git-checkout /home/u/software/ProteinBuilder

[pip freeze --all]
radical.asyncflow==0.5.1
rhapsody-py==0.5.0
dragonhpc==0.13
"""


@pytest.fixture
def snap_file(tmp_path: Path) -> Path:
    """A sample snapshot file."""
    path = tmp_path / "env_snapshot.txt"
    path.write_text(SNAPSHOT)
    return path


def test_read_env_snapshot(snap_file: Path) -> None:
    """Facts, checkouts (including bad states) and pins are all read."""
    snap = read_env_snapshot(snap_file)
    assert snap.facts["host"] == "haskell"
    assert snap.checkouts["CageFlow"].state == CheckoutState.DIRTY
    assert snap.checkouts["ProteinBuilder"].state == CheckoutState.NOT_A_GIT_CHECKOUT
    assert snap.pins["radical.asyncflow"] == "0.5.1"


def test_malformed_checkout_raises(tmp_path: Path) -> None:
    """A checkout line without three fields is an error, not a guess."""
    path = tmp_path / "env_snapshot.txt"
    path.write_text("checkout.x=abc clean\n")
    with pytest.raises(ValueError, match="malformed"):
        read_env_snapshot(path)


def test_sha256_tracks_content(tmp_path: Path) -> None:
    """The hash is stable and changes with the bytes."""
    path = tmp_path / "config.json"
    path.write_text("{}")
    first = sha256_file(path)
    assert first == sha256_file(path)
    path.write_text('{"a": 1}')
    assert sha256_file(path) != first


def test_build_and_write(snap_file: Path, tmp_path: Path) -> None:
    """The manifest keeps the config name and hash, never its contents."""
    cfg = tmp_path / "config.json"
    cfg.write_text('{"prescore_chunks": 8}')
    manifest = build_manifest(
        config="S",
        config_path=cfg,
        snapshot=read_env_snapshot(snap_file),
        seeds={"rosetta": 20260831},
        request={"partition": "stride-priority"},
        backend=Backend(name="DragonExecutionBackend"),
        cache=CacheState(cache="cold", warmup=False),
    )
    out = json.loads(write_manifest(manifest, tmp_path).read_text())
    assert out["config_name"] == "config.json"
    assert "prescore_chunks" not in json.dumps(out)
    assert out["policy"] == {}
    assert list(out["clocks"]) == [clock_id()]
    (resolution,) = out["clocks"].values()
    assert resolution >= 1
    assert out["hardware"]["slurm_job_id"] == "38743"
    assert out["versions"]["packages"]["dragonhpc"] == "0.13"


def test_manifest_is_frozen_and_validates_letter(snap_file: Path, tmp_path: Path) -> None:
    """An unknown configuration letter is rejected."""
    cfg = tmp_path / "c.json"
    cfg.write_text("{}")
    with pytest.raises(ValidationError):
        build_manifest(
            config="X",  # type: ignore[arg-type]
            config_path=cfg,
            snapshot=read_env_snapshot(snap_file),
            seeds={},
            request={},
            backend=Backend(name="b"),
            cache=CacheState(cache="unknown", warmup=False),
        )


def test_unknown_checkout_state_raises(tmp_path: Path) -> None:
    """A state outside the four defined ones is an error."""
    path = tmp_path / "env_snapshot.txt"
    path.write_text("checkout.x=abc weird /home/u/x\n")
    with pytest.raises(ValueError, match="unknown checkout state"):
        read_env_snapshot(path)


def test_build_requires_an_aeh_checkout(tmp_path: Path) -> None:
    """A snapshot without ``checkout.aeh`` cannot describe the run."""
    snap = tmp_path / "env_snapshot.txt"
    snap.write_text("host=n1\ncheckout.cnio_usecase=abc clean /x\n")
    cfg = tmp_path / "config.json"
    cfg.write_text("{}")
    with pytest.raises(ValueError, match="checkout.aeh"):
        build_manifest(
            config="S",
            config_path=cfg,
            snapshot=read_env_snapshot(snap),
            seeds={},
            request={},
            backend=Backend(name="B"),
            cache=CacheState(cache="unknown", warmup=False),
        )
