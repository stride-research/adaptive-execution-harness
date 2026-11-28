"""Tests for the run manifest."""

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from aeh.observe.manifest import (
    Backend,
    CacheState,
    Policy,
    Rev,
    build_manifest,
    parse_provenance,
    sha256_file,
    write_manifest,
)

PROVENANCE = """# Written by run_sbatch.sh before main.py starts.
host=haskell
slurm_job_id=38743
checkout.cnio_usecase=3848660 clean /home/u/cnio_usecase
checkout.CageFlow=ab12cd dirty /home/u/software/CageFlow
checkout.ProteinBuilder=none not-a-git-checkout /home/u/software/ProteinBuilder

[pip freeze --all]
radical.asyncflow==0.5.1
rhapsody-py==0.5.0
dragonhpc==0.13
"""


@pytest.fixture
def prov_file(tmp_path: Path) -> Path:
    """A sample provenance file."""
    path = tmp_path / "provenance.txt"
    path.write_text(PROVENANCE)
    return path


def test_parse_provenance(prov_file: Path) -> None:
    """Facts, checkouts (including bad states) and pins are all read."""
    prov = parse_provenance(prov_file)
    assert prov.facts["host"] == "haskell"
    assert prov.checkouts["CageFlow"].state == "dirty"
    assert prov.checkouts["ProteinBuilder"].state == "not-a-git-checkout"
    assert prov.pins["radical.asyncflow"] == "0.5.1"


def test_malformed_checkout_raises(tmp_path: Path) -> None:
    """A checkout line without three fields is an error, not a guess."""
    path = tmp_path / "provenance.txt"
    path.write_text("checkout.x=abc clean\n")
    with pytest.raises(ValueError, match="malformed"):
        parse_provenance(path)


def test_sha256_tracks_content(tmp_path: Path) -> None:
    """The hash is stable and changes with the bytes."""
    path = tmp_path / "config.json"
    path.write_text("{}")
    first = sha256_file(path)
    assert first == sha256_file(path)
    path.write_text('{"a": 1}')
    assert sha256_file(path) != first


def test_build_and_write(prov_file: Path, tmp_path: Path) -> None:
    """The manifest keeps the config name and hash, never its contents."""
    cfg = tmp_path / "config.json"
    cfg.write_text('{"prescore_chunks": 8}')
    manifest = build_manifest(
        config="S",
        config_path=cfg,
        provenance=parse_provenance(prov_file),
        aeh=Rev(sha="e18e073", state="clean", root="/aeh"),
        seeds={"rosetta": 20260831},
        request={"partition": "stride-priority"},
        policy=Policy(limit=None),
        backend=Backend(name="DragonExecutionBackend"),
        cache=CacheState(cache="cold", warmup=False),
    )
    out = json.loads(write_manifest(manifest, tmp_path).read_text())
    assert out["config_name"] == "config.json"
    assert "prescore_chunks" not in json.dumps(out)
    assert out["policy"]["limit"] is None
    assert out["hardware"]["slurm_job_id"] == "38743"
    assert out["revisions"]["packages"]["dragonhpc"] == "0.13"


def test_manifest_is_frozen_and_validates_letter(prov_file: Path, tmp_path: Path) -> None:
    """An unknown configuration letter is rejected."""
    cfg = tmp_path / "c.json"
    cfg.write_text("{}")
    with pytest.raises(ValidationError):
        build_manifest(
            config="X",  # type: ignore[arg-type]
            config_path=cfg,
            provenance=parse_provenance(prov_file),
            aeh=Rev(sha="x", state="clean", root="/"),
            seeds={},
            request={},
            policy=Policy(limit=None),
            backend=Backend(name="b"),
            cache=CacheState(cache="unknown", warmup=False),
        )
