"""Smoke test: every AEH subpackage imports."""

import importlib

import pytest

PACKAGES = ["aeh", "aeh.contract", "aeh.observe", "aeh.handle", "aeh.core", "aeh.adapters.cnio"]


@pytest.mark.parametrize("name", PACKAGES)
def test_imports(name: str) -> None:
    """Each subpackage can be imported."""
    assert importlib.import_module(name).__doc__
