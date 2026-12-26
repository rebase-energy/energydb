"""energydb is entitydb with the Energy Data Model registered."""

from __future__ import annotations

import subprocess
import sys
import textwrap


def _run(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, timeout=120)


def test_importing_energydb_registers_the_energy_model():
    result = _run(
        """
        import entitydb
        assert entitydb.registered_object_model() is None
        import energydb
        from energydb import _edm
        assert entitydb.registered_object_model() is _edm
        assert isinstance(_edm, entitydb.ObjectModel)
        print("ok")
        """
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_energydb_offers_everything_entitydb_does():
    import energydb
    import entitydb

    for name in entitydb.__all__:
        assert getattr(energydb, name) is getattr(entitydb, name), name
    assert energydb.Client is entitydb.Client


def test_the_old_module_paths_are_the_entitydb_modules():
    """``energydb.errors`` and the other modules that moved still import, as the same objects."""
    import importlib

    import energydb  # noqa: F401
    import entitydb

    for name in ("errors", "units", "models", "client", "scope", "diff", "paths"):
        old = importlib.import_module(f"energydb.{name}")
        assert old is importlib.import_module(f"entitydb.{name}")
        assert getattr(energydb, name) is old
    assert importlib.import_module("energydb.errors").NodeNotFoundError is entitydb.NodeNotFoundError


def test_the_membership_word_matches_the_model():
    import energydatamodel
    import entitydb

    assert energydatamodel.Membership.__name__ == entitydb.MEMBERSHIP_EDGE_TYPE
