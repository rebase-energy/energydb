"""The core/model line: energydb works on raw rows without the Energy Data Model.

``energydb._edm`` is the one module that imports ``energydatamodel``. These
tests hold that line three ways: by reading the source, by importing the
package in a fresh interpreter where ``energydatamodel`` cannot be imported at
all, and by checking the typed conveniences still arrive on first use.
"""

from __future__ import annotations

import ast
import subprocess
import sys
import textwrap
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent / "energydb"
BOUNDARY = "_edm.py"


def _runtime_imports(path: Path) -> set[str]:
    """Top-level names a module imports when it is loaded or run.

    Imports under ``if TYPE_CHECKING:`` are skipped: they never execute.
    """
    found: set[str] = set()

    def visit(node: ast.AST) -> None:
        if isinstance(node, ast.If) and "TYPE_CHECKING" in ast.unparse(node.test):
            for child in node.orelse:
                visit(child)
            return
        if isinstance(node, ast.Import):
            found.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            found.add(node.module.split(".")[0])
        for child in ast.iter_child_nodes(node):
            visit(child)

    visit(ast.parse(path.read_text()))
    return found


def test_only_the_boundary_module_imports_the_model():
    offenders = sorted(
        path.name
        for path in PACKAGE.glob("*.py")
        # __init__ loads model names on first use, inside __getattr__.
        if path.name not in (BOUNDARY, "__init__.py") and "energydatamodel" in _runtime_imports(path)
    )
    assert offenders == []


def _run(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, timeout=120)


def test_the_core_imports_with_the_model_absent():
    """Every core module loads with ``energydatamodel`` made unimportable."""
    result = _run(
        """
        import importlib, pkgutil, sys

        class Blocked:
            def find_spec(self, name, path=None, target=None):
                if name.split(".")[0] == "energydatamodel":
                    raise ModuleNotFoundError(f"No module named {name!r}", name="energydatamodel")

        sys.meta_path.insert(0, Blocked())

        import energydb
        for module in pkgutil.iter_modules(energydb.__path__):
            if module.name not in ("_edm", "serialization"):
                importlib.import_module(f"energydb.{module.name}")

        assert "energydatamodel" not in sys.modules
        # The raw surface and the time series types are all there.
        assert energydb.AsyncClient.create_node and energydb.AsyncClient.list_nodes_raw
        assert energydb.TimeSeries and energydb.DataType

        # A typed call says what is missing, as energydb's own error.
        from energydb._typed import edm
        try:
            edm()
        except energydb.ConfigurationError as exc:
            assert "energydatamodel" in str(exc)
        else:
            raise AssertionError("the typed layer loaded without the model")
        print("ok")
        """
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_importing_energydb_does_not_load_the_model():
    result = _run(
        """
        import sys
        import energydb
        assert "energydatamodel" not in sys.modules
        assert energydb.Portfolio.__name__ == "Portfolio"   # first use loads it
        assert "energydatamodel" in sys.modules
        assert energydb.wind.WindTurbine
        from energydb import Site, Reference, grid
        print("ok")
        """
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_every_offered_model_name_resolves():
    import energydatamodel
    import energydb

    for name in energydb._EDM_NAMES:
        assert name in energydb.__all__
        assert getattr(energydb, name) is getattr(energydatamodel, name)


def test_the_membership_word_matches_the_model():
    import energydatamodel
    from energydb._persist import MEMBERSHIP_EDGE_TYPE

    assert energydatamodel.Membership.__name__ == MEMBERSHIP_EDGE_TYPE
