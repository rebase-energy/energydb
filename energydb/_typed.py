"""The core's door to the typed layer.

The core never imports a data model at import time. The few entry points that
take or return typed objects (``register_tree``, ``get_tree``, ``NodeScope.get``
and the like) call :func:`edm` when they run, so the model is loaded on first
use and a caller that only works with raw rows never needs it installed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from energydb.errors import ConfigurationError

if TYPE_CHECKING:
    from types import ModuleType


def edm() -> ModuleType:
    """:mod:`energydb._edm`, imported on first use."""
    try:
        from energydb import _edm
    except ModuleNotFoundError as exc:
        if exc.name != "energydatamodel":
            raise
        raise ConfigurationError(
            "this call takes or returns Energy Data Model objects and needs the 'energydatamodel' "
            "package; the methods ending in _raw work on plain rows without it"
        ) from exc
    return _edm
