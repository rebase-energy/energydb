"""The Energy Data Model as a catalogue of standard types.

A model file may extend a standard type::

    import energydatamodel as edm
    from entitydb.datamodel import field, record_type

    @record_type
    class WindTurbine(edm.WindTurbine):
        owner_code: str | None = field()

Whoever reads that file needs to know what ``edm.WindTurbine`` is without
running the file. This module says it: each of ``energydatamodel``'s classes
described the way a model holds a type (its names, its fields with their
units and quantities), read off the class itself. :func:`standard_type` is the
catalogue ``entitydb.datamodel.load_model_source`` takes as ``standard``, and
:data:`VERSIONS` what it takes as ``versions``: the release these descriptions
are of, which the file names in its ``STANDARD``.

Nothing is copied: ``energydatamodel`` stays the one place its types are
written. A field is in the description when a model can hold its value (a
number, text, a yes/no, a date, one of a fixed set, a geometry); a power curve
held as a table is the class's own and is left out.
"""

from __future__ import annotations

import dataclasses
import datetime
import enum
import re
import types
import typing
from typing import Any

import energydatamodel as edm
from entitydb.datamodel import _attribute, default_names, default_title

# The modules a model file may import the standard types from.
MODULES = ("energydatamodel", "energydb")
# Which release of each the descriptions here are of: what a model file's STANDARD is checked against.
VERSIONS = dict.fromkeys(MODULES, edm.__version__)

# What every element carries as framework, not as a field of its type: a record
# has its own id and name, its parts and its time series are declared as such.
_FRAMEWORK = frozenset({"id", "name", "timeseries", "extra", "members", "tz", "from_element", "to_element", "directed"})
# Scaffolding of the hierarchy: never a type a workspace holds records of.
_ABSTRACT = frozenset({"Element", "Node", "Edge", "Asset", "NodeAsset", "EdgeAsset", "Collection", "Aggregate"})


def _kind(annotation: Any) -> tuple[str, list[str] | None] | None:
    """What a model can hold of a field annotated so: its attribute type and, for
    one of a fixed set, the options. None when a model cannot hold it."""
    if annotation is Any:
        return None
    members = typing.get_args(annotation) if typing.get_origin(annotation) in (typing.Union, types.UnionType) else ()
    candidates = [m for m in (members or (annotation,)) if m is not type(None)]
    for candidate in candidates:
        if not isinstance(candidate, type):
            continue
        if issubclass(candidate, enum.Enum):
            return "select", [str(member.value) for member in candidate]
        if candidate is bool:
            return "boolean", None
        if candidate in (int, float):
            return "number", None
        if candidate is str:
            return "text", None
        if candidate is datetime.datetime:
            return "timestamp", None
        if candidate is datetime.date:
            return "date", None
        if candidate.__module__.startswith("shapely"):
            return "geometry", None
    return None


def _summary(cls: type) -> str | None:
    """The first paragraph a class says about itself, when it says anything."""
    doc = cls.__dict__.get("__doc__")
    if not doc or doc.startswith(f"{cls.__name__}("):  # the signature a dataclass writes for itself
        return None
    said = " ".join(doc.strip().split("\n\n")[0].split())
    # The documentation's cross-references read as the plain name.
    return re.sub(r":\w+:`~?([^`]+)`", r"\1", said).replace("``", "")


def describe(cls: type) -> dict[str, Any]:
    """One standard type as a model holds it."""
    if not (isinstance(cls, type) and issubclass(cls, edm.Element) and dataclasses.is_dataclass(cls)):
        raise TypeError(f"{cls!r} is not an energydatamodel type")
    try:
        hints = typing.get_type_hints(cls)
    except Exception:  # noqa: BLE001 - an annotation that cannot be resolved describes nothing
        hints = {}
    attributes = []
    for f in dataclasses.fields(cls):
        if f.name in _FRAMEWORK:
            continue
        held = _kind(hints.get(f.name, f.type))
        if held is None:
            continue
        kind, options = held
        attributes.append(
            _attribute(
                slug=f.name,
                title=default_title(f.name),
                type=kind,
                options=options,
                unit=f.metadata.get("unit") if kind == "number" else None,
                quantity=f.metadata.get("quantity") if kind == "number" else None,
            )
        )
    slug, singular, plural = default_names(cls.__name__)
    return {
        "name": slug,
        "singular": singular,
        "plural": plural,
        "description": _summary(cls),
        "icon": None,
        "kind": "custom",
        "template": None,
        "template_version": None,
        "active": True,
        "attributes": attributes,
        "stats": [],
    }


def _classes() -> dict[str, type]:
    """Every class of the model by name, wherever in the package it is defined."""
    found: dict[str, type] = {}
    todo: list[type] = [edm.Element]
    while todo:
        for cls in todo.pop().__subclasses__():
            if cls.__module__.split(".")[0] == "energydatamodel":
                found[cls.__name__] = cls
                todo.append(cls)
    return found


def _standard_class(name: str) -> type | None:
    cls = _classes().get(name)
    if cls is None or name in _ABSTRACT:
        return None
    # A type whose records sit between two others is declared with its two ends, which a class does not say.
    return None if issubclass(cls, edm.Edge) else cls


def standard_type(module: str, name: str) -> dict[str, Any] | None:
    """The catalogue a model file is read with: the standard type a class
    extends (``edm.wind.WindTurbine``, or ``WindTurbine`` imported from
    ``energydatamodel.wind``), or None when ``module.name`` is not one."""
    if module.split(".")[0] not in MODULES:
        return None
    cls = _standard_class(name)
    return describe(cls) if cls is not None else None


def standard_types() -> dict[str, dict[str, Any]]:
    """Every standard type, by class name."""
    return {name: describe(cls) for name in sorted(_classes()) if (cls := _standard_class(name)) is not None}
