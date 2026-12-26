"""Serialization between EnergyDataModel objects and database rows.

Kept as the public name; the code lives in :mod:`energydb._edm`, the one
module that imports ``energydatamodel``.
"""

from energydb._edm import (
    _build_storage_dict,
    _lookup_type,
    _type_registry,
    reconstruct_edge,
    reconstruct_node,
    serialize_edge,
    serialize_node,
)

__all__ = [
    "_build_storage_dict",
    "_lookup_type",
    "_type_registry",
    "reconstruct_edge",
    "reconstruct_node",
    "serialize_edge",
    "serialize_node",
]
