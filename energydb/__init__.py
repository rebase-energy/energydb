"""EnergyDB: entitydb with the Energy Data Model registered.

The database itself is :mod:`entitydb`: nodes, edges and time series, with no
idea what a type means. This package adds the energy model on top. Importing
it registers ``energydatamodel``'s classes as entitydb's object model, so
``register_tree``, ``get_tree``, ``NodeScope.get`` and the other typed entry
points speak ``edb.Site``, ``edb.wind.WindTurbine`` and the rest. Everything
entitydb offers is re-exported here, so ``import energydb as edb`` is all an
energy application needs.
"""

import sys as _sys
from typing import cast as _cast

from energydatamodel import (
    Aggregate,
    # Areas
    Area,
    # Semantic bases
    Asset,
    BiddingZone,
    Collection,
    ControlArea,
    Country,
    Edge,
    # Core hierarchy
    Element,
    EnergyCommunity,
    GridNode,
    # Quantities
    Kind,
    Membership,
    MultiSite,
    Node,
    NodeAsset,
    Portfolio,
    Quantity,
    Reference,
    Region,
    Scope,
    Sensor,
    # Containers
    Site,
    SynchronousArea,
    VirtualPowerPlant,
    WeatherCell,
    # Sub-namespaces
    battery,
    build_metric,
    building,
    # Vocabulary constructors
    cross_border_flow,
    electricity_demand,
    electricity_demand_area,
    electricity_supply,
    electricity_supply_area,
    gas_demand,
    gas_supply,
    grid,
    grid_frequency,
    heating_demand,
    heatpump,
    hydro,
    solar,
    spot_price,
    temperature,
    weather,
    wind,
)
from entitydb import (
    DEFAULT_MEMBERSHIP_NAME,
    MEMBERSHIP_EDGE_TYPE,
    AlreadyExistsError,
    AmbiguousEdgeError,
    AsyncClient,
    Client,
    ConfigurationError,
    EdgeChange,
    EdgeNotFoundError,
    EdgeScope,
    EdgeSeriesKey,
    EdgeSnapshot,
    EnergyDBError,
    EntityDBError,
    IncompatibleUnitError,
    ManifestError,
    MembershipCycleError,
    NodeChange,
    NodeNotFoundError,
    NodeScope,
    NodeSnapshot,
    NotFoundError,
    ObjectModel,
    ReadResult,
    SeriesKey,
    SeriesNotFoundError,
    Transaction,
    TreeDiff,
    UnchangedScopeError,
    UnknownElementTypeError,
    UnknownUnitError,
    ValidationError,
    WriteResult,
    find,
    register_object_model,
    registered_object_model,
)
from timedatamodel import (
    DataShape,
    DataType,
    Frequency,
    TimeSeries,
    TimeSeriesType,
)

from energydb import _edm

# Register the energy model: the typed entry points of every client in this
# process now build and read energydatamodel objects.
register_object_model(_cast("ObjectModel", _edm))  # the module itself is the model

# The modules that moved to entitydb keep their old import paths
# (``energydb.errors``, ``energydb.units``, ``energydb.models``, ...): each old
# name is the entitydb module itself, not a copy.
_this = _sys.modules[__name__]
for _name, _module in list(_sys.modules.items()):
    if _name.startswith("entitydb.") and "." not in (_short := _name.removeprefix("entitydb.")):
        _sys.modules.setdefault("energydb." + _short, _module)
        if not hasattr(_this, _short):
            setattr(_this, _short, _module)
del _this, _name, _module, _short

__all__ = [
    # Client
    "AsyncClient",
    "Client",
    "NodeScope",
    "EdgeScope",
    "Transaction",
    "ReadResult",
    "WriteResult",
    # By-path result keys
    "SeriesKey",
    "EdgeSeriesKey",
    "find",
    # Diff
    "TreeDiff",
    "NodeChange",
    "EdgeChange",
    "NodeSnapshot",
    "EdgeSnapshot",
    # Errors
    "EntityDBError",
    "EnergyDBError",
    "NotFoundError",
    "MembershipCycleError",
    "NodeNotFoundError",
    "EdgeNotFoundError",
    "SeriesNotFoundError",
    "AlreadyExistsError",
    "AmbiguousEdgeError",
    "ValidationError",
    "ManifestError",
    "UnchangedScopeError",
    "UnknownElementTypeError",
    "ConfigurationError",
    "IncompatibleUnitError",
    "UnknownUnitError",
    # Membership
    "MEMBERSHIP_EDGE_TYPE",
    "DEFAULT_MEMBERSHIP_NAME",
    # Object models
    "ObjectModel",
    "register_object_model",
    "registered_object_model",
    # Core hierarchy
    "Element",
    "Node",
    "Edge",
    "Reference",
    # Semantic bases
    "Asset",
    "NodeAsset",
    "GridNode",
    "Sensor",
    "Aggregate",
    "Collection",
    "Area",
    # Areas
    "BiddingZone",
    "ControlArea",
    "Country",
    "SynchronousArea",
    "WeatherCell",
    # Containers
    "Membership",
    "Portfolio",
    "Site",
    "MultiSite",
    "Region",
    "EnergyCommunity",
    "VirtualPowerPlant",
    # Time series types
    "TimeSeries",
    "DataType",
    "DataShape",
    "Frequency",
    "TimeSeriesType",
    # Vocabulary constructors
    "cross_border_flow",
    "electricity_demand",
    "electricity_demand_area",
    "electricity_supply",
    "electricity_supply_area",
    "gas_demand",
    "gas_supply",
    "grid_frequency",
    "heating_demand",
    "spot_price",
    "temperature",
    # Quantities
    "Kind",
    "Quantity",
    "Scope",
    "build_metric",
    # Sub-namespaces
    "battery",
    "building",
    "grid",
    "heatpump",
    "hydro",
    "solar",
    "weather",
    "wind",
]
