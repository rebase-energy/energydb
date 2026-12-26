"""EnergyDB: Energy database extending TimeDB with hierarchical asset management."""

from typing import TYPE_CHECKING

from dotenv import load_dotenv

# cwd only, no upward tree-walk. override=False so an already-set env var wins
# over this dev fallback.
load_dotenv(".env")

# The Energy Data Model's names are offered here for convenience (``edb.Portfolio``,
# ``edb.wind.WindTurbine``) and loaded on first use (see ``__getattr__`` below):
# importing energydb, and working with raw rows, does not import the model.
if TYPE_CHECKING:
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

from timedatamodel import (  # noqa: E402
    DataShape,
    DataType,
    Frequency,
    TimeSeries,
    TimeSeriesType,
)

from energydb._io import ReadResult, WriteResult  # noqa: E402
from energydb._join import EdgeSeriesKey, SeriesKey, find  # noqa: E402
from energydb._sync import Client  # noqa: E402
from energydb._transaction import Transaction  # noqa: E402
from energydb.client import AsyncClient  # noqa: E402
from energydb.diff import EdgeChange, EdgeSnapshot, NodeChange, NodeSnapshot, TreeDiff  # noqa: E402
from energydb.errors import (  # noqa: E402
    AlreadyExistsError,
    AmbiguousEdgeError,
    ConfigurationError,
    EdgeNotFoundError,
    EnergyDBError,
    ManifestError,
    MembershipCycleError,
    NodeNotFoundError,
    NotFoundError,
    SeriesNotFoundError,
    UnchangedScopeError,
    UnknownElementTypeError,
    ValidationError,
)
from energydb.scope import EdgeScope, NodeScope  # noqa: E402
from energydb.units import IncompatibleUnitError  # noqa: E402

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

_EDM_NAMES = frozenset(
    {
        "Aggregate",
        "Area",
        "Asset",
        "battery",
        "BiddingZone",
        "build_metric",
        "building",
        "Collection",
        "ControlArea",
        "Country",
        "cross_border_flow",
        "Edge",
        "electricity_demand",
        "electricity_demand_area",
        "electricity_supply",
        "electricity_supply_area",
        "Element",
        "EnergyCommunity",
        "gas_demand",
        "gas_supply",
        "grid",
        "grid_frequency",
        "GridNode",
        "heating_demand",
        "heatpump",
        "hydro",
        "Kind",
        "Membership",
        "MultiSite",
        "Node",
        "NodeAsset",
        "Portfolio",
        "Quantity",
        "Reference",
        "Region",
        "Scope",
        "Sensor",
        "Site",
        "solar",
        "spot_price",
        "SynchronousArea",
        "temperature",
        "VirtualPowerPlant",
        "weather",
        "WeatherCell",
        "wind",
    }
)


def __getattr__(name: str):
    """Load an Energy Data Model name on first use (PEP 562)."""
    if name in _EDM_NAMES:
        import energydatamodel

        value = getattr(energydatamodel, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
