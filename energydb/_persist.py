"""Write helpers of the core: node/edge inserts from a type and a ``data``
dict, series registration, snapshot fetches.

These helpers all take an open ``conn`` and do **not** commit. The caller
controls the transaction boundary. Nothing here knows a data model: a row's
type is a string stored verbatim and its ``data`` a JSON object. Persisting
Energy Data Model objects (``register_tree``, the typed ``create_edge``) is
:mod:`energydb._edm`, built on these.

Edge endpoints are written straight into the FK columns ``from_node_uuid`` /
``to_node_uuid``, with no path resolution at write time.
"""

from __future__ import annotations

import contextlib
from typing import Any, Literal
from uuid import UUID

import polars as pl
import psycopg
from psycopg.types.json import Jsonb
from timedatamodel import TimeSeries, TimeSeriesType
from uuid6 import uuid7

from energydb import series as series_mod
from energydb.diff import EdgeSnapshot, NodeSnapshot
from energydb.errors import AlreadyExistsError, NodeNotFoundError, ValidationError
from energydb.models import SQL_SCHEMA_PREFIX as P
from energydb.series import validate_name
from energydb.units import compute_unit_factor

# The effective namespace of the current connection, as raw SQL. Namespaced
# client views bind the GUC at checkout; root clients land in 'default' —
# mirrors models.NAMESPACE_DEFAULT so reads scope the same way writes stamp.
_NS_SQL = "COALESCE(NULLIF(current_setting('energydb.namespace', true), ''), 'default')"

# The edge_type of aggregate membership edges. The core owns the word: it is
# what the membership queries filter on, whatever data model is registered.
# The Energy Data Model names its class the same, so those rows reconstruct
# through its registry (``energydb._edm`` asserts the two agree).
MEMBERSHIP_EDGE_TYPE = "Membership"

# Membership edges carry the *relationship* they express in ``name``: an
# aggregate may group the same node under several named relationships (a
# country's ``zones`` and its ``plants``), and edge_uniq tells them apart by
# name. Unqualified membership (``add_member(x)``, ``register_tree``) uses this.
DEFAULT_MEMBERSHIP_NAME = "members"

# The constraints that mean "this edge already exists", keyed by the DB name
# PostgreSQL reports in ``diag.constraint_name``.
_EDGE_CONFLICT_MESSAGES = {
    "edge_uniq": (
        "An edge with this (edge_type, from_node_uuid, to_node_uuid, name) already exists{collision} "
        "Parallel edges between the same endpoints are supported, but each needs a distinct "
        "name (an unnamed edge counts as a name of its own, so there can be only one)."
    ),
    "edge_pair_undirected_uniq": (
        "An undirected edge of this type already connects these two nodes, in either orientation{collision} "
        "An undirected edge is one physical link, so a second one between the same pair needs a "
        "distinct name."
    ),
}


@contextlib.asynccontextmanager
async def map_edge_conflict():
    """Map an edge uniqueness violation to :class:`AlreadyExistsError`.

    Two constraints say "already exists": ``edge_uniq`` on the ordered
    ``(edge_type, from_node_uuid, to_node_uuid, name)`` with ``NULLS NOT
    DISTINCT`` (so two unnamed edges on the same pair and type collide), and
    ``edge_pair_undirected_uniq`` on the unordered pair for edges whose
    ``data.directed`` is ``false``. Either fires when a *new* edge, or a rename /
    move / data update of an existing one, lands on a key another edge occupies.
    Wrap the statement rather than the whole transaction: the caller owns the
    transaction boundary, and every other integrity error stays untouched.

    PostgreSQL's DETAIL line already names the colliding key, so it is quoted
    verbatim rather than re-derived; the raise site does not need to know which
    column the caller was changing.
    """
    try:
        yield
    except psycopg.errors.UniqueViolation as exc:
        diag = getattr(exc, "diag", None)
        message = _EDGE_CONFLICT_MESSAGES.get(getattr(diag, "constraint_name", None) or "")
        if message is None:
            raise
        detail = (getattr(diag, "message_detail", None) or "").strip()
        collision = f": {detail}" if detail else "."
        raise AlreadyExistsError(message.format(collision=collision)) from exc


async def create_node_raw(
    conn,
    *,
    node_type: str,
    name: str,
    data: dict | None = None,
    parent_uuid: UUID | None,
    uuid: UUID | None = None,
) -> UUID:
    """Insert one node from a type slug + ``data`` dict, with no EDM object.

    Generic, EDM-free counterpart to :func:`create_node`: ``node_type`` is
    stored verbatim and the caller's ``data`` becomes the JSONB blob. Mints a
    uuid7 when ``uuid`` is omitted, validates ``name``, and materializes
    ``path`` from the parent. Caller controls the transaction (no commit). A
    colliding ``(parent_uuid, name)`` pair surfaces as a DB uniqueness error.
    """
    uuid_val: UUID = uuid if uuid is not None else uuid7()
    validate_name(name, kind="node")

    if parent_uuid is None:
        path = name
    else:
        parent_row = await (
            await conn.execute(
                f"SELECT path FROM {P}node WHERE uuid = %s",
                (parent_uuid,),
            )
        ).fetchone()
        if parent_row is None:
            raise NodeNotFoundError(f"parent_uuid={parent_uuid} does not exist", uuid=parent_uuid)
        path = f"{parent_row[0]}/{name}"

    await conn.execute(
        f"INSERT INTO {P}node (uuid, node_type, name, parent_uuid, path, data) VALUES (%s, %s, %s, %s, %s, %s)",
        (uuid_val, node_type, name, parent_uuid, path, Jsonb(data or {})),
    )
    return uuid_val


def _reject_self_loop(from_node_uuid: UUID, to_node_uuid: UUID) -> None:
    """An edge connects two DISTINCT nodes.

    :meth:`EdgeScope.move_to` has always enforced this; creation now does
    too, so an edge can never be created in a state a move would refuse.
    """
    if from_node_uuid == to_node_uuid:
        raise ValidationError("Edge endpoints must be distinct nodes.")


async def create_edge_raw(
    conn,
    *,
    edge_type: str,
    from_node_uuid: UUID,
    to_node_uuid: UUID,
    name: str | None = None,
    data: dict | None = None,
    uuid: UUID | None = None,
) -> UUID:
    """Insert one edge from a type slug + ``data`` dict, with no EDM object.

    Generic, EDM-free counterpart to :func:`create_edge`, mirroring
    :func:`create_node_raw`: ``edge_type`` is stored verbatim and the caller's
    ``data`` becomes the JSONB blob. Create-only (no uuid upsert): a collision
    on the multigraph key ``(edge_type, from, to, name)`` raises
    :class:`AlreadyExistsError`, and two identical endpoints raise
    :class:`~energydb.errors.ValidationError`. Endpoints must already exist
    in the caller's namespace — a missing (or foreign, under RLS) endpoint surfaces as the FK
    violation. Caller controls the transaction (no commit).
    """
    uuid_val: UUID = uuid if uuid is not None else uuid7()
    _reject_self_loop(from_node_uuid, to_node_uuid)
    if name is not None:
        validate_name(name, kind="edge")
    async with map_edge_conflict():
        await conn.execute(
            f"INSERT INTO {P}edge (uuid, edge_type, name, from_node_uuid, to_node_uuid, data) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (uuid_val, edge_type, name, from_node_uuid, to_node_uuid, Jsonb(data or {})),
        )
    return uuid_val


def _reject_membership_cycles(pairs: list[tuple[UUID, UUID]]) -> None:
    """Raise :class:`ValidationError` if the membership pairs contain a cycle."""
    adj: dict[UUID, list[UUID]] = {}
    for a, b in pairs:
        adj.setdefault(a, []).append(b)
    done: set[UUID] = set()
    for start in adj:
        if start in done:
            continue
        stack: list[tuple[UUID, int]] = [(start, 0)]
        on_path: set[UUID] = {start}
        while stack:
            node, i = stack[-1]
            targets = adj.get(node, ())
            if i < len(targets):
                stack[-1] = (node, i + 1)
                nxt = targets[i]
                if nxt in on_path:
                    raise ValidationError(f"Membership cycle in payload involving {nxt}.")
                if nxt not in done and nxt in adj:
                    stack.append((nxt, 0))
                    on_path.add(nxt)
            else:
                stack.pop()
                on_path.discard(node)
                done.add(node)


async def _existing_uuids(conn, node_uuids: list[UUID], edge_uuids: list[UUID]) -> tuple[list[UUID], list[UUID]]:
    """The subsets of the payload's node/edge uuids that already exist.

    One round-trip for both tables (UNION ALL over the two indexed probes);
    this is the create-only pre-check on ``register_tree``. Lighter than
    ``_fetch_nodes_by_uuids`` / ``_fetch_edges_by_uuids`` when the caller
    only needs to know *whether* the rows exist.
    """
    rows = await (
        await conn.execute(
            f"SELECT 0 AS kind, uuid FROM {P}node WHERE uuid = ANY(%s) "
            f"UNION ALL SELECT 1, uuid FROM {P}edge WHERE uuid = ANY(%s)",
            (node_uuids, edge_uuids),
        )
    ).fetchall()
    return [r[1] for r in rows if r[0] == 0], [r[1] for r in rows if r[0] == 1]


async def _fetch_nodes_by_uuids(conn, uuids: list[UUID]) -> dict[UUID, NodeSnapshot]:
    if not uuids:
        return {}
    rows = await (
        await conn.execute(
            f"SELECT uuid, node_type, name, parent_uuid, data FROM {P}node WHERE uuid = ANY(%s)",
            (uuids,),
        )
    ).fetchall()
    return {
        r[0]: NodeSnapshot(uuid=r[0], node_type=r[1], name=r[2], parent_uuid=r[3], data=dict(r[4] or {})) for r in rows
    }


async def _fetch_edges_by_uuids(conn, uuids: list[UUID]) -> dict[UUID, EdgeSnapshot]:
    if not uuids:
        return {}
    rows = await (
        await conn.execute(
            f"SELECT uuid, edge_type, name, from_node_uuid, to_node_uuid, data FROM {P}edge WHERE uuid = ANY(%s)",
            (uuids,),
        )
    ).fetchall()
    return {
        r[0]: EdgeSnapshot(
            uuid=r[0],
            edge_type=r[1],
            name=r[2],
            from_node_uuid=r[3],
            to_node_uuid=r[4],
            data=dict(r[5] or {}),
        )
        for r in rows
    }


def _ts_register_args(ts: TimeSeries) -> dict[str, Any]:
    """Normalize a ``TimeSeries``' registration fields.

    Shared by the single-row path (:func:`_register_one`, via
    ``create_edge``) and the batched ``register_tree`` path, so both agree
    on field extraction and the required-field errors.
    """
    name = ts.name
    data_type = str(ts.data_type).lower() if ts.data_type is not None else None
    ts_type = ts.timeseries_type
    timeseries_type = ts_type.value if isinstance(ts_type, TimeSeriesType) else (str(ts_type) if ts_type else None)

    if name is None:
        raise ValidationError("ts.name is required")
    if data_type is None:
        raise ValidationError(f"ts.data_type is required for {name!r}")
    if timeseries_type is None:
        raise ValidationError(f"ts.timeseries_type is required for {name!r} (FLAT | OVERLAPPING)")

    return {
        "data_type": data_type,
        "name": name,
        "canonical_unit": ts.unit,
        "timeseries_type": timeseries_type,
        "description": ts.description,
    }


async def _register_one(
    conn,
    *,
    owner_col: Literal["node_uuid", "edge_uuid"],
    owner_uuid: UUID,
    ts: TimeSeries,
) -> int:
    """Register one series row using ``series_mod.register_series``."""
    return await series_mod.register_series(conn, owner_col=owner_col, owner_uuid=owner_uuid, **_ts_register_args(ts))


def apply_manifest_unit_conversion(resolved: pl.DataFrame) -> pl.DataFrame:
    """Multiply ``value`` by per-series ``unit → canonical_unit`` factor.

    Operates on the unique (unit, canonical_unit) pairs so factor lookup runs
    once per pair rather than per row.
    """
    pairs = resolved.select(["unit", "canonical_unit"]).unique()
    factor_rows: list[dict[str, Any]] = []
    for row in pairs.iter_rows(named=True):
        u = row["unit"]
        cu = row["canonical_unit"]
        f = compute_unit_factor(u, cu) if u else None
        factor_rows.append({"unit": u, "canonical_unit": cu, "_factor": float(f) if f is not None else 1.0})

    factor_df = pl.DataFrame(
        factor_rows,
        schema={"unit": pl.Utf8, "canonical_unit": pl.Utf8, "_factor": pl.Float64},
    )
    return (
        resolved.join(factor_df, on=["unit", "canonical_unit"], how="left")
        .with_columns((pl.col("value") * pl.col("_factor")).alias("value"))
        .drop("_factor")
    )
