"""The Energy Data Model on the core: the one module that imports ``energydatamodel``.

Everything else in the package stores and reads rows whose type is a string
and whose ``data`` is a JSON object, and never needs to know what the type
means. This module is where typed objects meet those rows:

* **Rows <-> objects.** Each EDM element maps to a single row: structural
  columns (``uuid``, ``node_type`` / ``edge_type``, ``name``, FK uuids) plus
  the ``data`` JSONB carrying every remaining field (geometry, tz,
  commissioning date, the domain properties). Thin layer over EDM's JSON
  round-trip (``energydatamodel.json_io``). Identity is ``Element.id``
  (UUID7), round-tripped as the row's ``uuid``.
* **Trees.** ``register_tree_under`` walks an EDM tree and persists it in
  three pipelined batches (nodes, edges, series) with materialized paths
  computed client-side, so a tree costs a handful of round-trips. Create-only.
  ``create_edge`` upserts one typed edge by its id.

The core reaches this module through function-level imports at the typed
entry points (``register_tree``, ``get_tree``, ``NodeScope.get`` and the
like), so ``import energydb`` and every raw-row method work without
``energydatamodel`` installed. ``tests/test_core_boundary.py`` holds that line.
"""

from __future__ import annotations

from functools import cache
from typing import Any, Literal
from uuid import UUID

import energydatamodel as edm
from energydatamodel.json_io import get_registry
from energydatamodel.reference import Reference
from psycopg.types.json import Jsonb
from uuid6 import uuid7

from energydb import series as series_mod
from energydb._persist import (
    _NS_SQL,
    DEFAULT_MEMBERSHIP_NAME,
    MEMBERSHIP_EDGE_TYPE,
    _existing_uuids,
    _reject_membership_cycles,
    _reject_self_loop,
    _ts_register_args,
    map_edge_conflict,
)
from energydb.diff import EdgeChange, EdgeSnapshot, NodeChange, NodeSnapshot, TreeDiff
from energydb.errors import AlreadyExistsError, NodeNotFoundError, UnknownElementTypeError, ValidationError
from energydb.models import SQL_SCHEMA_PREFIX as P
from energydb.series import SERIES_INSERT_COLUMNS, prepare_series_row, validate_name

# The core stores membership edges under its own constant; the EDM class must
# carry the same name for those rows to reconstruct through the registry.
assert edm.Membership.__name__ == MEMBERSHIP_EDGE_TYPE

__all__ = [
    "Reference",
    "create_edge",
    "reconstruct_edge",
    "reconstruct_node",
    "register_tree_under",
    "serialize_edge",
    "serialize_node",
]

# id round-trips via the uuid column, not the data JSONB blob, as do all
# fields stored as their own columns.
_NODE_EXCLUDES = {"id", "timeseries"}
_EDGE_EXCLUDES = {"id", "from_element", "to_element", "timeseries"}


@cache
def _type_registry() -> dict[str, type]:
    """Name → class lookup for every EDM Element subclass.

    Cached for the process lifetime: most lookups hit the same handful of
    classes, so we don't want to re-walk the registry on every reconstruct
    call. :func:`_lookup_type` refreshes this once on a miss, so a class
    whose module is imported after the first reconstruct call is still found.
    """
    return get_registry()


def _lookup_type(name: str) -> type | None:
    """Look up an EDM class by its registered name, refreshing once on a miss.

    ``_type_registry()`` snapshots the registry at first use and is cached
    for the process lifetime; without a refresh, a class whose module is
    imported after that first call would stay permanently invisible here.
    """
    cls = _type_registry().get(name)
    if cls is not None:
        return cls
    _type_registry.cache_clear()
    return _type_registry().get(name)


def _build_storage_dict(row: dict[str, Any], *, type_col: str) -> dict[str, Any]:
    """Build the JSON dict that ``edm.element_from_json`` consumes.

    Pulls the JSONB ``data`` blob, stamps the structural columns
    (``__type__``, ``name``, ``id``) back on, and returns the result.
    """
    data = dict(row.get("data") or {})
    data["__type__"] = row[type_col]
    if row.get("name"):
        data["name"] = row["name"]
    uuid_val = row["uuid"]
    data["id"] = str(uuid_val) if isinstance(uuid_val, UUID) else uuid_val
    return data


def serialize_node(edm_obj) -> dict[str, Any]:
    """Convert any EDM Node to a dict suitable for database insertion.

    Returns a dict with structural columns (``uuid``, ``node_type``, ``name``)
    and a JSONB-wrapped ``data`` blob carrying everything else. Children are
    excluded; tree structure is stored via the ``parent_uuid`` column.
    """
    storage = edm.element_to_storage_dict(edm_obj, extra_excludes=_NODE_EXCLUDES)
    node_type = storage.pop("__type__")
    name = storage.pop("name", None) or node_type
    return {
        "uuid": edm_obj.id,
        "node_type": node_type,
        "name": name,
        "data": Jsonb(storage),
    }


def reconstruct_node(row: dict[str, Any]):
    """Reconstruct an EDM Node from a database row dict.

    Expects ``row`` to have ``uuid``, ``node_type``, ``name``, and ``data`` (a
    plain dict as returned by psycopg for JSONB columns).

    The reconstructed element's ``id`` is populated from ``row["uuid"]`` so
    the in-memory identity matches the persistent identity.
    """
    node_type = row["node_type"]
    cls = _lookup_type(node_type)
    if cls is None:
        raise UnknownElementTypeError(
            f"Unknown node type: {node_type!r} is not in the EDM registry - import the "
            "module that defines it before reading"
        )
    if not issubclass(cls, (edm.Node, edm.Collection)):
        raise TypeError(f"node table row has type {node_type} which is not a Node or Collection subclass")

    return edm.element_from_json(_build_storage_dict(row, type_col="node_type"))


def serialize_edge(edm_obj) -> dict[str, Any]:
    """Convert an EDM Edge to a dict suitable for database insertion.

    The edge name is a human label, not an identifier (the triple
    ``(edge_type, from_node_uuid, to_node_uuid)`` is the upsert key).
    ``from_element`` / ``to_element`` are excluded from ``data``; they're
    stored as ``from_node_uuid`` / ``to_node_uuid`` FK columns.
    """
    storage = edm.element_to_storage_dict(edm_obj, extra_excludes=_EDGE_EXCLUDES)
    edge_type = storage.pop("__type__")
    name = storage.pop("name", None)
    return {
        "uuid": edm_obj.id,
        "edge_type": edge_type,
        "name": name,
        "data": Jsonb(storage),
    }


def reconstruct_edge(row: dict[str, Any]):
    """Reconstruct an EDM Edge from a database row dict.

    Expects ``row`` to have ``uuid``, ``edge_type``, ``name``, ``data``,
    ``from_node_uuid``, ``to_node_uuid``. Endpoints are returned as
    :class:`Reference` objects holding the endpoint uuids, with no path
    round-trip needed.
    """
    edge_type = row["edge_type"]
    cls = _lookup_type(edge_type)
    if cls is None:
        raise UnknownElementTypeError(
            f"Unknown edge type: {edge_type!r} is not in the EDM registry - import the "
            "module that defines it before reading"
        )
    if not issubclass(cls, edm.Edge):
        raise TypeError(f"edge table row has type {edge_type} which is not an Edge subclass")

    # The FK columns are authoritative for endpoints, so they are attached after
    # element_from_json and overwrite any stale refs left in data.
    obj = edm.element_from_json(_build_storage_dict(row, type_col="edge_type"))
    from_uuid = row.get("from_node_uuid")
    to_uuid = row.get("to_node_uuid")
    if from_uuid is not None:
        obj.from_element = Reference(from_uuid if isinstance(from_uuid, UUID) else UUID(str(from_uuid)))
    if to_uuid is not None:
        obj.to_element = Reference(to_uuid if isinstance(to_uuid, UUID) else UUID(str(to_uuid)))
    return obj


async def create_edge(
    conn,
    edm_obj,
    *,
    tree_root: edm.Element | None = None,
) -> UUID:
    """Upsert one edge.

    Endpoint UUIDs come from ``edm_obj.from_element`` / ``to_element``
    (:class:`Reference`). When ``tree_root`` is provided, every endpoint
    UUID must be reachable in ``tree_root``'s :class:`Index`; cross-tree edges
    are rejected here. Pass ``tree_root=None`` for standalone edges
    where the caller has already verified endpoint existence.

    Identity is ``edm_obj.id``. ``ON CONFLICT (uuid)`` updates the row's
    payload, name, endpoints, and edge_type (the last only on insert: the
    unique key would not allow changing it, but the same-uuid update passes
    through cleanly). Identity staying UUID-based is
    what keeps this upsert unaffected by the multigraph key: a *new* uuid
    colliding on ``(edge_type, from, to, name)`` raises
    :class:`~energydb.errors.AlreadyExistsError` asking for a distinct name.
    """
    row_data = serialize_edge(edm_obj)
    uuid_val: UUID = row_data["uuid"]
    if row_data["name"] is not None:
        validate_name(row_data["name"], kind="edge")

    from_uuid = _endpoint_uuid(edm_obj, "from_element", tree_root)
    to_uuid = _endpoint_uuid(edm_obj, "to_element", tree_root)
    _reject_self_loop(from_uuid, to_uuid)

    async with map_edge_conflict():
        row = await (
            await conn.execute(
                f"""
            INSERT INTO {P}edge (uuid, edge_type, name, from_node_uuid, to_node_uuid, data)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (uuid) DO UPDATE
              SET name           = EXCLUDED.name,
                  from_node_uuid = EXCLUDED.from_node_uuid,
                  to_node_uuid   = EXCLUDED.to_node_uuid,
                  data           = EXCLUDED.data,
                  updated_at     = now()
              WHERE edge.edge_type = EXCLUDED.edge_type
            RETURNING uuid
            """,
                (uuid_val, row_data["edge_type"], row_data["name"], from_uuid, to_uuid, row_data["data"]),
            )
        ).fetchone()

    if row is None:
        existing = await (
            await conn.execute(
                f"SELECT edge_type FROM {P}edge WHERE uuid = %s",
                (uuid_val,),
            )
        ).fetchone()
        if existing is None:
            raise RuntimeError("edge upsert returned no row and follow-up SELECT found nothing")
        if existing[0] != row_data["edge_type"]:
            raise AlreadyExistsError(
                f"Cannot persist {row_data['edge_type']!r} with id={uuid_val}: a "
                f"{existing[0]!r} with the same id already exists. "
                f"Edge type is immutable for a given id."
            )

    await _register_descriptors(conn, owner_col="edge_uuid", owner_uuid=uuid_val, edm_obj=edm_obj)
    return uuid_val


def _endpoint_uuid(edm_obj, attr: str, tree_root: edm.Element | None) -> UUID:
    """Pull a ``Reference`` off ``edm_obj.<attr>`` and return its uuid.

    When ``tree_root`` is given, the endpoint uuid must resolve against the
    tree's index; cross-tree edges are rejected. When ``tree_root`` is
    None, only the uuid value is required (caller is responsible for
    ensuring endpoint existence, typically by having created standalone
    nodes in a previous call).
    """
    ref = getattr(edm_obj, attr, None)
    if ref is None:
        raise ValidationError(f"Edge {attr} is unset; cannot persist edge.")
    if not isinstance(ref, Reference):
        raise TypeError(f"Edge {attr} must be a Reference, got {type(ref).__name__}.")
    uuid_val = ref.id

    if tree_root is not None:
        index = tree_root.index()
        if uuid_val not in index:
            raise ValidationError(
                f"Edge {attr} refers to {uuid_val} which is not in the tree rooted at "
                f"{type(tree_root).__name__}({getattr(tree_root, 'name', None)!r}). "
                f"Cross-tree edges are not supported."
            )
    return uuid_val


async def register_tree_under(
    conn,
    edm_obj,
    *,
    parent_uuid: UUID | None,
    dry_run: bool = False,
) -> tuple[UUID, TreeDiff]:
    """Walk the EDM tree DFS, insert nodes/edges, register series.

    Structure-only. Caller manages the transaction. Raises if any
    ``TimeSeries`` on the tree has a non-empty df attached; write data
    separately via ``client.write(df, ...)``.

    Creates only. Raises :class:`ValueError` if any node or edge UUID in
    the payload already exists in the DB. To modify existing rows, use the
    scope mutators (:meth:`NodeScope.rename`, ``.update``, ``.delete``,
    ``.move_to``) or batch them with :meth:`Client.transaction`.

    ``dry_run=True`` returns the computed :class:`TreeDiff` without
    writing anything. The transaction is left open; callers should roll
    back or commit nothing.

    Returns a ``(root_uuid, TreeDiff)`` pair. The diff is always populated
    (empty in trivial / no-op cases).
    """
    _validate_no_inline_data(edm_obj)

    target_nodes, target_edges, node_objs, edge_objs, root_uuid, external_member_uuids = _collect_target_state(
        edm_obj, parent_uuid
    )
    existing_node_uuids, existing_edge_uuids = await _existing_uuids(
        conn, list(target_nodes.keys()), list(target_edges.keys())
    )

    # Reference members must already exist in this namespace. The composite
    # endpoint FKs would also catch this, but late and with an opaque error.
    if external_member_uuids:
        rows = await (
            await conn.execute(
                f"SELECT uuid FROM {P}node WHERE uuid = ANY(%s) AND namespace = {_NS_SQL}",
                (external_member_uuids,),
            )
        ).fetchall()
        missing = set(external_member_uuids) - {r[0] for r in rows}
        if missing:
            listing = ", ".join(str(u) for u in sorted(missing, key=str))
            raise NodeNotFoundError(f"Membership Reference(s) to non-existent node(s): {listing}")

    if existing_node_uuids or existing_edge_uuids:
        parts = []
        if existing_node_uuids:
            parts.append(f"node uuid(s): {', '.join(str(u) for u in existing_node_uuids)}")
        if existing_edge_uuids:
            parts.append(f"edge uuid(s): {', '.join(str(u) for u in existing_edge_uuids)}")
        raise AlreadyExistsError(
            f"register_tree is create-only; the payload contains "
            f"{len(existing_node_uuids)} node(s) and {len(existing_edge_uuids)} "
            f"edge(s) whose UUIDs already exist ({'; '.join(parts)}). "
            f"To modify existing rows use scope mutators "
            f"(client.get_node(...).rename(), .update(), .delete(), .move_to()) "
            f"or batch them with client.transaction()."
        )

    diff = TreeDiff(
        node_changes=[NodeChange(old=None, new=s) for s in target_nodes.values()],
        edge_changes=[EdgeChange(old=None, new=s) for s in target_edges.values()],
    )

    if dry_run:
        return root_uuid, diff

    # Paths are materialized client-side from the DFS walk, so the only per-tree
    # lookup is the graft parent's path, which doubles as its existence check.
    parent_path: str | None = None
    if parent_uuid is not None:
        parent_row = await (await conn.execute(f"SELECT path FROM {P}node WHERE uuid = %s", (parent_uuid,))).fetchone()
        if parent_row is None:
            raise NodeNotFoundError(f"parent_uuid={parent_uuid} does not exist", uuid=parent_uuid)
        parent_path = parent_row[0]

    paths: dict[UUID, str] = {}
    node_rows: list[tuple] = []
    for uid, snap in target_nodes.items():  # DFS order: parent before child, as the FK chain needs
        validate_name(snap.name, kind="node")
        if snap.parent_uuid is None:
            path = snap.name
        elif snap.parent_uuid in paths:
            path = f"{paths[snap.parent_uuid]}/{snap.name}"
        else:  # the payload root, grafted under the existing parent
            path = f"{parent_path}/{snap.name}"
        paths[uid] = path
        node_rows.append((uid, snap.node_type, snap.name, snap.parent_uuid, path, Jsonb(snap.data)))

    # Plain INSERTs are safe because the create-only pre-check above guarantees
    # none of these uuids exist. A colliding (parent_uuid, name) still raises.
    edge_rows: list[tuple] = []
    for snap in target_edges.values():
        if snap.name is not None:
            validate_name(snap.name, kind="edge")
        edge_rows.append(
            (snap.uuid, snap.edge_type, snap.name, snap.from_node_uuid, snap.to_node_uuid, Jsonb(snap.data))
        )

    series_rows = _collect_series_rows(node_objs, edge_objs)

    # The conflict mapping wraps the pipeline, not the edge statement: a
    # pipelined error surfaces at sync-on-exit, not at the execute that caused
    # it. Non-edge_uniq violations propagate untouched.
    async with map_edge_conflict(), conn.pipeline(), conn.cursor() as cur:
        await cur.executemany(
            f"INSERT INTO {P}node (uuid, node_type, name, parent_uuid, path, data) VALUES (%s, %s, %s, %s, %s, %s)",
            node_rows,
        )
        if edge_rows:
            await cur.executemany(
                f"INSERT INTO {P}edge (uuid, edge_type, name, from_node_uuid, to_node_uuid, data) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                edge_rows,
            )
        if series_rows:
            await cur.executemany(
                f"INSERT INTO {P}series ({', '.join(SERIES_INSERT_COLUMNS)}) "
                f"VALUES ({', '.join(['%s'] * len(SERIES_INSERT_COLUMNS))})",
                series_rows,
            )
    return root_uuid, diff


# Param indices into a prepare_series_row tuple (see SERIES_INSERT_COLUMNS).
_S_DT = SERIES_INSERT_COLUMNS.index("data_type")
_S_NAME = SERIES_INSERT_COLUMNS.index("name")
_S_UNIT = SERIES_INSERT_COLUMNS.index("canonical_unit")
_S_RET = SERIES_INSERT_COLUMNS.index("retention")


def _collect_series_rows(node_objs: dict[UUID, Any], edge_objs: dict[UUID, Any]) -> list[tuple]:
    """One validated INSERT tuple per unique series declaration on the tree.

    Every owner is freshly created by this call, so the only possible
    conflict is a duplicate declaration inside the payload itself. Mirroring
    :func:`energydb.series.register_series`'s DB-driven contract: identical
    duplicates collapse to one row (the single-row path would have returned
    the existing series_id), duplicates that disagree on the immutable
    fields (canonical_unit, retention) raise.
    """
    rows: dict[tuple, tuple] = {}
    for owner_col, objs in (("node_uuid", node_objs), ("edge_uuid", edge_objs)):
        for uid, obj in objs.items():
            for ts in getattr(obj, "timeseries", None) or []:
                row = prepare_series_row(owner_col=owner_col, owner_uuid=uid, **_ts_register_args(ts))
                key = (owner_col, uid, row[_S_DT], row[_S_NAME])
                prev = rows.get(key)
                if prev is None:
                    rows[key] = row
                elif (prev[_S_UNIT], prev[_S_RET]) != (row[_S_UNIT], row[_S_RET]):
                    raise AlreadyExistsError(
                        f"Series ({owner_col}={uid}, data_type={row[_S_DT]!r}, name={row[_S_NAME]!r}) "
                        f"is declared twice on the tree with conflicting immutable fields: "
                        f"canonical_unit={prev[_S_UNIT]!r} vs {row[_S_UNIT]!r}, "
                        f"retention={prev[_S_RET]!r} vs {row[_S_RET]!r}."
                    )
    return list(rows.values())


def _collect_target_state(
    edm_obj,
    parent_uuid: UUID | None,
) -> tuple[
    dict[UUID, NodeSnapshot],
    dict[UUID, EdgeSnapshot],
    dict[UUID, Any],
    dict[UUID, Any],
    UUID,
    list[UUID],
]:
    """Walk the EDM tree once; collect node/edge snapshots and EDM-object refs.

    Returns ``(node_snaps, edge_snaps, node_objs, edge_objs, root_uuid,
    external_member_uuids)``. ``node_objs`` is in DFS order so iterating it
    satisfies parent-before-child for FK resolution. ``edge_objs`` is filled
    in a second linear pass over the queued edges, after every node has been
    seen: that is the only way to validate that edge endpoints aren't
    cross-tree.

    **Aggregates** (``MEMBERS_ARE_EDGES`` containers: Portfolio, MultiSite,
    EnergyCommunity, VirtualPowerPlant) get association semantics: their
    ``members`` become :class:`Membership` edge snapshots instead of child
    nodes. A ``Reference`` member links an already-existing node (collected
    into ``external_member_uuids`` for the caller's existence pre-check); an
    inline ``Element`` member is created as a **sibling of the payload root**
    (grafted under the same ``parent_uuid``, i.e. a top-level root when the
    payload is) and then linked. Deleting the aggregate later severs edges
    only — members outlive it.
    """
    node_snaps: dict[UUID, NodeSnapshot] = {}
    node_objs: dict[UUID, Any] = {}
    edge_queue: list[Any] = []
    membership_pairs: list[tuple[UUID, UUID]] = []  # (aggregate, member)
    external_refs: set[UUID] = set()

    def _visit(obj, parent_ref: UUID | None) -> None:
        if isinstance(obj, edm.Edge):
            edge_queue.append(obj)
            return
        if isinstance(obj, Reference):
            raise ValidationError(
                "A Reference can only appear as a member of an aggregate "
                "(Portfolio, MultiSite, EnergyCommunity, VirtualPowerPlant); "
                "containment children must be full Elements."
            )
        if obj.id in node_snaps:
            raise AlreadyExistsError(
                f"Duplicate UUID {obj.id} on two distinct nodes in the tree. Each Element must have a unique id."
            )
        row = serialize_node(obj)
        node_snaps[obj.id] = NodeSnapshot(
            uuid=obj.id,
            node_type=row["node_type"],
            name=row["name"],
            parent_uuid=parent_ref,
            data=row["data"].obj,
        )
        node_objs[obj.id] = obj
        if getattr(type(obj), "MEMBERS_ARE_EDGES", False):
            seen_members: set[UUID] = set()
            for m in obj.members:
                if isinstance(m, edm.Edge):
                    raise ValidationError("An Edge cannot be a member of an aggregate.")
                mid = m.id
                if mid in seen_members:
                    continue  # listing a member twice is a no-op, not two edges
                seen_members.add(mid)
                if isinstance(m, Reference):
                    external_refs.add(mid)
                else:
                    # Inline member → sibling of the payload root, never nested
                    # under the aggregate (association, not containment).
                    _visit(m, parent_uuid)
                membership_pairs.append((obj.id, mid))
        else:
            for child in obj.children():
                _visit(child, obj.id)

    _visit(edm_obj, parent_uuid)

    # A Reference may point at another element of this same payload — that is
    # an internal link, not an external lookup.
    external_member_uuids = [u for u in external_refs if u not in node_snaps]

    # Membership must stay acyclic. Only payload-internal cycles are possible
    # here: pre-existing DB edges cannot point at nodes that don't exist yet.
    _reject_membership_cycles(membership_pairs)

    edge_snaps: dict[UUID, EdgeSnapshot] = {}
    edge_objs: dict[UUID, Any] = {}
    for child in edge_queue:
        if child.id in edge_snaps:
            raise AlreadyExistsError(f"Duplicate UUID {child.id} on two distinct edges in the tree.")
        row = serialize_edge(child)
        from_uuid = _endpoint_uuid(child, "from_element", edm_obj)
        to_uuid = _endpoint_uuid(child, "to_element", edm_obj)
        if from_uuid not in node_snaps:
            raise ValidationError(f"Edge {child.id} from_element {from_uuid} is not in the tree.")
        if to_uuid not in node_snaps:
            raise ValidationError(f"Edge {child.id} to_element {to_uuid} is not in the tree.")
        edge_snaps[child.id] = EdgeSnapshot(
            uuid=child.id,
            edge_type=row["edge_type"],
            name=row["name"],
            from_node_uuid=from_uuid,
            to_node_uuid=to_uuid,
            data=row["data"].obj,
        )
        edge_objs[child.id] = child

    # Membership edges are synthesized (uuid7-minted) rather than authored, so
    # they skip the cross-tree endpoint validation above: the "to" side may
    # legitimately be an external, already-persisted node.
    for agg_uuid, member_uuid in membership_pairs:
        eid = uuid7()
        edge_snaps[eid] = EdgeSnapshot(
            uuid=eid,
            edge_type=MEMBERSHIP_EDGE_TYPE,
            name=DEFAULT_MEMBERSHIP_NAME,
            from_node_uuid=agg_uuid,
            to_node_uuid=member_uuid,
            data={},
        )

    return node_snaps, edge_snaps, node_objs, edge_objs, edm_obj.id, external_member_uuids


def _validate_no_inline_data(edm_obj) -> None:
    """Raise if any node/edge in the tree carries non-empty TimeSeries data.

    ``register_tree()`` is structure-only: every ``TimeSeries`` on
    ``element.timeseries`` must be metadata-only (``df=None``). Data is
    written separately via :meth:`client.write`.
    """

    def _check(obj):
        ts_list = getattr(obj, "timeseries", None) or []
        for ts in ts_list:
            if ts.df is not None and ts.df.height > 0:
                obj_name = getattr(obj, "name", "<unnamed>")
                raise ValidationError(
                    f"register_tree() received {obj_name!r} with inline timeseries data "
                    f"(name={ts.name!r}, rows={ts.df.height}). register_tree() is "
                    f"structure-only: write data separately with client.write(df)."
                )
        for child in obj.children():
            # A Reference in containment members is invalid, but that is
            # _collect_target_state's error to raise with full context — and
            # references to existing nodes carry no inline data to check.
            if isinstance(child, Reference):
                continue
            _check(child)

    _check(edm_obj)


async def _register_descriptors(
    conn,
    *,
    owner_col: Literal["node_uuid", "edge_uuid"],
    owner_uuid: UUID,
    edm_obj,
) -> None:
    """Walk ``edm_obj.timeseries`` and register every entry on this owner."""
    for ts in getattr(edm_obj, "timeseries", None) or []:
        await series_mod.register_series(conn, owner_col=owner_col, owner_uuid=owner_uuid, **_ts_register_args(ts))
