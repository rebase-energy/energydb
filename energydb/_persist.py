"""Write helpers: node/edge inserts, series registration, tree walks.

These helpers all take an open ``conn`` and do **not** commit. The caller
controls the transaction boundary, which is how ``client.register_tree``
gets the whole structure walk persisted atomically. ``register_tree_under``
is structure-only (no timeseries data); manifest data writes go through
``_io.write_manifest``.

Identity is the EDM ``Element.id`` (UUID7). ``register_tree_under`` is
create-only (it pre-validates that no payload uuid exists) and persists the
whole structure in three pipelined batches, nodes, edges, series, with
materialized paths computed client-side from the DFS walk, so a tree costs
a handful of round-trips instead of a few per row. Renames, moves, and
property edits go through the scope mutators on :class:`NodeScope`.
``create_edge`` keeps an ``ON CONFLICT`` upsert because it's exposed as
:meth:`Client.create_edge` and documented as idempotent. Edge endpoints are
written straight into the FK columns ``from_node_uuid`` / ``to_node_uuid``,
with no path resolution at write time.
"""

from __future__ import annotations

import contextlib
from typing import Any, Literal
from uuid import UUID

import energydatamodel as edm
import polars as pl
import psycopg
from energydatamodel.reference import Reference
from psycopg.types.json import Jsonb
from timedatamodel import TimeSeries, TimeSeriesType
from uuid6 import uuid7

from energydb import series as series_mod
from energydb.diff import EdgeChange, EdgeSnapshot, NodeChange, NodeSnapshot, TreeDiff
from energydb.errors import AlreadyExistsError, NodeNotFoundError, ValidationError
from energydb.models import SQL_SCHEMA_PREFIX as P
from energydb.serialization import serialize_edge, serialize_node
from energydb.series import SERIES_INSERT_COLUMNS, prepare_series_row, validate_name
from energydb.units import compute_unit_factor

# The effective namespace of the current connection, as raw SQL. Namespaced
# client views bind the GUC at checkout; root clients land in 'default' —
# mirrors models.NAMESPACE_DEFAULT so reads scope the same way writes stamp.
_NS_SQL = "COALESCE(NULLIF(current_setting('energydb.namespace', true), ''), 'default')"

# The edge_type of aggregate membership edges — the EDM class name, like every
# node_type, so raw rows reconstruct through the same registry.
MEMBERSHIP_EDGE_TYPE = edm.Membership.__name__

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
            edge_type=edm.Membership.__name__,
            name=DEFAULT_MEMBERSHIP_NAME,
            from_node_uuid=agg_uuid,
            to_node_uuid=member_uuid,
            data={},
        )

    return node_snaps, edge_snaps, node_objs, edge_objs, edm_obj.id, external_member_uuids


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
        await _register_one(conn, owner_col=owner_col, owner_uuid=owner_uuid, ts=ts)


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
