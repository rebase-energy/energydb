"""Undirected edges: one row per unordered endpoint pair.

A border, a cable, an interconnector is one physical link whose flow can run
either way; its sign convention is the row's orientation (positive = from →
to). Storing it twice, once per orientation, is the classic duplicate the grid
map's own data carries (ES↔FR, ES↔PT, HU↔RS). ``edge_pair_undirected_uniq``
rules it out for edges whose ``data.directed`` is ``false`` without touching
the caller's from/to order, and without constraining directed edge types,
which legitimately have distinct meaning per orientation.

Live integration tests: skipped if ``TIMEDB_PG_DSN`` / ``TIMEDB_CH_URL``
aren't set.
"""

from __future__ import annotations

import os

import pytest
from energydb import Client
from energydb.errors import AlreadyExistsError

if not (os.environ.get("TIMEDB_PG_DSN") and os.environ.get("TIMEDB_CH_URL")):
    pytest.skip(
        "TIMEDB_PG_DSN / TIMEDB_CH_URL not set: skipping undirected edge tests",
        allow_module_level=True,
    )

UNDIRECTED = {"directed": False}


@pytest.fixture
def client():
    c = Client()
    c.delete()
    c.create()
    yield c
    c.delete()
    c.close()


@pytest.fixture
def zones(client):
    """Three zone nodes; returns their uuids keyed by name."""
    return {name: client.create_node(node_type="Zone", name=name) for name in ("SE3", "NO1", "DK1")}


def test_undirected_pair_is_unique_in_either_orientation(client, zones):
    client.create_edge_raw(edge_type="Border", from_node_uuid=zones["SE3"], to_node_uuid=zones["NO1"], data=UNDIRECTED)
    with pytest.raises(AlreadyExistsError) as excinfo:
        client.create_edge_raw(
            edge_type="Border", from_node_uuid=zones["NO1"], to_node_uuid=zones["SE3"], data=UNDIRECTED
        )
    assert "either orientation" in str(excinfo.value)


def test_orientation_is_preserved_not_normalised(client, zones):
    """The caller's from/to order IS the sign convention; the index must not
    make the row come back flipped."""
    edge_uuid = client.create_edge_raw(
        edge_type="Border", from_node_uuid=zones["NO1"], to_node_uuid=zones["SE3"], data=UNDIRECTED
    )
    row = client.get_edge(uuid=edge_uuid).get_raw()
    assert (row["from_node_uuid"], row["to_node_uuid"]) == (zones["NO1"], zones["SE3"])


def test_directed_types_allow_both_orientations(client, zones):
    """Without ``directed: false`` the partial index does not apply: A→B and
    B→A are two different edges, as they always were."""
    a = client.create_edge_raw(edge_type="Feeds", from_node_uuid=zones["SE3"], to_node_uuid=zones["NO1"])
    b = client.create_edge_raw(edge_type="Feeds", from_node_uuid=zones["NO1"], to_node_uuid=zones["SE3"])
    assert a != b


def test_named_parallel_undirected_edges_are_distinct(client, zones):
    """Parallel circuits between one pair differ by name, in either orientation."""
    client.create_edge_raw(edge_type="Border", from_node_uuid=zones["SE3"], to_node_uuid=zones["NO1"], data=UNDIRECTED)
    client.create_edge_raw(
        edge_type="Border", from_node_uuid=zones["NO1"], to_node_uuid=zones["SE3"], name="cable-2", data=UNDIRECTED
    )
    with pytest.raises(AlreadyExistsError):
        client.create_edge_raw(
            edge_type="Border", from_node_uuid=zones["SE3"], to_node_uuid=zones["NO1"], name="cable-2", data=UNDIRECTED
        )


def test_different_types_do_not_collide(client, zones):
    se3, no1 = zones["SE3"], zones["NO1"]
    client.create_edge_raw(edge_type="Border", from_node_uuid=se3, to_node_uuid=no1, data=UNDIRECTED)
    client.create_edge_raw(edge_type="Pipeline", from_node_uuid=no1, to_node_uuid=se3, data=UNDIRECTED)


def test_move_onto_the_reverse_of_an_existing_pair_conflicts(client, zones):
    client.create_edge_raw(edge_type="Border", from_node_uuid=zones["SE3"], to_node_uuid=zones["NO1"], data=UNDIRECTED)
    other = client.create_edge_raw(
        edge_type="Border", from_node_uuid=zones["SE3"], to_node_uuid=zones["DK1"], data=UNDIRECTED
    )
    with pytest.raises(AlreadyExistsError):
        client.get_edge(uuid=other).move_to(
            from_node=client.get_node(uuid=zones["NO1"]),
            to_node=client.get_node(uuid=zones["SE3"]),
        )


def test_flipping_directed_via_data_update_is_checked_too(client, zones):
    """``data.directed`` is part of the partial index's predicate, so turning a
    directed edge undirected must hit the same check as creating one."""
    client.create_edge_raw(edge_type="Border", from_node_uuid=zones["SE3"], to_node_uuid=zones["NO1"], data=UNDIRECTED)
    reverse = client.create_edge_raw(edge_type="Border", from_node_uuid=zones["NO1"], to_node_uuid=zones["SE3"])
    with pytest.raises(AlreadyExistsError):
        client.get_edge(uuid=reverse).update(UNDIRECTED)
