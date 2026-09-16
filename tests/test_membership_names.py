"""Named membership: the edge ``name`` is the relationship.

An aggregate can group the same node under several relationships (a country's
``zones`` and its ``plants``), and ``edge_uniq`` keeps them apart by name. The
default name is ``"members"``; ``register_tree`` stamps it too, so a Portfolio
built from EDM and one built through ``add_member`` look the same on disk.

Live integration tests: skipped if ``TIMEDB_PG_DSN`` / ``TIMEDB_CH_URL``
aren't set.
"""

from __future__ import annotations

import os

import energydb as edb
import pytest
from energydb import Client
from energydb._persist import DEFAULT_MEMBERSHIP_NAME
from energydb.errors import AlreadyExistsError, EdgeNotFoundError, MembershipCycleError

if not (os.environ.get("TIMEDB_PG_DSN") and os.environ.get("TIMEDB_CH_URL")):
    pytest.skip(
        "TIMEDB_PG_DSN / TIMEDB_CH_URL not set: skipping membership name tests",
        allow_module_level=True,
    )


@pytest.fixture
def client():
    c = Client()
    c.delete()
    c.create()
    yield c
    c.delete()
    c.close()


@pytest.fixture
def graph(client):
    """A country and two zones, unlinked."""
    return {
        "sweden": client.create_node(node_type="Country", name="Sweden"),
        "se1": client.create_node(node_type="Zone", name="SE1"),
        "se2": client.create_node(node_type="Zone", name="SE2"),
    }


def test_default_membership_name(client, graph):
    edge_uuid = client.get_node(uuid=graph["sweden"]).add_member(graph["se1"])
    assert client.get_edge(uuid=edge_uuid).get_raw()["name"] == DEFAULT_MEMBERSHIP_NAME == "members"


def test_same_pair_under_two_names_is_two_edges(client, graph):
    country = client.get_node(uuid=graph["sweden"])
    default_edge = country.add_member(graph["se1"])
    zones_edge = country.add_member(graph["se1"], name="zones")
    assert default_edge != zones_edge

    everything = client.members_raw([graph["sweden"]])[graph["sweden"]]
    assert [m["uuid"] for m in everything] == [graph["se1"], graph["se1"]]
    assert sorted(m["relationship"] for m in everything) == ["members", "zones"]

    only_zones = client.members_raw([graph["sweden"]], name="zones")[graph["sweden"]]
    assert [(m["uuid"], m["relationship"]) for m in only_zones] == [(graph["se1"], "zones")]
    assert len(country.members(name="members")) == 1
    assert country.members(name="plants") == []


def test_same_pair_same_name_twice_conflicts(client, graph):
    country = client.get_node(uuid=graph["sweden"])
    country.add_member(graph["se1"], name="zones")
    with pytest.raises(AlreadyExistsError):
        country.add_member(graph["se1"], name="zones")


def test_remove_member_is_name_aware(client, graph):
    country = client.get_node(uuid=graph["sweden"])
    country.add_member(graph["se1"])
    country.add_member(graph["se1"], name="zones")

    country.remove_member(graph["se1"], name="zones")
    left = client.members_raw([graph["sweden"]])[graph["sweden"]]
    assert [m["relationship"] for m in left] == ["members"]

    with pytest.raises(EdgeNotFoundError):
        country.remove_member(graph["se1"], name="zones")
    # The default name still removes the unqualified membership.
    country.remove_member(graph["se1"])
    assert client.members_raw([graph["sweden"]])[graph["sweden"]] == []


def test_cycle_guard_spans_names(client, graph):
    """A loop is a loop whatever the relationships along it are called."""
    client.get_node(uuid=graph["sweden"]).add_member(graph["se1"], name="zones")
    with pytest.raises(MembershipCycleError):
        client.get_node(uuid=graph["se1"]).add_member(graph["sweden"], name="countries")


def test_register_tree_names_its_membership_edges(client):
    portfolio = edb.Portfolio(name="Fleet", members=[edb.Site(name="Site A"), edb.Site(name="Site B")])
    client.register_tree(portfolio)
    edges = client.list_edges_raw(edge_type="Membership")
    assert len(edges) == 2
    assert {e["name"] for e in edges} == {DEFAULT_MEMBERSHIP_NAME}


def test_transaction_creates_grouping_and_members_atomically(client, graph):
    """``Transaction.create_node`` + ``add_member`` in one commit: the shape a
    collection create takes."""
    with client.transaction() as txn:
        group = txn.create_node(node_type="collection", name="Nordic grid", data={"rules": []})
        txn.get_node(uuid=group).add_member(graph["se1"])
        txn.get_node(uuid=group).add_member(graph["se2"])
        preview = txn.preview()
        txn.commit()
    assert len(preview.node_changes) == 1 and len(preview.edge_changes) == 2
    members = client.members_raw([group])[group]
    assert [m["uuid"] for m in members] == [graph["se1"], graph["se2"]]
