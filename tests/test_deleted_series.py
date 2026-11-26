"""A delete notes every series it takes out, and leaves the values for later.

Removing one series' values from ClickHouse costs a pass over every part of
the values table, so no delete does it. The declaration goes, a row in
``deleted_series`` says what it was and why it went, and a later cleanup
removes the values of many series at once. These tests pin what gets noted
for each kind of delete, and that the values are out of reach meanwhile.

Skipped if TIMEDB_PG_DSN or TIMEDB_CH_URL are not set, like the integration
suite.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import energydb as edb
import polars as pl
import psycopg
import pytest
from energydatamodel.reference import Reference
from energydb import Client
from energydb.models import SQL_SCHEMA_PREFIX as P

if not (os.environ.get("TIMEDB_PG_DSN") and os.environ.get("TIMEDB_CH_URL")):
    pytest.skip(
        "TIMEDB_PG_DSN / TIMEDB_CH_URL not set: skipping deleted-series tests",
        allow_module_level=True,
    )

BASE = datetime(2026, 1, 1, tzinfo=UTC)


def _values(n: int = 3) -> pl.DataFrame:
    return pl.DataFrame(
        {"valid_time": [BASE + timedelta(hours=i) for i in range(n)], "value": [float(i) for i in range(n)]}
    )


def _sql(query: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(os.environ["TIMEDB_PG_DSN"]) as conn:
        return conn.execute(query, params).fetchall()


def _noted() -> dict[int, dict]:
    """``deleted_series`` by series id."""
    cols = (
        "series_id",
        "namespace",
        "node_uuid",
        "edge_uuid",
        "data_type",
        "name",
        "retention",
        "cause",
        "actor_type",
        "actor_id",
        "cleaned_at",
    )
    return {
        row[0]: dict(zip(cols, row, strict=True)) for row in _sql(f"SELECT {', '.join(cols)} FROM {P}deleted_series")
    }


def _declared() -> set[int]:
    return {row[0] for row in _sql(f"SELECT series_id FROM {P}series")}


def _node(name: str) -> UUID:
    return _sql(f"SELECT uuid FROM {P}node WHERE name = %s", (name,))[0][0]


def _series(scope, name: str) -> int:
    """A FLAT series with three stored values on ``scope``; its id."""
    sid = scope.register_series(name=name, canonical_unit="MW", data_type="actual", timeseries_type="FLAT")
    scope.write(_values(), data_type="actual", name=name)
    return sid


@pytest.fixture
def client():
    c = Client()
    c.delete()
    c.create()
    yield c
    c.delete()
    c.close()


@pytest.fixture
def world(client):
    """The site S with turbines T1 and T2, a member of portfolio P; and the
    buses BusA and BusB, members of Grid, joined by the line L1. A portfolio's
    members are roots of their own, linked to it by a membership edge.
    One series on each of S, T1, T2, BusA and L1: their ids by owner name."""
    turbines = [edb.wind.WindTurbine(name=name, capacity=3.5) for name in ("T1", "T2")]
    client.register_tree(edb.Portfolio(name="P", members=[edb.Site(name="S", members=turbines)]))
    bus_a = edb.grid.JunctionPoint(name="BusA")
    bus_b = edb.grid.JunctionPoint(name="BusB")
    client.register_tree(edb.Portfolio(name="Grid", members=[bus_a, bus_b]))
    line = client.create_edge(
        edb.grid.Line(name="L1", capacity=500, from_element=Reference(bus_a), to_element=Reference(bus_b))
    )
    ids = {
        "S": _series(client.get_node("S"), "load"),
        "T1": _series(client.get_node("S", "T1"), "power"),
        "T2": _series(client.get_node("S", "T2"), "power"),
        "BusA": _series(client.get_node("BusA"), "voltage"),
        "L1": _series(client.get_edge(uuid=line), "flow"),
    }
    return client, ids, line


def test_deleting_a_series_notes_it_and_keeps_the_values_out_of_reach(world):
    client, ids, _ = world
    sid = ids["T1"]

    assert client.delete_series_raw([sid]) == 1

    assert sid not in _declared()
    assert _noted() == {
        sid: {
            "series_id": sid,
            "namespace": "default",
            "node_uuid": _node("T1"),
            "edge_uuid": None,
            "data_type": "actual",
            "name": "power",
            "retention": "forever",
            "cause": "series",
            "actor_type": None,
            "actor_id": None,
            "cleaned_at": None,
        }
    }
    # The values are still stored, which is what the note is for ...
    assert client.td.read(series_ids=[sid]).height == 3
    # ... and a series declared under the same name is a new one, with none of them.
    again = client.get_node("S", "T1").register_series(
        name="power", canonical_unit="MW", data_type="actual", timeseries_type="FLAT"
    )
    assert again != sid
    assert client.td.read(series_ids=[again]).height == 0
    # Deleting what is already gone deletes, and notes, nothing.
    assert client.delete_series_raw([sid]) == 0
    assert set(_noted()) == {sid}


def test_the_actor_bound_on_a_view_is_noted(world):
    client, ids, _ = world
    who = uuid4()
    view = client.namespace("default", actor=("user", who))

    assert view.delete_series_raw([ids["T1"], ids["T2"]]) == 2

    noted = _noted()
    assert set(noted) == {ids["T1"], ids["T2"]}
    assert {(row["actor_type"], row["actor_id"]) for row in noted.values()} == {("user", who)}


def test_deleting_a_node_notes_the_series_of_its_whole_subtree(world):
    client, ids, _ = world

    client.namespace("default", actor=("api_key", None)).get_node("S").delete()

    noted = _noted()
    assert set(noted) == {ids["S"], ids["T1"], ids["T2"]}
    assert {row["cause"] for row in noted.values()} == {"node"}
    assert {row["actor_type"] for row in noted.values()} == {"api_key"}
    assert noted[ids["T2"]]["node_uuid"] is not None and noted[ids["T2"]]["name"] == "power"
    assert _declared() == {ids["BusA"], ids["L1"]}


def test_deleting_a_node_notes_the_series_of_its_edges(world):
    client, ids, line = world

    client.get_node("BusA").delete()

    noted = _noted()
    assert set(noted) == {ids["BusA"], ids["L1"]}
    # The line went because its endpoint did.
    assert noted[ids["L1"]]["cause"] == "node"
    assert (noted[ids["L1"]]["edge_uuid"], noted[ids["L1"]]["node_uuid"]) == (line, None)


def test_deleting_an_edge_notes_its_series(world):
    client, ids, line = world

    client.get_edge(uuid=line).delete()

    noted = _noted()
    assert set(noted) == {ids["L1"]}
    assert (noted[ids["L1"]]["cause"], noted[ids["L1"]]["edge_uuid"]) == ("edge", line)
    assert ids["BusA"] in _declared()


def test_deleting_an_aggregate_with_its_members_notes_their_series(world):
    client, ids, _ = world

    client.get_node("P").delete(members=True)

    assert set(_noted()) == {ids["S"], ids["T1"], ids["T2"]}


def test_deleting_an_aggregate_alone_notes_nothing(world):
    """Members outlive their aggregate, and so do their series."""
    client, ids, _ = world

    client.get_node("P").delete()

    assert _noted() == {}
    assert set(ids.values()) <= _declared()


def test_a_dry_run_notes_nothing(world):
    client, ids, line = world

    client.get_node("S").delete(dry_run=True)
    client.get_edge(uuid=line).delete(dry_run=True)

    assert _noted() == {}
    assert _declared() == set(ids.values())


def test_an_id_seen_before_is_queued_again(world):
    """Only possible after the id sequence was reset. The delete must still
    go through, and the id needs cleaning again."""
    client, ids, _ = world
    sid = ids["T1"]
    _sql_write(
        f"INSERT INTO {P}deleted_series "
        "(series_id, namespace, node_uuid, data_type, name, retention, cause, cleaned_at) "
        "VALUES (%s, 'elsewhere', %s, 'forecast', 'old', 'short', 'node', now())",
        (sid, uuid4()),
    )

    assert client.delete_series_raw([sid]) == 1

    row = _noted()[sid]
    assert (row["namespace"], row["name"], row["cause"], row["cleaned_at"]) == ("default", "power", "series", None)


def _sql_write(query: str, params: tuple) -> None:
    with psycopg.connect(os.environ["TIMEDB_PG_DSN"]) as conn:
        conn.execute(query, params)
        conn.commit()
