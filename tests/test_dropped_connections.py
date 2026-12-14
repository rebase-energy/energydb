"""What the client does about a Postgres connection the server has dropped, no database required.

The server, or what sits between it and us, closes connections on its own
schedule. Two things follow from that. A pooled connection is tried as it is
handed out, so a dead one is replaced there and not found by the first
statement of some read. And when a connection is lost while a read is using
it, the error that reaches the caller is the statement's own, not a second one
raised while tidying up.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import energydb.client as client_mod
import psycopg
import pytest
from energydb._io import autocommit_read_conn
from psycopg_pool import AsyncConnectionPool


class _Conn:
    """A connection that can be lost: once ``closed``, switching autocommit
    raises the way psycopg does on a dead connection."""

    def __init__(self) -> None:
        self.closed = False
        self.autocommit: list[bool] = []

    async def set_autocommit(self, value: bool) -> None:
        if self.closed:
            raise psycopg.OperationalError("the connection is lost")
        self.autocommit.append(value)


class _Pool:
    def __init__(self, conn: _Conn) -> None:
        self.conn = conn

    @asynccontextmanager
    async def connection(self):
        yield self.conn


def _read(conn: _Conn, fail: Exception | None = None, lose: bool = False) -> None:
    async def go() -> None:
        async with autocommit_read_conn(_Pool(conn)):
            if lose:
                conn.closed = True
            if fail is not None:
                raise fail

    asyncio.run(go())


def test_a_read_leaves_the_connection_out_of_autocommit():
    conn = _Conn()
    _read(conn)
    assert conn.autocommit == [True, False]


def test_a_failed_statement_still_leaves_the_connection_out_of_autocommit():
    conn = _Conn()
    with pytest.raises(psycopg.errors.UndefinedColumn):
        _read(conn, fail=psycopg.errors.UndefinedColumn("no such column"))
    assert conn.autocommit == [True, False]


def test_a_connection_lost_mid_read_raises_what_happened_to_the_statement():
    conn = _Conn()
    lost = psycopg.OperationalError("consuming input failed: server closed the connection unexpectedly")
    with pytest.raises(psycopg.OperationalError) as caught:
        _read(conn, fail=lost, lose=True)
    assert caught.value is lost
    assert conn.autocommit == [True]  # not switched back: the pool discards it


def test_the_pool_tries_a_connection_before_handing_it_out(monkeypatch):
    made: dict = {}

    class _RecordingPool:
        check_connection = staticmethod(AsyncConnectionPool.check_connection)

        def __init__(self, **kwargs) -> None:
            made.update(kwargs)

    monkeypatch.setattr(client_mod, "AsyncConnectionPool", _RecordingPool)
    monkeypatch.setattr(client_mod, "TimeDBClient", lambda **kwargs: object())
    client_mod.AsyncClient(pg_conninfo="postgresql://user:secret@localhost/db", ch_url="http://localhost:8123")
    assert made["check"] is AsyncConnectionPool.check_connection
