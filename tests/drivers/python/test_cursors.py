"""Server-side cursors as psycopg 3, psycopg2 and SQLAlchemy use them."""

from __future__ import annotations

import os
import threading

import psycopg
import psycopg2
import pytest
from psycopg.pq import TransactionStatus
from spec_loader import conn_kwargs
from sqlalchemy import create_engine, text

ROWS = 5000


@pytest.fixture(scope="module")
def table():
    name = f"cursor_rows_{os.getpid()}"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {name}")
        conn.execute(
            f"CREATE TABLE {name} AS SELECT i AS id, 'row ' || i AS name, ARRAY[i, i + 1] AS pair "
            f"FROM generate_series(1, {ROWS}) AS t(i)")
        yield name
        conn.execute(f"DROP TABLE {name}")


@pytest.fixture()
def conn():
    with psycopg.connect(**conn_kwargs()) as conn:
        yield conn


@pytest.mark.parametrize("binary", [False, True])
def test_psycopg3_reads_a_result_in_parts(conn, table, binary):
    with conn.cursor(name="parts", binary=binary) as cur:
        cur.itersize = 700
        cur.execute(f"SELECT * FROM {table} WHERE id > %s ORDER BY id", (10,))
        assert [column.name for column in cur.description] == ["id", "name", "pair"]
        assert cur.fetchmany(2) == [(11, "row 11", [11, 12]), (12, "row 12", [12, 13])]
        assert cur.fetchone() == (13, "row 13", [13, 14])
        assert [row[0] for row in cur] == list(range(14, ROWS + 1))
        assert cur.fetchone() is None
    assert conn.execute("SELECT count(*) FROM pg_cursors").fetchone() == (0,)


def test_psycopg3_reads_two_results_in_turn(conn, table):
    with conn.cursor(name="up") as up, conn.cursor(name="down") as down:
        up.execute(f"SELECT id FROM {table} ORDER BY id")
        down.execute(f"SELECT id FROM {table} ORDER BY id DESC")
        for i in range(1, 50):
            assert up.fetchone() == (i,)
            assert down.fetchmany(2) == [(ROWS + 2 - 2 * i,), (ROWS + 1 - 2 * i,)]
            assert conn.execute("SELECT %s::int", (i,)).fetchone() == (i,)


def test_psycopg3_scrolls(conn, table):
    with conn.cursor(name="both ways", scrollable=True) as cur:
        cur.execute(f"SELECT id FROM {table} ORDER BY id")
        cur.scroll(10)
        assert cur.fetchone() == (11,)
        cur.scroll(-2)
        assert cur.fetchone() == (10,)
        cur.scroll(0, mode="absolute")
        assert cur.fetchone() == (1,)
        cur.scroll(ROWS - 1, mode="absolute")
        assert cur.fetchall() == [(ROWS,)]


def test_psycopg3_keeps_a_cursor_after_commit(conn, table):
    with conn.cursor(name="kept", withhold=True) as cur:
        cur.execute(f"SELECT id FROM {table} ORDER BY id")
        assert cur.fetchone() == (1,)
        conn.commit()
        assert conn.pgconn.transaction_status == TransactionStatus.IDLE
        assert cur.fetchmany(2) == [(2,), (3,)]
        conn.rollback()
        assert len(cur.fetchall()) == ROWS - 3


def test_a_canceled_fetch_leaves_a_working_session(conn):
    with conn.cursor(name="slow") as cur:
        cur.execute("SELECT count(*) FROM generate_series(1, 1000000) AS a, generate_series(1, 1000000) AS b")
        cancel = threading.Timer(0.3, conn.cancel_safe)
        cancel.start()
        with pytest.raises(psycopg.errors.QueryCanceled):
            cur.fetchone()
        cancel.join()
        assert conn.pgconn.transaction_status == TransactionStatus.INERROR
        conn.rollback()
    assert conn.execute("SELECT count(*) FROM pg_cursors").fetchone() == (0,)


def test_psycopg2_reads_and_scrolls(table):
    conn = psycopg2.connect(**conn_kwargs())
    try:
        with conn.cursor("parts") as cur:
            cur.itersize = 700
            cur.execute(f"SELECT * FROM {table} WHERE id > %s ORDER BY id", (10,))
            assert cur.fetchone() == (11, "row 11", [11, 12])
            assert [column.name for column in cur.description] == ["id", "name", "pair"]
            assert [row[0] for row in cur] == list(range(12, ROWS + 1))
        with conn.cursor("both ways", scrollable=True) as cur:
            cur.execute(f"SELECT id FROM {table} ORDER BY id")
            cur.scroll(10)
            assert cur.fetchone() == (11,)
            cur.scroll(-2)
            assert cur.fetchone() == (10,)
        conn.commit()
        with conn.cursor("kept", withhold=True) as cur:
            cur.execute(f"SELECT id FROM {table} ORDER BY id")
            conn.commit()
            assert cur.fetchmany(2) == [(1,), (2,)]
        conn.rollback()
    finally:
        conn.close()


def test_sqlalchemy_streams(table):
    kw = conn_kwargs()
    engine = create_engine(f"postgresql+psycopg2://{kw['user']}@{kw['host']}:{kw['port']}/{kw['dbname']}")
    try:
        with engine.connect() as conn:
            result = conn.execution_options(stream_results=True, max_row_buffer=700).execute(
                text(f"SELECT id FROM {table} ORDER BY id"))
            assert result.cursor.name is not None
            parts = [len(part) for part in result.partitions(700)]
            assert parts == [700] * (ROWS // 700) + [ROWS % 700]
    finally:
        engine.dispose()
