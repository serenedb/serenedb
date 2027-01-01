"""The context of an error names the functions and views whose bodies it came
out of, innermost first."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import psycopg
import pytest
from spec_loader import conn_kwargs


@pytest.fixture()
def conn() -> Iterator[psycopg.Connection]:
    schema = f"error_context_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f"CREATE SCHEMA {schema}")
        c.execute(f"SET search_path = {schema}")
        yield c
        c.execute(f"DROP SCHEMA {schema} CASCADE")


def _error(conn: psycopg.Connection, sql: str) -> psycopg.Error:
    with pytest.raises(psycopg.Error) as info:
        conn.execute(sql)
    return info.value


def test_every_body_the_error_came_out_of(conn: psycopg.Connection) -> None:
    conn.execute("CREATE FUNCTION size(x) AS abs(x)")
    conn.execute("CREATE FUNCTION doubled(x) AS size(x) * 2")
    conn.execute("CREATE FUNCTION listed(x) AS (SELECT doubled(x))")
    error = _error(conn, "SELECT listed(ARRAY[1])")
    assert error.sqlstate == "42883"
    assert error.diag.message_primary.startswith(
        "No function matches the given name and argument types "
        "'abs(INTEGER[])'")
    assert error.diag.statement_position is None
    assert error.diag.context == (
        'function "size"\nfunction "doubled"\nfunction "listed"')


def test_bodies_that_read_tables(conn: psycopg.Connection) -> None:
    conn.execute("CREATE FUNCTION rows_of(name) AS "
                 "(SELECT count(*) FROM query_table(name))")
    conn.execute("CREATE FUNCTION is_empty(name) AS rows_of(name) = 0")
    conn.execute("CREATE FUNCTION is_filled(name) AS NOT is_empty(name)")
    error = _error(conn, "SELECT is_filled('nowhere')")
    assert error.sqlstate == "42P01"
    assert error.diag.message_primary == 'relation "nowhere" does not exist'
    assert error.diag.context == (
        'function "rows_of"\nfunction "is_empty"\nfunction "is_filled"')


def test_bodies_that_run_a_query_text(conn: psycopg.Connection) -> None:
    conn.execute("CREATE FUNCTION size(x) AS abs(x)")
    conn.execute("CREATE FUNCTION run(text) AS (SELECT * FROM query(text))")
    conn.execute("CREATE FUNCTION rerun(text) AS run(text)")
    error = _error(conn, "SELECT rerun('SELECT size(ARRAY[1])')")
    assert error.sqlstate == "42883"
    assert error.diag.statement_position is None
    assert error.diag.context == (
        'function "size"\nfunction "run"\nfunction "rerun"')


def test_endless_recursion_names_every_level(conn: psycopg.Connection) -> None:
    conn.execute("CREATE FUNCTION countdown(n) AS (SELECT 1)")
    conn.execute("CREATE OR REPLACE FUNCTION countdown(n) AS "
                 "(CASE WHEN n <= 1 THEN 1 ELSE countdown(n - 1) END)")
    error = _error(conn, "SELECT countdown(3)")
    assert error.sqlstate == "54001"
    assert error.diag.message_primary == "stack depth limit exceeded"
    levels = error.diag.context.split("\n")
    assert len(levels) > 100
    assert set(levels) == {'function "countdown"'}
    assert conn.execute("SELECT 1").fetchone() == (1,)
