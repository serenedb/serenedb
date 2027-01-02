"""The fields an error carries beside its message: the place in the statement it
points at and the names of the objects it is about."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import psycopg
import pytest
from spec_loader import conn_kwargs


@pytest.fixture()
def schema() -> str:
    return f"error_fields_{uuid.uuid4().hex[:12]}"


@pytest.fixture()
def conn(schema: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f"CREATE SCHEMA {schema}")
        c.execute(f"SET search_path = {schema}")
        yield c
        c.execute(f"DROP SCHEMA {schema} CASCADE")


def _diag(conn: psycopg.Connection, sql: str) -> psycopg.errors.Diagnostic:
    with pytest.raises(psycopg.Error) as info:
        conn.execute(sql)
    return info.value.diag


def _from_place(conn: psycopg.Connection, sql: str) -> str | None:
    place = _diag(conn, sql).statement_position
    return None if place is None else sql[int(place) - 1:]


@pytest.mark.parametrize(("sql", "rest"), [
    ("SELECT 1 +", ""),
    ("SELECT 'äöü', 1 +", ""),
    ("SELECT 1; SELECT (2", ""),
    ("SELECT 1 1", "1"),
    ("SELECT 'äöü' 1 2", "1 2"),
    ("SELECT 1; SELECT 2 FROM t WEHRE a", "a"),
    ("SAVEPOINT s", "SAVEPOINT s"),
    ("SELECT 'äöü'; SAVEPOINT s", "SAVEPOINT s"),
    ("CREATE TABLE t (a int) INHERITS (u)", "INHERITS (u)"),
    ("SELECT * FROM t FOR UPDATE", "FOR UPDATE"),
    ("SELECT $$abc", "$$abc"),
])
def test_place_of_a_syntax_error(conn: psycopg.Connection, sql: str,
                                 rest: str) -> None:
    assert _from_place(conn, sql) == rest


@pytest.mark.parametrize(("sql", "rest"), [
    ("SELECT 1 UNION ALL SELECT 2, 3", "2, 3"),
    ("SELECT 1, 2 UNION SELECT 3", "3"),
    ("INSERT INTO two VALUES (1, 2, 3 + 4)", "+ 4)"),
    ("INSERT INTO two (a) VALUES (1, 2)", "2)"),
    ("INSERT INTO two SELECT 1, 2, a FROM two", "a FROM two"),
    ("SELECT list_zip([1], 2)", "2)"),
    ("SELECT enum_range(1)", "1)"),
])
def test_place_of_a_binder_error(conn: psycopg.Connection, sql: str,
                                 rest: str) -> None:
    conn.execute("CREATE TABLE two (a int, b int)")
    assert _from_place(conn, sql) == rest


def test_place_of_a_value_that_fails(conn: psycopg.Connection) -> None:
    conn.execute("CREATE TABLE t AS SELECT 0 AS zero, 'x' AS word")
    assert _from_place(conn, "SELECT 7, sqrt(zero - 1) FROM t") == (
        "sqrt(zero - 1) FROM t")
    assert _from_place(conn, "SELECT zero FROM t WHERE word::int = 1") == (
        "::int = 1")
    assert _from_place(conn, "SELECT sum(ln(zero)) FROM t") == "ln(zero)) FROM t"
    assert _from_place(
        conn, "SELECT zero FROM t ORDER BY sqrt(zero - 1)") == "sqrt(zero - 1)"
    assert conn.execute("SELECT try(sqrt(zero - 1)) FROM t").fetchone() == (
        None,)


def test_place_of_a_call_whose_body_fails(conn: psycopg.Connection) -> None:
    conn.execute("CREATE TABLE t AS SELECT -1 AS a")
    conn.execute("CREATE VIEW roots AS SELECT sqrt(a) AS root FROM t")
    conn.execute("CREATE FUNCTION root_of(x) AS sqrt(x)")
    assert _from_place(conn, "SELECT root FROM roots") is None
    assert _from_place(conn, "SELECT 1, root_of(a) FROM t") == (
        "root_of(a) FROM t")


def test_no_place_in_a_text_the_client_did_not_send(
        conn: psycopg.Connection) -> None:
    conn.execute("CREATE TABLE t AS SELECT -1 AS a")
    conn.execute("PREPARE roots AS SELECT 1, 2, 3, sqrt(a) FROM t")
    conn.execute("PREPARE one(int) AS SELECT 1, 2, 3, sqrt($1)")
    assert _from_place(conn, "EXECUTE roots") is None
    assert _from_place(conn, "EXECUTE one(-1)") is None
    conn.execute("DROP TABLE t")
    assert _from_place(conn, "EXECUTE roots") is None


@pytest.mark.parametrize("text", ["SELECT 1, 2, 3, nowhere", "SELECT 1 1"])
def test_place_of_a_query_text_that_fails(conn: psycopg.Connection,
                                          text: str) -> None:
    call = f"query('{text}') AS q"
    assert _from_place(conn, f"SELECT 'äöü', * FROM {call}") == call


def test_place_with_the_extended_protocol(conn: psycopg.Connection) -> None:
    conn.execute("CREATE TABLE t AS SELECT -1 AS a")
    sql = "SELECT 'äöü', sqrt(a) FROM t WHERE a = %b"
    with pytest.raises(psycopg.Error) as info:
        conn.execute(sql, (-1,), prepare=True)
    sent = sql.replace("%b", "$1")
    place = int(info.value.diag.statement_position)
    assert sent[place - 1:] == "sqrt(a) FROM t WHERE a = $1"


def test_domain_whose_value_is_refused(conn: psycopg.Connection,
                                       schema: str) -> None:
    conn.execute("CREATE DOMAIN positive AS int NOT NULL "
                 "CONSTRAINT above_zero CHECK (VALUE > 0)")
    refused = _diag(conn, "SELECT (-1)::positive")
    assert refused.sqlstate == "23514"
    assert (refused.schema_name, refused.datatype_name,
            refused.constraint_name) == (schema, "positive", "above_zero")
    refused = _diag(conn, "SELECT NULL::int::positive")
    assert refused.sqlstate == "23502"
    assert (refused.schema_name, refused.datatype_name,
            refused.constraint_name) == (schema, "positive", None)
