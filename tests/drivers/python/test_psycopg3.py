"""psycopg3 driver tests against SereneDB.

For each (type, protocol, sample) tuple from types.yaml we round-trip the
sample value: encode in psycopg3, send it to SereneDB, read it back, and
assert the *normalised* representation matches the input.

Normalisation: we compare values as their text-form ("send a value as
text, read it back as text"). For binary-format params we let psycopg3
encode binary on the wire but still receive the result column as text
via `cast_sql`, so that comparison is independent of psycopg3's per-type
Python decoder. This keeps the matrix focused on PG-wire correctness,
not on whether psycopg3 happened to materialise a `datetime.date`.
"""

from __future__ import annotations

import hashlib
import http.server
import os
import re
import struct
import threading
import time
from datetime import date, datetime, timezone
from decimal import Decimal

import psycopg
import pytest
from psycopg.adapt import Loader
from psycopg.pq import Format, TransactionStatus
from psycopg.types.json import Jsonb
from psycopg.types.multirange import (
    DateMultirange,
    Int4Multirange,
    Int8Multirange,
    Multirange,
    NumericMultirange,
    TimestampMultirange,
    TimestamptzMultirange,
)
from psycopg.types.range import (
    DateRange,
    Int4Range,
    Int8Range,
    NumericRange,
    Range,
    TimestampRange,
    TimestamptzRange,
)
from spec_loader import (
    PROTOCOL_MODES,
    TypeSpec,
    cases_for_driver,
    conn_kwargs,
    schema_name,
)

DRIVER_KEY = "python_psycopg3"


# ---- session-scoped connection + schema ------------------------------------

@pytest.fixture(scope="session")
def conn() -> psycopg.Connection:
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    schema = schema_name(DRIVER_KEY)
    with c.cursor() as cur:
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        cur.execute(f'SET search_path TO "{schema}", public, pg_catalog')
    yield c
    with c.cursor() as cur:
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    c.close()


# ---- smoke test -------------------------------------------------------------

def test_smoke_select_one(conn: psycopg.Connection):
    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        assert cur.fetchone() == (1,)


def test_values_near_the_largest_variant(conn: psycopg.Connection):
    scale = 1 if os.getenv("SDB_LONG_TESTS") else 1000
    sizes = tuple(size // scale for size in (2_000_000_000, 2_000_000_000, 294_867_278))
    conn.execute(
        "CREATE TEMP TABLE variant_boundary AS "
        "SELECT repeat('a', %s) a, repeat('b', %s) b, repeat('c', %s) c",
        sizes,
    )
    try:
        result = conn.execute("SELECT CAST(ROW(a, b, c) AS VARIANT) IS NOT NULL FROM variant_boundary")
        assert result.fetchone() == (True,)
    finally:
        conn.execute("DROP TABLE variant_boundary")


def test_smoke_version(conn: psycopg.Connection):
    with conn.cursor() as cur:
        cur.execute("SELECT version()")
        row = cur.fetchone()
        assert row is not None
        assert isinstance(row[0], str)


# ---- parameter generation ---------------------------------------------------

def _id(case: tuple[TypeSpec, str, int, object]) -> str:
    ts, proto, idx, _ = case
    return f"{ts.oid}-{ts.name}-{proto}-{idx}"


CASES = list(cases_for_driver(DRIVER_KEY))


# ---- round-trip core -------------------------------------------------------

def _normalise(s: object) -> str | None:
    """Text-form representation we compare against. None for SQL NULL."""
    if s is None:
        return None
    if isinstance(s, bool):
        return "t" if s else "f"
    return str(s)


def _server_text(conn: psycopg.Connection, ts: TypeSpec, sample: str | None) -> str | None:
    """What the server normalises {sample}::pg_typname to as text.

    Inline literal cast -- avoids psycopg's per-type bind-time coercion
    (which corrupts e.g. bytea PG-escape samples). The server's own
    opinion of the cast result is the reference for round-trip equality.
    """
    if sample is None:
        return None
    lit = sample.replace("'", "''")
    with conn.cursor() as cur:
        cur.execute(f"SELECT ('{lit}'::{ts.pg_typname})::text")
        row = cur.fetchone()
        return row[0] if row else None


@pytest.mark.parametrize("case", CASES, ids=_id)
def test_roundtrip(conn: psycopg.Connection, case: tuple[TypeSpec, str, int, object]):
    ts, proto, _idx, sample = case
    expected = _server_text(conn, ts, sample)

    if proto == "simple":
        # Simple Query: no parameters, embed as literal cast. NULL is sent
        # via the SQL keyword.
        if sample is None:
            sql = f"SELECT NULL::{ts.pg_typname}::text AS v"
            params = None
        else:
            # Inline as quoted string; rely on the server's input parser.
            # Single-quote escape: PG doubles single quotes inside string
            # literals when standard_conforming_strings is on.
            lit = sample.replace("'", "''")
            sql = f"SELECT '{lit}'::{ts.pg_typname}::text AS v"
            params = None
        # In simple-query mode psycopg3 picks the protocol when no params
        # are passed; we still want to force the simple path. Easiest is
        # to use a text-only path.
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
        assert row is not None
        actual = row[0]
        assert actual == expected, f"simple mode: expected {expected!r}, got {actual!r}"
        return

    # Extended modes: psycopg3 always uses extended protocol.
    # extended-noparam: no $1, just an executed Parse/Bind/Execute.
    # extended-text:    bind sample as text.
    # extended-binary:  bind sample as binary; force binary=True.
    if proto == "extended-noparam":
        if sample is None:
            sql = f"SELECT NULL::{ts.pg_typname}::text AS v"
        else:
            lit = sample.replace("'", "''")
            sql = f"SELECT '{lit}'::{ts.pg_typname}::text AS v"
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
        assert row is not None
        assert row[0] == expected
        return

    binary = proto == "extended-binary"
    # psycopg3 uses %s placeholders client-side and substitutes them with $1
    # on the wire. The cast_sql in types.yaml uses $1 (the PG-native form),
    # which is what every other-language harness sees; for psycopg3 we map
    # back to its placeholder.
    sql = f"SELECT ({ts.cast_sql.replace('$1', '%s')})::text AS v"
    # bytea binding: psycopg3 maps str -> bytes by encoding, which corrupts
    # PG-escape strings like "\xdeadbeef". Bind as bytes from the sample's
    # PG-escape form so the server's bytea-in path sees the original octets.
    bind = sample
    if ts.pg_typname == "bytea" and isinstance(sample, str):
        if sample.startswith("\\x"):
            bind = bytes.fromhex(sample[2:])
    with conn.cursor(binary=binary) as cur:
        # psycopg3 lets us specify the param's type via Cast; but the
        # cast_sql already provides server-side cast, so plain string
        # binding is sufficient. For binary mode psycopg3 must know how
        # to encode; it does for all primitive types via its built-in
        # adapters.
        cur.execute(sql, (bind,))
        row = cur.fetchone()
    assert row is not None
    actual = row[0]
    assert actual == expected, (
        f"{proto}: expected {expected!r}, got {actual!r} for sample {sample!r}")


# ---- connection-property assertions ----------------------------------------

def test_parameter_status_server_version(conn: psycopg.Connection):
    """server_version must be reported and non-empty (psycopg3 reads it)."""
    pgconn = conn.pgconn
    val = pgconn.parameter_status(b"server_version")
    assert val is not None
    assert val != b""


def test_standard_conforming_strings(conn: psycopg.Connection):
    pgconn = conn.pgconn
    val = pgconn.parameter_status(b"standard_conforming_strings")
    # PG reports "on"/"off"; SereneDB currently reports "true"/"false".
    # Real drivers (pgjdbc, npgsql) tolerate both, but the spec is "on"/"off".
    # Tracked as a SereneDB compat divergence; once fixed, drop the alt.
    assert val in (b"on", b"off", b"true", b"false")


# ---- ReadyForQuery transaction-status wiring -------------------------------

def test_ready_for_query_transaction_status():
    """ReadyForQuery must carry the live txn status (I/T/E), not a constant."""
    table = f"rfq_status_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs())  # default autocommit=False
    try:
        # Nothing executed yet: idle, outside any transaction block -> 'I'.
        assert c.pgconn.transaction_status == TransactionStatus.IDLE

        # Seed a table + row in autocommit so the failing INSERT below hits a
        # live PK constraint (not an in-transaction-DDL "does not exist").
        c.autocommit = True
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'CREATE TABLE "{table}" (id int primary key)')
            cur.execute(f'INSERT INTO "{table}" VALUES (1)')
        c.autocommit = False

        # The first statement opens an implicit transaction block -> 'T'.
        with c.cursor() as cur:
            cur.execute("SELECT 1")
        assert c.pgconn.transaction_status == TransactionStatus.INTRANS

        # A primary-key violation invalidates the transaction -> failed 'E'.
        with pytest.raises(psycopg.Error):
            with c.cursor() as cur:
                cur.execute(f'INSERT INTO "{table}" VALUES (1)')
        assert c.pgconn.transaction_status == TransactionStatus.INERROR

        # ROLLBACK ends the block -> back to idle.
        c.rollback()
        assert c.pgconn.transaction_status == TransactionStatus.IDLE
    finally:
        c.autocommit = True
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


def test_managed_transaction_commit_persists():
    """commit() under autocommit=False must actually send COMMIT and persist.

    With the bug the status byte stayed 'I', so psycopg treated commit() as a
    no-op; the INSERT was never committed and a second session saw nothing.
    """
    table = f"rfq_commit_{os.getpid()}"
    writer = psycopg.connect(**conn_kwargs())  # default autocommit=False
    try:
        writer.autocommit = True
        with writer.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'CREATE TABLE "{table}" (id int primary key, v text)')
        writer.autocommit = False

        with writer.cursor() as cur:
            cur.execute(f'INSERT INTO "{table}" VALUES (1, %s)', ("hello",))
        writer.commit()

        # A separate session only sees the row if COMMIT really went out.
        reader = psycopg.connect(**conn_kwargs())
        try:
            with reader.cursor() as cur:
                cur.execute(f'SELECT v FROM "{table}" WHERE id = 1')
                assert cur.fetchone() == ("hello",)
        finally:
            reader.close()
    finally:
        writer.autocommit = True
        with writer.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        writer.close()


# ---- command tags (CommandComplete) ----------------------------------------


def test_returning_command_tags():
    """INSERT/UPDATE/DELETE ... RETURNING must report PG's affected-row command
    tag ("INSERT 0 N" / "UPDATE N" / "DELETE N"), not the bare verb. RETURNING
    makes DuckDB return a result set, so the count used to be dropped. Plain DML
    and SELECT keep their tags too.
    """
    table = f"rfq_tags_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'CREATE TABLE "{table}" (id int, v int)')

            cur.execute(f'INSERT INTO "{table}" VALUES (1,10),(2,20),(3,30)')
            assert cur.statusmessage == "INSERT 0 3"

            cur.execute(f'INSERT INTO "{table}" VALUES (4,40),(5,50) RETURNING id')
            assert cur.statusmessage == "INSERT 0 2"

            cur.execute(f'UPDATE "{table}" SET v = v + 1 WHERE id <= 2 RETURNING id')
            assert cur.statusmessage == "UPDATE 2"

            cur.execute(f'DELETE FROM "{table}" WHERE id = 5 RETURNING id')
            assert cur.statusmessage == "DELETE 1"

            # RETURNING that matches no rows still reports the (zero) count.
            cur.execute(f'UPDATE "{table}" SET v = 0 WHERE id = 999 RETURNING id')
            assert cur.statusmessage == "UPDATE 0"

            cur.execute(f'SELECT * FROM "{table}"')
            assert cur.statusmessage == "SELECT 4"

            # MERGE ... RETURNING reports PG's "MERGE N" (total rows
            # inserted/updated/deleted; no leading 0 like INSERT). One match
            # (update) + one non-match (insert) = 2.
            cur.execute(f'CREATE TABLE "{table}_src" (id int, v int)')
            cur.execute(f'INSERT INTO "{table}_src" VALUES (1, 100), (9, 900)')
            cur.execute(
                f'MERGE INTO "{table}" t USING "{table}_src" s ON t.id = s.id '
                "WHEN MATCHED THEN UPDATE SET v = s.v "
                "WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v) RETURNING t.id")
            assert cur.statusmessage == "MERGE 2"
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'DROP TABLE IF EXISTS "{table}_src"')
        c.close()


def test_ddl_and_utility_command_tags():
    """Non-row-count tags match PG: CREATE/DROP carry no count, TRUNCATE is
    "TRUNCATE TABLE" (no count -- it used to append a bogus one), and RESET
    reports "RESET", not "SET".
    """
    table = f"rfq_ddl_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'CREATE TABLE "{table}" (i int)')
            assert cur.statusmessage == "CREATE TABLE"
            cur.execute(f'INSERT INTO "{table}" VALUES (1), (2), (3)')
            cur.execute(f'TRUNCATE "{table}"')
            assert cur.statusmessage == "TRUNCATE TABLE"
            cur.execute("SET search_path = public")
            assert cur.statusmessage == "SET"
            cur.execute("RESET search_path")
            assert cur.statusmessage == "RESET"
            cur.execute(f'CREATE INDEX "{table}_i" ON "{table}" (i)')
            assert cur.statusmessage == "CREATE INDEX"
            cur.execute(f'DROP TABLE "{table}"')
            assert cur.statusmessage == "DROP TABLE"
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


# ---- error SQLSTATE classes ------------------------------------------------


def test_invalid_input_sqlstate_not_internal():
    """A bad SET value (uncastable) is a user error -- invalid_parameter_value
    (22023) -- not internal_error (XX000). DuckDB raises InvalidInputException
    for it, which used to fall through to XX000.
    """
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            with pytest.raises(psycopg.Error) as ei:
                # The cast fails before the pool is resized, so this has no
                # lasting effect on the (session-shared) server.
                cur.execute("SET threads = 'not-a-number'")
            assert ei.value.sqlstate == "22023", ei.value.sqlstate
    finally:
        c.close()


def test_boolean_option_sqlstate():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            with pytest.raises(psycopg.Error) as ei:
                cur.execute("EXPLAIN (ANALYZE 'maybe') SELECT 1")
            assert ei.value.sqlstate == "42601", ei.value.sqlstate
            cur.execute("DROP TABLE IF EXISTS boolean_option_sqlstate")
            cur.execute("CREATE TABLE boolean_option_sqlstate (a INT)")
            try:
                with pytest.raises(psycopg.Error) as ei:
                    with cur.copy("COPY boolean_option_sqlstate FROM STDIN (FORMAT csv, FREEZE 'maybe')"):
                        pass
                assert ei.value.sqlstate == "42601", ei.value.sqlstate
            finally:
                cur.execute("DROP TABLE boolean_option_sqlstate")
    finally:
        c.close()


def test_unknown_guc_sqlstate():
    """An unknown configuration parameter is undefined_object (42704), like
    PG -- not undefined_table (42P01). Applies to SET / RESET /
    current_setting, which all route through the same catalog lookup.
    """
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for sql in (
                "SET bogus_param_xyz = 1",
                "RESET bogus_param_xyz",
                "SELECT current_setting('bogus_param_xyz')",
            ):
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(sql)
                assert ei.value.sqlstate == "42704", f"{sql}: {ei.value.sqlstate}"
    finally:
        c.close()


def test_reset_restores_the_session_start():
    login, group = f"drv_reset_login_{os.getpid()}", f"drv_reset_group_{os.getpid()}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        admin.execute(f"CREATE ROLE {login} LOGIN")
        admin.execute(f"CREATE ROLE {group}")
        admin.execute(f"GRANT {group} TO {login}")
        with psycopg.connect(**{**conn_kwargs(), "user": login}, autocommit=True,
                             application_name="drv_reset_app",
                             options="-c TimeZone=Asia/Tokyo -c search_path=public") as c:

            def state():
                return c.execute(
                    "SELECT current_setting('application_name'), current_setting('TimeZone'), "
                    "current_setting('search_path'), current_setting('session_authorization'), "
                    "current_setting('role'), current_user::text").fetchone()

            start = ("drv_reset_app", "Asia/Tokyo", "public", login, "none", login)
            assert state() == start

            def change():
                c.execute("SET application_name = 'drv_reset_other'")
                c.execute("SET TimeZone = 'Etc/UTC'")
                c.execute("SET search_path = pg_catalog, public")
                c.execute(f"SET ROLE {group}")

            change()
            c.execute("RESET ALL")
            assert state() == start[:4] + (group, group)

            change()
            c.execute("RESET application_name")
            c.execute("RESET TimeZone")
            c.execute("RESET search_path")
            c.execute("RESET role")
            assert state() == start

            change()
            c.execute("DISCARD ALL")
            assert state() == start

        with psycopg.connect(**{**conn_kwargs(), "user": login}, autocommit=True,
                             options=f"-c role={group}") as c:

            def identity():
                return c.execute(
                    "SELECT current_user::text, current_setting('role'), "
                    "current_setting('session_authorization')").fetchone()

            assert identity() == (group, group, login)
            c.execute("RESET role")
            assert identity() == (group, group, login)
            c.execute("SET ROLE none")
            assert identity() == (login, "none", login)
            c.execute("SET SESSION AUTHORIZATION DEFAULT")
            assert identity() == (group, group, login)
            c.execute("SET ROLE none")
            c.execute("DISCARD ALL")
            assert identity() == (group, group, login)
    finally:
        admin.execute(f"DROP ROLE IF EXISTS {login}")
        admin.execute(f"DROP ROLE IF EXISTS {group}")
        admin.close()


def test_custom_parameter_and_object_sqlstates():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for sql, sqlstate in (
                ("SELECT set_config('app..tenant', 'x', false)", "42602"),
                ("SELECT current_setting('app.never_set_by_psycopg')", "42704"),
                ("GRANT USAGE ON FOREIGN DATA WRAPPER no_such_wrapper TO PUBLIC", "42704"),
                ("DROP TEXT SEARCH DICTIONARY no_such_dictionary", "42704"),
                ("DROP SERVER no_such_server", "42704"),
                ("DROP SUBSCRIPTION no_such_subscription", "42704"),
                ("ALTER TABLESPACE no_such_tablespace RENAME TO no_such_tablespace_2", "42704"),
                ("DROP ROLE no_such_role", "42704"),
                ("CREATE ROLE postgres", "42710"),
            ):
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(sql)
                assert ei.value.sqlstate == sqlstate, f"{sql}: {ei.value.sqlstate}"
    finally:
        c.close()


@pytest.mark.parametrize("sql, sqlstate", [
    ("SELECT a < b FROM (VALUES (true, DATE '2024-01-01')) v(a, b)", "42883"),
    ("SELECT a BETWEEN b AND b FROM (VALUES (true, DATE '2024-01-01')) v(a, b)", "42883"),
    ("SELECT a IN (SELECT b) FROM (VALUES (true, DATE '2024-01-01')) v(a, b)", "42883"),
    ("SELECT coalesce(a, b) FROM (VALUES (true, DATE '2024-01-01')) v(a, b)", "42804"),
    ("SELECT CASE WHEN a THEN a ELSE b END FROM (VALUES (true, DATE '2024-01-01')) v(a, b)", "42804"),
    ("SELECT (1, 2) = (1, 2, 3)", "42601"),
    ("SELECT ROW() = ROW()", "0A000"),
    ("SELECT list_transform([1], x -> nosuch)", "42601"),
    ("SELECT a FROM (VALUES (1)) v(a) GROUP BY a HAVING b > 1", "42803"),
    ("SELECT a, b FROM (VALUES (1, 2)) v(a, b) GROUP BY a", "42803"),
    ("SELECT a FROM (VALUES (1)) v(a), (VALUES (1)) w(a)", "42702"),
    ("SELECT 'ab' LIKE 'a#' ESCAPE '#'", "22025"),
    ("SELECT 'a' LIKE 'a' ESCAPE 'xy'", "22025"),
    ("SELECT 'a' ~ '('", "2201B"),
    ("SELECT 1 / 0", "22012"),
    ("CREATE TEMP TABLE computed (x int, y int GENERATED ALWAYS AS (1 / x) VIRTUAL); INSERT INTO computed VALUES (0)",
     "22012"),
    ("SELECT 'NaN'::float8::numeric(5, 2)", "0A000"),
    ("SELECT 1e10::numeric(5, 2)", "22003"),
    ("SELECT '9999999999 years'::interval", "22015"),
    ("COPY (SELECT 1) TO '/nosuch/dir/a.csv'", "58P01"),
])
def test_sqlstate_names_the_condition(sql, sqlstate):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        with pytest.raises(psycopg.Error) as ei:
            c.execute(sql)
    assert ei.value.sqlstate == sqlstate, ei.value


@pytest.mark.parametrize("status, sqlstate", [
    (401, "28000"), (403, "42501"), (404, "58P01"), (412, "40001"), (500, "HV000"),
])
def test_sqlstate_of_a_refused_remote_file(status, sqlstate):
    class Refusal(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_HEAD = do_GET

        def log_message(self, *args):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Refusal) as files:
        threading.Thread(target=files.serve_forever, daemon=True).start()
        with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
            c.execute("SET http_retries = 0")
            with pytest.raises(psycopg.Error) as ei:
                c.execute(f"SELECT * FROM read_text('http://127.0.0.1:{files.server_port}/a.txt')")
        files.shutdown()
    assert ei.value.sqlstate == sqlstate, ei.value


def test_damaged_serialized_statement_sqlstate():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for sql, part, value in (
                ("SELECT a::INT", "select_list[0].type_expr", "null"),
                ("SELECT a::INT", "select_list[0].type_expr", '{"class":"STAR","type":"STAR"}'),
                ("SELECT a::INT", "select_list[0].query_location_length", "1099511627776"),
                ("SELECT a IS NULL", "select_list[0].children", "[]"),
                ("SELECT a", "select_list[0].class", '"INVALID"'),
                ("SELECT 1 UNION SELECT 2", "children[0]", "null"),
                ("SELECT 1 UNION SELECT 2", "children", "[]"),
                ("WITH q AS (SELECT 1) SELECT * FROM q", "cte_map.map[0].value.query_node", "null"),
            ):
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(
                        "SELECT json_deserialize_sql(json_set(json_serialize_sql(%s::text), "
                        "'$.statements[0].node.' || %s::text, %s::json))", (sql, part, value))
                assert ei.value.sqlstate == "42601", f"{sql}, {part}: {ei.value}"
    finally:
        c.close()


def test_role_settings_apply_at_login():
    login = f"drv_role_settings_{os.getpid()}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        admin.execute(f"CREATE ROLE {login} LOGIN")
        admin.execute(f"ALTER ROLE {login} SET search_path = 'pg_catalog'")
        admin.execute(f"ALTER ROLE {login} SET statement_timeout = '123s'")
        query = ("SELECT current_setting('search_path'), "
                 "current_setting('statement_timeout')")
        with psycopg.connect(**{**conn_kwargs(), "user": login},
                             autocommit=True) as c:
            assert c.execute(query).fetchone() == ("pg_catalog", "123s")
            c.execute("SET statement_timeout = '1s'")
            c.execute("RESET statement_timeout")
            assert c.execute(query).fetchone() == ("pg_catalog", "123s")
        with psycopg.connect(**{**conn_kwargs(), "user": login}, autocommit=True,
                             options="-c statement_timeout=5s") as c:
            assert c.execute(query).fetchone() == ("pg_catalog", "5s")
        with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
            assert c.execute(query).fetchone()[1] == "0"
    finally:
        admin.execute(f"DROP ROLE IF EXISTS {login}")
        admin.close()


def test_a_login_gets_what_a_superuser_stored_for_the_role():
    # The rights of whoever ran ALTER ROLE ... SET count, not those of the login.
    login = f"drv_role_policy_{os.getpid()}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        admin.execute(f"CREATE ROLE {login} LOGIN PASSWORD 'policy_pw'")
        admin.execute(f"ALTER ROLE {login} SET read_ahead_depth = 3")
        notices: list[str] = []
        with psycopg.connect(**{**conn_kwargs(), "user": login, "password": "policy_pw"},
                             autocommit=True) as c:
            c.add_notice_handler(lambda d: notices.append(d.message_primary))
            assert c.execute("SHOW read_ahead_depth").fetchone() == ("3",)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                c.execute("SET read_ahead_depth = 4")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                c.execute(f"ALTER ROLE {login} SET read_ahead_depth = 4")
            c.execute("RESET ALL")
            assert c.execute("SHOW read_ahead_depth").fetchone() == ("3",)
        assert notices == [], notices
    finally:
        admin.execute(f"DROP ROLE IF EXISTS {login}")
        admin.close()


def test_a_new_application_name_is_seen_in_the_same_message():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        cur = c.execute("SET application_name = 'same message'; "
                        "SELECT application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()")
        assert cur.nextset()
        assert cur.fetchone() == ("same message",)


def test_binder_error_sqlstates():
    """BINDER errors get distinct SQLSTATEs, not a blanket undefined_column:
    ambiguous column -> 42702, grouping -> 42803, genuinely-missing -> 42703.
    """
    table = f"rfq_bind_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'CREATE TABLE "{table}" (i int, j int)')
            cases = [
                (f'SELECT nope FROM "{table}"', "42703"),
                (f'SELECT i FROM "{table}" x, "{table}" y', "42702"),
                (f'SELECT i, sum(j) FROM "{table}"', "42803"),
            ]
            for sql, code in cases:
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(sql)
                assert ei.value.sqlstate == code, f"{sql}: {ei.value.sqlstate}"
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


def test_function_overload_error_sqlstates():
    """A name with several overloads and no argument list is ambiguous_function
    (42725), and an argument list no overload has is undefined_function
    (42883), like PG.
    """
    function = f"rfq_fn_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE FUNCTION \"{function}\"(x int) RETURNS int LANGUAGE SQL AS 'SELECT x'")
            cur.execute(f"CREATE FUNCTION \"{function}\"(x text) RETURNS text LANGUAGE SQL AS 'SELECT x'")
            cases = [
                (f'DROP FUNCTION "{function}"', "42725"),
                (f'GRANT EXECUTE ON FUNCTION "{function}" TO PUBLIC', "42725"),
                (f'ALTER FUNCTION "{function}" STABLE', "42725"),
                (f'DROP FUNCTION "{function}"(boolean)', "42883"),
                (f'GRANT EXECUTE ON FUNCTION "{function}"(boolean) TO PUBLIC', "42883"),
                (f'ALTER FUNCTION "{function}"(boolean) STABLE', "42883"),
            ]
            for sql, code in cases:
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(sql)
                assert ei.value.sqlstate == code, f"{sql}: {ei.value.sqlstate}"
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP FUNCTION IF EXISTS "{function}"(int)')
            cur.execute(f'DROP FUNCTION IF EXISTS "{function}"(text)')
        c.close()


def test_constraint_errors_name_what_is_violated():
    """Like PG, an error about a constraint names the schema, the table and the
    column or constraint in fields of their own, which ORMs read.
    """
    parent, child = f"rfq_named_p_{os.getpid()}", f"rfq_named_c_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{child}", "{parent}"')
            cur.execute(f'CREATE TABLE "{parent}" (id INT CONSTRAINT p_key PRIMARY KEY)')
            cur.execute(
                f'CREATE TABLE "{child}" (a INT NOT NULL, b INT CONSTRAINT b_check CHECK (b > 0),'
                f' p INT CONSTRAINT c_fkey REFERENCES "{parent}" (id))')
            cur.execute(f'INSERT INTO "{parent}" VALUES (1)')
            cur.execute(f'INSERT INTO "{child}" VALUES (1, 1, 1)')
            cases = [
                (f'INSERT INTO "{child}" VALUES (NULL, 1, 1)', "23502", child, "a", None),
                (f'INSERT INTO "{child}" VALUES (1, 0, 1)', "23514", child, None, "b_check"),
                (f'INSERT INTO "{child}" VALUES (1, 1, 2)', "23503", child, None, "c_fkey"),
                (f'DELETE FROM "{parent}"', "23503", child, None, "c_fkey"),
                (f'INSERT INTO "{parent}" VALUES (1)', "23505", parent, None, "p_key"),
            ]
            for sql, code, table, column, constraint in cases:
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(sql)
                diag = ei.value.diag
                assert diag.sqlstate == code, f"{sql}: {diag.sqlstate}"
                assert (diag.schema_name, diag.table_name, diag.column_name,
                        diag.constraint_name) == ("public", table, column, constraint), sql
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{child}", "{parent}"')
        c.close()


def test_errors_of_existing_rows_name_what_is_violated():
    schema = f"rfq_altered_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            cur.execute(f'CREATE SCHEMA "{schema}"')
            cur.execute(f'CREATE TABLE "{schema}".parent (id INT PRIMARY KEY)')
            cur.execute(f'CREATE TABLE "{schema}".child (a INT, b INT)')
            cur.execute(f'INSERT INTO "{schema}".child VALUES (NULL, 0), (1, 0)')
            cases = [
                ("ALTER COLUMN a SET NOT NULL", "23502", "a", None),
                ("ADD CONSTRAINT b_check CHECK (b > 0)", "23514", None, "b_check"),
                ("ADD CONSTRAINT b_key UNIQUE (b)", "23505", None, "b_key"),
                (f'ADD CONSTRAINT a_fkey FOREIGN KEY (a) REFERENCES "{schema}".parent (id)',
                 "23503", None, "a_fkey"),
            ]
            for change, code, column, constraint in cases:
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(f'ALTER TABLE "{schema}".child {change}')
                diag = ei.value.diag
                assert diag.sqlstate == code, f"{change}: {diag.sqlstate}"
                assert (diag.schema_name, diag.table_name, diag.column_name,
                        diag.constraint_name) == (schema, "child", column, constraint), change
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        c.close()


def test_an_error_does_not_name_a_table_that_the_role_cannot_see():
    parent, child = f"rfq_shown_{os.getpid()}", f"rfq_hidden_{os.getpid()}"
    role = f"rfq_deleter_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{child}", "{parent}"')
            cur.execute(f'CREATE TABLE "{parent}" (id INT PRIMARY KEY)')
            cur.execute(f'CREATE TABLE "{child}" (p INT REFERENCES "{parent}" (id))')
            cur.execute(f'INSERT INTO "{parent}" VALUES (1)')
            cur.execute(f'INSERT INTO "{child}" VALUES (1)')
            cur.execute(f'CREATE ROLE "{role}"')
            cur.execute(f'GRANT SELECT, DELETE ON "{parent}" TO "{role}"')
            cur.execute(f'SET ROLE "{role}"')
            with pytest.raises(psycopg.Error) as ei:
                cur.execute(f'DELETE FROM "{parent}"')
            diag = ei.value.diag
            assert diag.sqlstate == "23503", diag.sqlstate
            assert (diag.schema_name, diag.table_name, diag.column_name,
                    diag.constraint_name) == (None, None, None, None)
    finally:
        with c.cursor() as cur:
            cur.execute("RESET ROLE")
            cur.execute(f'DROP TABLE IF EXISTS "{child}", "{parent}"')
            cur.execute(f'DROP ROLE IF EXISTS "{role}"')
        c.close()


@pytest.mark.parametrize("storage", [""])
def test_commit_time_index_error_keeps_its_sqlstate(storage):
    table = f"rfq_commit_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'CREATE TABLE "{table}" (id INT, content JSON){storage}')
            cur.execute(
                f'CREATE INDEX "{table}_idx" ON "{table}" '
                "USING inverted (id, (content->'val'))")
            with pytest.raises(psycopg.Error) as ei:
                cur.execute(
                    f'INSERT INTO "{table}" VALUES (1, \'{{"val": {{"x": 1}}}}\')')
            assert ei.value.sqlstate == "42804", ei.value.sqlstate
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


def test_job_error_sqlstates():
    job = f"rfq_job_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cases = [
                (f'EXECUTE JOB "{job}_missing"', "42704"),
                (f'CREATE JOB "{job}" EVERY 1 HOUR OFFSET 2 HOURS AS SELECT 1', "22023"),
            ]
            for sql, code in cases:
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(sql)
                assert ei.value.sqlstate == code, f"{sql}: {ei.value.sqlstate}"
    finally:
        c.close()


def test_execute_job_prepared_rebinds():
    prefix = f"jep_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE TABLE {prefix}_log (v INTEGER)")
            cur.execute(f"CREATE JOB {prefix}_self AFTER 1 HOUR AS DROP JOB {prefix}_self")
            cur.execute(f"EXECUTE JOB {prefix}_self", prepare=True)
            with pytest.raises(psycopg.Error, match="does not exist"):
                cur.execute(f"EXECUTE JOB {prefix}_self", prepare=True)
            cur.execute(
                f"CREATE JOB {prefix}_replace AFTER 1 HOUR AS CREATE OR REPLACE JOB {prefix}_replace "
                f"AFTER 1 HOUR AS INSERT INTO {prefix}_log VALUES (1)")
            cur.execute(f"EXECUTE JOB {prefix}_replace", prepare=True)
            cur.execute(f"EXECUTE JOB {prefix}_replace", prepare=True)
            cur.execute(f"CREATE JOB {prefix}_client AFTER 1 HOUR AS INSERT INTO {prefix}_log VALUES (2)")
            cur.execute(f"EXECUTE JOB {prefix}_client", prepare=True)
            cur.execute(f"DROP JOB {prefix}_client")
            cur.execute(f"CREATE JOB {prefix}_client AFTER 1 HOUR AS INSERT INTO {prefix}_log VALUES (3)")
            cur.execute(f"EXECUTE JOB {prefix}_client", prepare=True)
            cur.execute(f"SELECT v FROM {prefix}_log ORDER BY v")
            assert cur.fetchall() == [(1,), (2,), (3,)]
    finally:
        with c.cursor() as cur:
            cur.execute(f"DROP JOB IF EXISTS {prefix}_replace")
            cur.execute(f"DROP JOB IF EXISTS {prefix}_client")
            cur.execute(f"DROP TABLE IF EXISTS {prefix}_log")
        c.close()


def test_file_error_sqlstates():
    """A failed file operation reports the SQLSTATE PostgreSQL gives its cause
    (undefined_file for a missing file or directory), never
    connection_exception (08000).
    """
    missing = f"/serenedb_missing_{os.getpid()}/x.csv"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cases = [
                (f"COPY (SELECT 1) TO '{missing}'", "58P01"),
                (f"SELECT * FROM read_csv('{missing}')", "58P01"),
            ]
            for sql, code in cases:
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(sql)
                assert ei.value.sqlstate == code, f"{sql}: {ei.value.sqlstate}"
    finally:
        c.close()


def test_array_csv_roundtrip():
    # Arrays survive a CSV copy round-trip: csv-out emits no spurious header
    # (PG default), and the input cast accepts both PG {..} and DuckDB [..].
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    src = f"acsv_src_{os.getpid()}"
    dst = f"acsv_dst_{os.getpid()}"
    try:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
            cur.execute(f'CREATE TABLE "{src}" (a int[], b text[])')
            cur.execute(f'CREATE TABLE "{dst}" (a int[], b text[])')
            cur.execute(
                f"""INSERT INTO "{src}" VALUES """
                "(ARRAY[10,20,30], ARRAY['x','y z','d,e'])")
            buf = b""
            with cur.copy(f'COPY "{src}" TO STDOUT (FORMAT csv)') as cp:
                for chunk in cp:
                    buf += bytes(chunk)
            assert not buf.startswith(b"a,b"), buf  # no spurious header line
            with cur.copy(f'COPY "{dst}" FROM STDIN (FORMAT csv)') as cp:
                cp.write(buf)
            cur.execute(f'SELECT a, b FROM "{dst}"')
            assert cur.fetchall() == [([10, 20, 30], ["x", "y z", "d,e"])]
            # The PG {..} text form also parses on input.
            assert cur.execute("SELECT '{1,2,3}'::int[]").fetchone()[0] == [1, 2, 3]
            assert cur.execute("SELECT '[1,2,3]'::int[]").fetchone()[0] == [1, 2, 3]
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{src}"')
            cur.execute(f'DROP TABLE IF EXISTS "{dst}"')
        c.close()


def test_array_parameter_into_declared_size():
    table = f"rfq_sized_{os.getpid()}"
    values = [["'a'", "b"], ["it's", "b"], ["", None], ["a, b", "{}"]]
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f'CREATE TABLE "{table}" (id int, v text[2])')
            for i, value in enumerate(values):
                cur.execute(f'INSERT INTO "{table}" VALUES (%s, %s)', (i, value))
            cur.execute(f'SELECT v FROM "{table}" ORDER BY id')
            assert [row[0] for row in cur.fetchall()] == values
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


class _RawBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data):
        return bytes(data)


def _array_header(buf):
    ndim, flags, _oid = struct.unpack_from(">iii", buf, 0)
    dims = [tuple(struct.unpack_from(">ii", buf, 12 + i * 8)) for i in range(ndim)]
    return ndim, flags, dims


def test_binary_array_header_matches_pg():
    """Binary array output matches PG byte-for-byte: lower bound is 1 (not 0),
    an empty array is ndim=0 with no dimension descriptors, and the flags word
    is set iff the array actually contains a NULL. Cross-checked against
    PostgreSQL 16.
    """
    cases = [
        ("SELECT ARRAY[10,20,30]::int4[]", 1, 0, [(3, 1)]),
        ("SELECT '{}'::int4[]", 0, 0, []),
        ("SELECT ARRAY[1,NULL,3]::int4[]", 1, 1, [(3, 1)]),
        ("SELECT ARRAY['a','bb','ccc']::text[]", 1, 0, [(3, 1)]),
        ("SELECT ARRAY[ARRAY[1,2,3],ARRAY[4,5,6]]", 2, 0, [(2, 1), (3, 1)]),
        ("SELECT ARRAY[ARRAY[1,NULL],ARRAY[3,4]]", 2, 1, [(2, 1), (2, 1)]),
        ("SELECT ARRAY[true,false,NULL]::bool[]", 1, 1, [(3, 1)]),
    ]
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        for oid in (1007, 1009, 1000):  # int4[], text[], bool[]
            c.adapters.register_loader(oid, _RawBinaryLoader)
        with c.cursor(binary=True) as cur:
            for sql, ndim, flags, dims in cases:
                cur.execute(sql)
                raw = cur.fetchone()[0]
                assert _array_header(raw) == (ndim, flags, dims), (sql, raw.hex())
    finally:
        c.close()


def test_range_values_roundtrip():
    """Range values travel in both wire formats -- bound parameters, results,
    arrays of ranges and binary COPY -- and come back in PostgreSQL's
    canonical form. Cross-checked against PostgreSQL 18. psycopg sends small
    integer bounds as int2, which neither server reads inside an int4range or
    int8range, so the integer bounds here need their full width.
    """
    cases = [
        ("int4range", Int4Range(100000, 100005, "[]"), Range(100000, 100006)),
        ("int4range", Int4Range(empty=True), Range(empty=True)),
        ("int8range", Int8Range(None, 10_000_000_000, "(]"),
         Range(None, 10_000_000_001, "()")),
        ("numrange", NumericRange(Decimal("1.5"), Decimal("2.5"), "(]"),
         Range(Decimal("1.5"), Decimal("2.5"), "(]")),
        ("daterange", DateRange(date(2020, 1, 1), date(2020, 1, 31), "(]"),
         Range(date(2020, 1, 2), date(2020, 2, 1))),
        ("tsrange", TimestampRange(datetime(2020, 1, 1, 10), None),
         Range(datetime(2020, 1, 1, 10), None)),
        ("tstzrange",
         TimestamptzRange(datetime(2020, 1, 1, 10, tzinfo=timezone.utc),
                          datetime(2020, 1, 2, tzinfo=timezone.utc), "[]"),
         Range(datetime(2020, 1, 1, 10, tzinfo=timezone.utc),
               datetime(2020, 1, 2, tzinfo=timezone.utc), "[]")),
    ]
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    src = f"range_copy_src_{os.getpid()}"
    dst = f"range_copy_dst_{os.getpid()}"
    try:
        for binary in (False, True):
            with c.cursor(binary=binary) as cur:
                for name, value, expected in cases:
                    cur.execute(
                        f"SELECT %s::{name}, ARRAY[%s::{name}, 'empty'::{name}]",
                        (value, value))
                    assert cur.fetchone() == (expected, [expected, Range(empty=True)]), (
                        binary, name)
        rows = [
            (1, Int4Range(100000, 100005, "[]"), DateRange(date(2020, 1, 1), None),
             NumericRange(Decimal("1.5"), Decimal("2.5")), TimestamptzRange(empty=True)),
            (2, None, None, None, None),
        ]
        with c.cursor(binary=True) as cur:
            for table in (src, dst):
                cur.execute(f'DROP TABLE IF EXISTS "{table}"')
                cur.execute(f'CREATE TABLE "{table}" '
                            "(id int, r int4range, d daterange, n numrange, t tstzrange)")
            with cur.copy(f'COPY "{src}" FROM STDIN (FORMAT BINARY)') as cp:
                cp.set_types(["int4", "int4range", "daterange", "numrange", "tstzrange"])
                for row in rows:
                    cp.write_row(row)
            data = b""
            with cur.copy(f'COPY "{src}" TO STDOUT (FORMAT BINARY)') as cp:
                for chunk in cp:
                    data += bytes(chunk)
            with cur.copy(f'COPY "{dst}" FROM STDIN (FORMAT BINARY)') as cp:
                cp.write(data)
            cur.execute(f'SELECT * FROM "{dst}" ORDER BY id')
            assert cur.fetchall() == [
                (1, Range(100000, 100006), Range(date(2020, 1, 1), None),
                 Range(Decimal("1.5"), Decimal("2.5")), Range(empty=True)),
                (2, None, None, None, None),
            ]
    finally:
        with c.cursor() as cur:
            for table in (src, dst):
                cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


def test_binary_array_deeper_than_its_type():
    """A binary array carries its own number of dimensions. One with more
    dimensions than the parameter's array type holds is refused as malformed
    binary data, and the session keeps working.
    """
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        with c.cursor(binary=True) as cur:
            with pytest.raises(psycopg.errors.InvalidBinaryRepresentation):
                cur.execute("SELECT %b::int4[]", ([[1, 2], [3, 4]],))
        assert c.execute("SELECT 1").fetchone() == (1,)


def test_multirange_values_roundtrip():
    """Multirange values travel in both wire formats -- bound parameters,
    results, arrays of multiranges and binary COPY -- and come back sorted and
    merged as in PostgreSQL. Cross-checked against PostgreSQL 18. Integer
    bounds need their full width, as for ranges.
    """
    utc = timezone.utc
    cases = [
        ("int4multirange",
         Int4Multirange([Int4Range(100010, 100020), Int4Range(100000, 100005, "[]")]),
         Multirange([Range(100000, 100006), Range(100010, 100020)])),
        ("int4multirange", Int4Multirange(), Multirange()),
        ("int8multirange",
         Int8Multirange([Int8Range(None, 10_000_000_000, "(]"),
                         Int8Range(10_000_000_001, 10_000_000_005)]),
         Multirange([Range(None, 10_000_000_005, "()")])),
        ("nummultirange",
         NumericMultirange([NumericRange(Decimal("1.5"), Decimal("2.5"), "(]")]),
         Multirange([Range(Decimal("1.5"), Decimal("2.5"), "(]")])),
        ("datemultirange",
         DateMultirange([DateRange(date(2020, 1, 1), date(2020, 1, 31), "(]"),
                         DateRange(date(2020, 3, 1), None)]),
         Multirange([Range(date(2020, 1, 2), date(2020, 2, 1)), Range(date(2020, 3, 1), None)])),
        ("tsmultirange",
         TimestampMultirange([TimestampRange(datetime(2020, 1, 1, 10), None)]),
         Multirange([Range(datetime(2020, 1, 1, 10), None)])),
        ("tstzmultirange",
         TimestamptzMultirange([TimestamptzRange(datetime(2020, 1, 1, 10, tzinfo=utc),
                                                 datetime(2020, 1, 2, tzinfo=utc), "[]")]),
         Multirange([Range(datetime(2020, 1, 1, 10, tzinfo=utc),
                           datetime(2020, 1, 2, tzinfo=utc), "[]")])),
    ]
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    src = f"multirange_copy_src_{os.getpid()}"
    dst = f"multirange_copy_dst_{os.getpid()}"
    try:
        for binary in (False, True):
            with c.cursor(binary=binary) as cur:
                for name, value, expected in cases:
                    cur.execute(
                        f"SELECT %s::{name}, ARRAY[%s::{name}, '{{}}'::{name}]",
                        (value, value))
                    assert cur.fetchone() == (expected, [expected, Multirange()]), (
                        binary, name)
        rows = [
            (1, Int4Multirange([Int4Range(100000, 100005), Int4Range(100007, 100009)]),
             DateMultirange([DateRange(date(2020, 1, 1), None)]), NumericMultirange()),
            (2, None, None, None),
        ]
        with c.cursor(binary=True) as cur:
            for table in (src, dst):
                cur.execute(f'DROP TABLE IF EXISTS "{table}"')
                cur.execute(f'CREATE TABLE "{table}" '
                            "(id int, m int4multirange, d datemultirange, n nummultirange)")
            with cur.copy(f'COPY "{src}" FROM STDIN (FORMAT BINARY)') as cp:
                cp.set_types(["int4", "int4multirange", "datemultirange", "nummultirange"])
                for row in rows:
                    cp.write_row(row)
            for fmt in ("BINARY", "TEXT"):
                cur.execute(f'DELETE FROM "{dst}"')
                data = b""
                with cur.copy(f'COPY "{src}" TO STDOUT (FORMAT {fmt})') as cp:
                    for chunk in cp:
                        data += bytes(chunk)
                with cur.copy(f'COPY "{dst}" FROM STDIN (FORMAT {fmt})') as cp:
                    cp.write(data)
                cur.execute(f'SELECT * FROM "{dst}" ORDER BY id')
                assert cur.fetchall() == [
                    (1, Multirange([Range(100000, 100005), Range(100007, 100009)]),
                     Multirange([Range(date(2020, 1, 1), None)]), Multirange()),
                    (2, None, None, None),
                ], fmt
    finally:
        with c.cursor() as cur:
            for table in (src, dst):
                cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


# ---- pg_cancel_backend() / pg_terminate_backend() --------------------------


def test_pg_cancel_terminate_unknown_pid():
    # Both functions exist and return false for a pid that matches no backend,
    # and warn "PID N is not a PostgreSQL backend process" (matching PG).
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    notices: list[str] = []
    c.add_notice_handler(lambda d: notices.append(d.message_primary))
    try:
        with c.cursor() as cur:
            assert cur.execute("select pg_cancel_backend(2147483647)").fetchone()[0] is False
            assert cur.execute("select pg_terminate_backend(2147483647)").fetchone()[0] is False
        assert len(notices) == 2, notices
        assert all("is not a PostgreSQL backend process" in n for n in notices), notices
    finally:
        c.close()


def test_pg_cancel_terminate_negative_pid():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    notices: list[str] = []
    c.add_notice_handler(lambda d: notices.append(d.message_primary))
    try:
        with c.cursor() as cur:
            assert cur.execute("select pg_cancel_backend(-1)").fetchone()[0] is False
            assert cur.execute("select pg_terminate_backend(-1)").fetchone()[0] is False
        assert notices == ["PID -1 is not a PostgreSQL backend process"] * 2, notices
    finally:
        c.close()


def test_pg_terminate_backend_drops_connection():
    # pg_terminate_backend() really terminates: the victim's connection is
    # closed by the server, not merely its query cancelled. The close is
    # asynchronous, so poll the victim until it observes the drop.
    victim = psycopg.connect(**conn_kwargs(), autocommit=True)
    killer = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with victim.cursor() as cur:
            pid = cur.execute("select pg_backend_pid()").fetchone()[0]
        with killer.cursor() as cur:
            assert cur.execute(f"select pg_terminate_backend({pid})").fetchone()[0] is True
        deadline = time.time() + 10
        while True:
            try:
                victim.execute("select 1")
            except psycopg.Error:
                break
            assert time.time() < deadline, "victim connection survived pg_terminate_backend"
            time.sleep(0.05)
    finally:
        killer.close()
        try:
            victim.close()
        except psycopg.Error:
            pass


def test_pg_backend_pid_is_positive():
    # pg_backend_pid() is the high half of the random cancel key; PG pids are
    # positive int32, so it must land in [1, INT32_MAX] -- never zero/negative.
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            pid = cur.execute("select pg_backend_pid()").fetchone()[0]
            assert isinstance(pid, int) and 1 <= pid <= 2147483647, pid
    finally:
        c.close()


def test_set_boolean_guc_on_off():
    # PG accepts on/off (bare and quoted) as boolean SET values. serenedb matches
    # via a DuckDB bool-cast patch (off / 'on' / 'off') plus a SET-value grammar
    # rule for the bare ON/OFF keywords (ON is reserved).
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for v in ("on", "off", "ON", "OFF", "'on'", "'off'", "true", "1"):
                cur.execute(f"SET standard_conforming_strings = {v}")
                assert cur.statusmessage == "SET", v
    finally:
        c.close()


def test_datestyle_intervalstyle_validation():
    # Invalid DateStyle/IntervalStyle are rejected with 22023 (like PG), not
    # silently stored; valid values are accepted. (TimeZone validation is a
    # separate followup.)
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for good in ("ISO, MDY", "German", "SQL, DMY", "Postgres, YMD"):
                cur.execute(f"SET DateStyle = '{good}'")
                assert cur.statusmessage == "SET", good
            for good in ("iso_8601", "postgres", "sql_standard", "postgres_verbose"):
                cur.execute(f"SET IntervalStyle = '{good}'")
                assert cur.statusmessage == "SET", good
            for bad in ("SET DateStyle = 'bogus'", "SET IntervalStyle = 'nope'"):
                with pytest.raises(psycopg.Error) as ei:
                    cur.execute(bad)
                assert ei.value.sqlstate == "22023", (bad, ei.value.sqlstate)
    finally:
        c.close()


def test_standalone_commit_rollback_no_txn_warns_25p01():
    # COMMIT/ROLLBACK with no active transaction -> PG WARNING 25P01
    # "there is no transaction in progress" (not 01000 + the raw DuckDB text).
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    diags: list[tuple] = []
    c.add_notice_handler(lambda d: diags.append((d.sqlstate, d.message_primary)))
    try:
        with c.cursor() as cur:
            cur.execute("COMMIT")
            cur.execute("ROLLBACK")
        assert [s for s, _ in diags] == ["25P01", "25P01"], diags
        assert all("there is no transaction in progress" in m for _, m in diags), diags
    finally:
        c.close()


def test_set_local_outside_a_transaction_block_warns_25p01():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    diags: list[tuple] = []
    c.add_notice_handler(lambda d: diags.append((d.severity, d.sqlstate, d.message_primary)))
    try:
        with c.cursor() as cur:
            cur.execute("SHOW application_name")
            before = cur.fetchone()
            cur.execute("SET LOCAL application_name = 'set_local_warns'")
            cur.execute("SELECT set_config('application_name', 'set_config_quiet', true)")
            cur.execute("SHOW application_name")
            assert cur.fetchone() == before
        assert diags == [("WARNING", "25P01", "SET LOCAL can only be used in transaction blocks")], diags
    finally:
        c.close()


def test_client_min_messages_chooses_the_notices():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    seen: list[tuple] = []
    c.add_notice_handler(lambda d: seen.append((d.severity, d.message_primary)))
    skipped = ("NOTICE", 'table "cmm_missing" does not exist, skipping')
    warned = ("WARNING", "there is no transaction in progress")
    try:
        for level, expected in (("notice", [skipped, warned]), ("debug1", [skipped, warned]),
                                ("warning", [warned]), ("error", [])):
            c.execute(f"SET client_min_messages = {level}")
            seen.clear()
            c.execute("DROP TABLE IF EXISTS cmm_missing")
            c.execute("COMMIT")
            assert seen == expected, (level, seen)
        c.execute("RESET client_min_messages")
        c.execute("BEGIN")
        c.execute("SET LOCAL client_min_messages = error")
        seen.clear()
        c.execute("DROP TABLE IF EXISTS cmm_missing")
        assert seen == [], seen
        c.execute("COMMIT")
        c.execute("DROP TABLE IF EXISTS cmm_missing")
        assert seen == [skipped], seen
    finally:
        c.close()


def test_engine_warning_reaches_the_client_as_a_notice():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    diags: list[tuple] = []
    c.add_notice_handler(lambda d: diags.append((d.severity, d.message_primary)))
    try:
        with c.cursor() as cur:
            cur.execute(
                "VALUES (32942348563242.111222333444555666777888::DECIMAL(38,24)), "
                "(NULL::NUMERIC)"
            )
        assert [s for s, _ in diags] == ["WARNING"], diags
        assert "Potential loss of decimal precision" in diags[0][1], diags
    finally:
        c.close()


def test_distinct_statistics_on_a_boolean_or_bit_column_warn():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    diags: list[tuple] = []
    try:
        with c.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS distinct_warn")
            c.add_notice_handler(lambda d: diags.append((d.severity, d.message_primary)))
            cur.execute(
                "CREATE TABLE distinct_warn "
                "(id INT PRIMARY KEY, flag BOOLEAN, bits BIT, v BIGINT)"
            )
            cur.execute(
                "CREATE INDEX distinct_warn_idx ON distinct_warn USING inverted(id) "
                "INCLUDE (flag included (distinct = 'exact'), "
                "bits included (distinct = 'sampled'), "
                "v included (distinct = 'exact'))"
            )
        assert diags == [
            (
                "WARNING",
                "Column 'flag': distinct statistics of a BOOLEAN column "
                "do not help query planning",
            ),
            (
                "WARNING",
                "Column 'bits': distinct statistics of a BIT column "
                "do not help query planning",
            ),
        ], diags
    finally:
        with c.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS distinct_warn")
        c.close()


def test_client_side_password_hash_and_md5_rename_notice():
    role = f"pw_client_{os.getpid()}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    notices: list[tuple] = []
    admin.add_notice_handler(lambda d: notices.append((d.severity, d.message_primary)))
    try:
        admin.execute(f"CREATE ROLE {role} LOGIN")
        verifier = admin.pgconn.encrypt_password(b"pw_client_secret", role.encode()).decode()
        assert verifier.startswith("SCRAM-SHA-256$"), verifier
        admin.execute(f"ALTER ROLE {role} PASSWORD '{verifier}'")
        with psycopg.connect(**{**conn_kwargs(), "user": role, "password": "pw_client_secret"}) as c:
            assert c.execute("SELECT current_user").fetchone() == (role,)
        admin.execute("SET password_encryption = 'md5'")
        md5 = admin.pgconn.encrypt_password(b"pw_client_secret", role.encode()).decode()
        assert md5 == "md5" + hashlib.md5(b"pw_client_secret" + role.encode()).hexdigest(), md5
        admin.execute(f"ALTER ROLE {role} PASSWORD '{md5}'")
        admin.execute(f"ALTER ROLE {role} RENAME TO {role}_r")
        assert ("NOTICE", "MD5 password cleared because of role rename") in notices, notices
    finally:
        admin.execute(f"DROP ROLE IF EXISTS {role}")
        admin.execute(f"DROP ROLE IF EXISTS {role}_r")
        admin.close()


def test_vacuum_walk_warns_only_about_tables_the_role_can_see():
    suffix = os.getpid()
    role = f"vac_walk_role_{suffix}"
    hidden = f"vac_walk_hidden_{suffix}"
    shown = f"vac_walk_shown_{suffix}"
    index = f"vac_walk_ix_{suffix}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'vac_walk_pw'")
        admin.execute(f"CREATE TABLE {hidden} (a integer)")
        admin.execute(f"CREATE INDEX {index} ON {hidden} USING inverted(a)")
        admin.execute(f"CREATE TABLE {shown} (a integer)")
        admin.execute(f"GRANT SELECT ON {shown} TO {role}")
        c = psycopg.connect(
            **{**conn_kwargs(), "user": role, "password": "vac_walk_pw"}, autocommit=True
        )
        notices: list[str] = []
        c.add_notice_handler(lambda d: notices.append(d.message_primary))
        try:
            c.execute("VACUUM (COMPACT_ALL)")
            c.execute("VACUUM (FLUSH_ALL)")
            with pytest.raises(psycopg.errors.UndefinedTable) as ei:
                c.execute(f"VACUUM (FLUSH_INDEX) {index}")
            assert ei.value.diag.message_primary == f'relation "{index}" does not exist'
        finally:
            c.close()
        assert f'permission denied to compact "{shown}", skipping it' in notices, notices
        assert f'permission denied to flush "{shown}", skipping it' in notices, notices
        assert not any(hidden in n or index in n for n in notices), notices
    finally:
        admin.execute(f"DROP TABLE IF EXISTS {hidden}")
        admin.execute(f"DROP TABLE IF EXISTS {shown}")
        admin.execute(f"DROP ROLE IF EXISTS {role}")
        admin.close()


def test_analyze_without_maintain_warns_and_skips():
    suffix = os.getpid()
    role = f"analyze_reader_{suffix}"
    table = f"analyze_ledger_{suffix}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'analyze_pw'")
        admin.execute(f"CREATE TABLE {table} (a integer)")
        admin.execute(f"GRANT SELECT ON {table} TO {role}")
        c = psycopg.connect(
            **{**conn_kwargs(), "user": role, "password": "analyze_pw"}, autocommit=True
        )
        notices: list[str] = []
        c.add_notice_handler(lambda d: notices.append(d.message_primary))
        try:
            c.execute(f"ANALYZE {table}")
            c.execute(f"VACUUM {table}")
        finally:
            c.close()
        assert notices == [
            f'permission denied to analyze "{table}", skipping it',
            f'permission denied to vacuum "{table}", skipping it',
        ], notices
    finally:
        admin.execute(f"DROP TABLE IF EXISTS {table}")
        admin.execute(f"DROP ROLE IF EXISTS {role}")
        admin.close()


def test_owner_of_a_database_may_vacuum_what_is_in_it():
    suffix = os.getpid()
    role = f"vac_owner_{suffix}"
    database = f"vac_owner_db_{suffix}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'vac_owner_pw'")
        admin.execute(f"CREATE DATABASE {database} OWNER {role}")
        with psycopg.connect(**{**conn_kwargs(), "dbname": database}, autocommit=True) as c:
            c.execute("CREATE TABLE of_other (a integer)")
            c.execute("CREATE VIEW v AS SELECT 1 AS a")
        own = {**conn_kwargs(), "user": role, "password": "vac_owner_pw"}
        statements = [
            "VACUUM pg_catalog.pg_class",
            "ANALYZE pg_catalog.pg_class",
            "VACUUM pg_catalog.pg_authid",
            "VACUUM information_schema.tables",
        ]

        def warnings_of(dbname, *more):
            notices: list[str] = []
            with psycopg.connect(**{**own, "dbname": dbname}, autocommit=True) as c:
                c.add_notice_handler(lambda d: notices.append(d.message_primary))
                for statement in [*more, *statements]:
                    c.execute(statement)
            return notices

        shared = 'permission denied to vacuum "pg_authid", skipping it'
        view = 'skipping "tables" --- cannot vacuum non-tables or special system tables'
        assert warnings_of(database, "VACUUM of_other", "ANALYZE of_other", "VACUUM v") == [
            'skipping "v" --- cannot vacuum non-tables or special system tables',
            shared,
            view,
        ]
        assert warnings_of(conn_kwargs()["dbname"]) == [
            'permission denied to vacuum "pg_class", skipping it',
            'permission denied to analyze "pg_class", skipping it',
            shared,
            view,
        ]
    finally:
        admin.execute(f"DROP DATABASE IF EXISTS {database}")
        admin.execute(f"DROP ROLE IF EXISTS {role}")
        admin.close()


def test_partial_grant_and_revoke_warn_as_postgresql():
    suffix = os.getpid()
    grantor = f"pgw_grantor_{suffix}"
    grantee = f"pgw_grantee_{suffix}"
    other = f"pgw_other_{suffix}"
    table = f"pgw_ledger_{suffix}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        admin.execute(f"CREATE ROLE {grantor} LOGIN PASSWORD 'pgw_pw'")
        admin.execute(f"CREATE ROLE {grantee}")
        admin.execute(f"CREATE ROLE {other}")
        admin.execute(f"CREATE TABLE {table} (a integer, b integer)")
        admin.execute(f"GRANT SELECT ON {table} TO {grantor}")
        admin.execute(f"GRANT INSERT ON {table} TO {grantor} WITH GRANT OPTION")
        admin.execute(f"GRANT UPDATE (a) ON {table} TO {grantor} WITH GRANT OPTION")
        c = psycopg.connect(
            **{**conn_kwargs(), "user": grantor, "password": "pgw_pw"}, autocommit=True
        )
        diags: list[tuple] = []
        c.add_notice_handler(lambda d: diags.append((d.severity, d.sqlstate, d.message_primary)))
        try:
            c.execute(f"GRANT SELECT ON {table} TO {grantee}")
            c.execute(f"GRANT SELECT, INSERT ON {table} TO {grantee}")
            c.execute(f"GRANT ALL ON {table} TO {grantee}")
            c.execute(f"GRANT UPDATE (a, b) ON {table} TO {grantee}")
            c.execute(f"REVOKE SELECT ON {table} FROM {grantee}")
            c.execute(f"REVOKE INSERT ON {table} FROM {grantee}")
            c.execute(f"GRANT SELECT ON {table} TO {grantee}, {other}")
        finally:
            c.close()
        assert diags == [
            ("WARNING", "01007", f'no privileges were granted for "{table}"'),
            ("WARNING", "01007", f'not all privileges were granted for "{table}"'),
            ("WARNING", "01007", f'no privileges were granted for column "b" of relation "{table}"'),
            ("WARNING", "01006", f'no privileges could be revoked for "{table}"'),
            ("WARNING", "01006", f'no privileges could be revoked for column "a" of relation "{table}"'),
            ("WARNING", "01006", f'no privileges could be revoked for column "b" of relation "{table}"'),
            ("WARNING", "01007", f'no privileges were granted for "{table}"'),
        ], diags
        held = admin.execute(
            f"SELECT has_table_privilege('{grantee}', '{table}', 'SELECT'),"
            f" has_table_privilege('{grantee}', '{table}', 'INSERT'),"
            f" has_column_privilege('{grantee}', '{table}', 'a', 'UPDATE'),"
            f" has_column_privilege('{grantee}', '{table}', 'b', 'UPDATE')"
        ).fetchone()
        assert held == (False, False, True, False), held
    finally:
        admin.execute(f"DROP TABLE IF EXISTS {table}")
        admin.execute(f"DROP ROLE IF EXISTS {other}")
        admin.execute(f"DROP ROLE IF EXISTS {grantee}")
        admin.execute(f"DROP ROLE IF EXISTS {grantor}")
        admin.close()


def test_repeated_membership_grant_and_revoke_notify_as_postgresql():
    suffix = os.getpid()
    group = f"mbn_group_{suffix}"
    member = f"mbn_member_{suffix}"
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    diags: list[tuple] = []
    admin.add_notice_handler(lambda d: diags.append((d.severity, d.sqlstate, d.message_primary)))
    try:
        admin.execute(f"CREATE ROLE {group}")
        admin.execute(f"CREATE ROLE {member}")
        admin.execute(f"GRANT {group} TO {member}")
        admin.execute(f"GRANT {group} TO {member}")
        admin.execute(f"REVOKE {group} FROM {member}")
        admin.execute(f"REVOKE {group} FROM {member}")
        assert diags == [
            (
                "NOTICE",
                "00000",
                f'role "{member}" has already been granted membership in role "{group}" by role "postgres"',
            ),
            (
                "WARNING",
                "01000",
                f'role "{member}" has not been granted membership in role "{group}" by role "postgres"',
            ),
        ], diags
    finally:
        admin.execute(f"DROP ROLE IF EXISTS {member}")
        admin.execute(f"DROP ROLE IF EXISTS {group}")
        admin.close()


def test_a_statement_that_skips_says_so_as_postgresql():
    table = f"skip_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    diags: list[tuple] = []
    c.add_notice_handler(lambda d: diags.append((d.severity, d.message_primary)))
    try:
        c.execute(f"CREATE TABLE {table} (a integer)")
        c.execute(f"DROP TABLE IF EXISTS {table}_none")
        c.execute(f"DROP SCHEMA IF EXISTS {table}_none")
        c.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS a serial PRIMARY KEY")
        c.execute(f"ALTER TABLE {table} DROP COLUMN IF EXISTS b")
        c.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS b")
        c.execute(f"ALTER TABLE IF EXISTS {table}_none ADD COLUMN a integer")
        c.execute(f"CREATE TABLE IF NOT EXISTS {table} (b integer)")
        c.execute(f"REINDEX TABLE {table}")
        assert diags == [
            ("NOTICE", message)
            for message in (
                f'table "{table}_none" does not exist, skipping',
                f'schema "{table}_none" does not exist, skipping',
                f'column "a" of relation "{table}" already exists, skipping',
                f'column "b" of relation "{table}" does not exist, skipping',
                f'constraint "b" of relation "{table}" does not exist, skipping',
                f'relation "{table}_none" does not exist, skipping',
                f'relation "{table}" already exists, skipping',
                f'table "{table}" has no indexes to reindex',
            )
        ], diags
    finally:
        c.execute(f"DROP TABLE IF EXISTS {table}")
        c.close()


def test_what_becomes_temporary_says_so():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        notices: list[str] = []
        c.add_notice_handler(lambda d: notices.append(d.message_primary))
        c.execute("CREATE TEMP TABLE tmpn_t (a integer)")
        c.execute("CREATE TEMP TYPE tmpn_e AS ENUM ('p')")
        c.execute("CREATE VIEW tmpn_v AS SELECT a FROM tmpn_t")
        c.execute("CREATE TABLE tmpn_p (x tmpn_e)")
        c.execute("CREATE FUNCTION tmpn_f(a text) RETURNS boolean RETURN a::tmpn_e = 'p'")
        c.execute("CREATE TEMP VIEW tmpn_quiet AS SELECT a FROM tmpn_t")
        assert notices == [
            'view "tmpn_v" will be a temporary view',
            'table "tmpn_p" will be a temporary table',
            'function "tmpn_f" will be a temporary function',
        ], notices


def test_a_second_index_on_a_table_fails_at_once_and_names_the_process():
    table = f"second_index_{os.getpid()}"
    with (
        psycopg.connect(**conn_kwargs(), autocommit=True) as one,
        psycopg.connect(**conn_kwargs(), autocommit=True) as two,
    ):
        one.execute(f"CREATE TABLE {table} (id integer, body text)")
        try:
            one.execute("BEGIN")
            one.execute(f"CREATE INDEX {table}_1 ON {table} USING inverted (body)")
            two.execute("SET statement_timeout = '60s'")
            second = f"CREATE INDEX {table}_2 ON {table} USING inverted (id, body)"
            with pytest.raises(psycopg.errors.SerializationFailure) as failed:
                two.execute(second)
            diag = failed.value.diag
            assert diag.message_primary == f'table "{table}" is being changed by another transaction'
            assert diag.message_detail == f"Process {one.info.backend_pid} is changing it."
            assert diag.message_hint == "Retry once that transaction commits or rolls back."
            one.execute("COMMIT")
            two.execute(second)
            assert two.execute(
                "SELECT indexname FROM pg_indexes WHERE tablename = %s ORDER BY indexname", (table,)
            ).fetchall() == [(f"{table}_1",), (f"{table}_2",)]
        finally:
            one.rollback()
            one.execute(f"DROP TABLE {table}")


def test_a_prepared_explain_is_planned_with_the_settings_of_now():
    table = f"prepared_explain_{os.getpid()}"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f"CREATE TABLE {table} AS SELECT i AS a, i AS b FROM range(1000) t(i)")
        try:
            explain = f"EXPLAIN (FORMAT compact) SELECT * FROM {table} WHERE a = 1"

            def has_filter() -> bool:
                return any("FILTER" in line for line, in c.execute(explain, prepare=True))

            assert not has_filter()
            c.execute("SET disabled_optimizers = 'filter_pushdown'")
            assert has_filter()
            c.execute("RESET disabled_optimizers")
            assert not has_filter()
        finally:
            c.execute(f"DROP TABLE {table}")


def test_unenforced_setting_warns_unless_it_gets_its_default():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    notices: list[str] = []
    c.add_notice_handler(lambda d: notices.append(d.message_primary))
    try:
        with c.cursor() as cur:
            cur.execute("SET DateStyle = 'German'")
            cur.execute("RESET DateStyle")
            cur.execute("SET IntervalStyle = 'sql_standard'")
            cur.execute("SET IntervalStyle = 'postgres'")
            cur.execute("SET lock_timeout = 5")
            cur.execute("SET lock_timeout = 5")
            cur.execute("SET lock_timeout = 0")
            cur.execute("SET lock_timeout = '6s'")
            cur.execute("RESET lock_timeout")
            cur.execute("SET lock_timeout = '7s'")
            cur.execute("RESET ALL")
            cur.execute("SET lock_timeout = '8s'")
            cur.execute("DISCARD ALL")
            cur.execute("SHOW lock_timeout")
            assert cur.fetchone() == ("0",)
        assert notices == [
            'parameter "lock_timeout" is accepted for compatibility but is '
            "not enforced by serened"
        ] * 4, notices
    finally:
        c.close()


def test_set_to_default_answers_set():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    notices: list[str] = []
    c.add_notice_handler(lambda d: notices.append(d.message_primary))
    try:
        for statement, tag in (
            ("SET search_path TO DEFAULT", "SET"),
            ("SET TIME ZONE LOCAL", "SET"),
            ("SET SESSION AUTHORIZATION DEFAULT", "SET"),
            ("SET NAMES", "SET"),
            ("RESET search_path", "RESET"),
            ("RESET ALL", "RESET"),
        ):
            assert c.execute(statement).statusmessage == tag, statement
        assert notices == [], notices
        c.execute("SET LOCAL search_path TO DEFAULT")
        c.execute("RESET LOCAL search_path")
        assert notices == [
            "SET LOCAL can only be used in transaction blocks",
            "RESET LOCAL can only be used in transaction blocks",
        ], notices
    finally:
        c.close()


def test_offset_without_guaranteed_order_warns():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    diags: list[tuple] = []
    c.add_notice_handler(lambda d: diags.append((d.severity, d.message_primary)))
    grouped = "SELECT k, count(*) FROM (VALUES ('a'), ('b'), ('a')) t(k) GROUP BY k"
    try:
        with c.cursor() as cur:
            cur.execute(grouped + " ORDER BY k OFFSET 1")
            assert cur.fetchall() == [("b", 1)]
            assert diags == [], diags
            cur.execute(grouped + " OFFSET 1")
            assert len(cur.fetchall()) == 1
        assert [s for s, _ in diags] == ["WARNING"], diags
        assert "row order is not guaranteed" in diags[0][1], diags
    finally:
        c.close()


def test_reindex_forwards_the_notices_of_its_scan(tmp_path):
    name = f"rnf_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    notices: list[str] = []
    c.add_notice_handler(lambda d: notices.append(d.message_primary))
    try:
        with c.cursor() as cur:
            cur.execute(
                "COPY (SELECT i AS id, 'row ' || i AS body FROM range(3) t(i)) "
                f"TO '{tmp_path}/{name}_1.parquet'")
            cur.execute(
                f'CREATE VIEW "{name}" AS SELECT id, any_value(body) AS body '
                f"FROM read_parquet('{tmp_path}/{name}_*.parquet') "
                "GROUP BY id OFFSET 0")
            cur.execute(
                f'CREATE INDEX "{name}_idx" ON "{name}" '
                "USING inverted (id, body) "
                "WITH (reindex_interval = 0, compaction_interval = 0)")
            cur.execute(
                "COPY (SELECT i AS id, 'row ' || i AS body "
                f"FROM range(3, 5) t(i)) TO '{tmp_path}/{name}_2.parquet'")
            notices.clear()
            cur.execute(f'REINDEX INDEX "{name}_idx"')
            cur.execute(
                "SELECT action, files_added, files_changed, files_removed, files_rescanned "
                "FROM sdb_reindex_runs() WHERE database_name = current_database() "
                f"AND index_name = '{name}_idx' ORDER BY finish_time DESC LIMIT 1")
            assert cur.fetchall() == [("rebuild", 0, 0, 0, 0)]
        assert len(notices) == 1, notices
        assert "row order is not guaranteed" in notices[0], notices
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP INDEX IF EXISTS "{name}_idx"')
            cur.execute(f'DROP VIEW IF EXISTS "{name}"')
        c.close()


def test_copy_text_header():
    # PG honors HEADER in FORMAT text (DuckDB treats it as csv-only): TO STDOUT
    # emits the column-name header line, FROM STDIN skips the first line.
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    table = f"cphdr_{os.getpid()}"
    try:
        with c.cursor() as cur:
            with cur.copy(
                "COPY (SELECT 1 AS a, 'x' AS b) TO STDOUT (FORMAT text, HEADER)"
            ) as cp:
                out = b"".join(cp)
            assert out == b"a\tb\n1\tx\n", out

            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
            cur.execute(f'CREATE TABLE "{table}" (a int, b text)')
            with cur.copy(
                f'COPY "{table}" FROM STDIN (FORMAT text, HEADER)'
            ) as cp:
                cp.write("a\tb\n1\tx\n2\ty\n")
            rows = cur.execute(
                f'SELECT a, b FROM "{table}" ORDER BY a'
            ).fetchall()
            assert rows == [(1, "x"), (2, "y")], rows
    finally:
        with c.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.close()


def test_pg_cancel_backend_cancels_running_query():
    # A second session cancels the victim's in-flight query by pid; the victim's
    # query fails with 57014 (query_canceled).
    admin = psycopg.connect(**conn_kwargs(), autocommit=True)
    victim = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        vpid = victim.execute("select pg_backend_pid()").fetchone()[0]
        outcome: dict[str, object] = {}

        def run_long():
            try:
                victim.execute(
                    "select count(*) from generate_series(1, 200000000000) g(i)")
                outcome["sqlstate"] = "completed"
            except psycopg.Error as e:
                outcome["sqlstate"] = e.sqlstate

        worker = threading.Thread(target=run_long)
        worker.start()
        try:
            for _ in range(50):  # let the query start, then cancel (poll up to ~5s)
                time.sleep(0.1)
                admin.execute("select pg_cancel_backend(%s)", (vpid,))
                if not worker.is_alive():
                    break
        finally:
            worker.join(timeout=15)
        assert not worker.is_alive(), "victim query was not cancelled"
        assert outcome.get("sqlstate") == "57014", outcome
    finally:
        admin.close()
        victim.close()


REWRITE_FAULT = "slow_expression_rewrite"
STATISTICS_FAULT = "slow_statistics_propagation"


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
@pytest.mark.parametrize(
    ("fault", "query"),
    [
        (
            REWRITE_FAULT,
            "SELECT x IN ({}) FROM (VALUES (0)) t(x)".format(
                ", ".join(str(i) for i in range(1, 10001))),
        ),
        (
            STATISTICS_FAULT,
            " UNION ALL ".join(
                f"SELECT DISTINCT x + {i} FROM (VALUES (0)) t(x)" for i in range(500)),
        ),
    ],
    ids=["rewrite", "statistics"],
)
def test_statement_timeout_interrupts_planning(fault, query):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute("SET statement_timeout = '1s'")
        c.execute(f"SET GLOBAL sdb_faults = '{fault}'")
        start = time.monotonic()
        with pytest.raises(psycopg.errors.QueryCanceled):
            c.execute(query)
        elapsed = time.monotonic() - start
        c.execute("RESET GLOBAL sdb_faults")
    assert elapsed < 5, elapsed


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_statement_timeout_interrupts_a_vacuum_merge():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute("CREATE TABLE vacuum_merge_timeout (id BIGINT, body TEXT) "
                  "WITH (compaction_interval = 0)")
        for _ in range(4):
            c.execute("INSERT INTO vacuum_merge_timeout "
                      "SELECT i, 'x' || i FROM range(500000) t(i)")
        c.execute("VACUUM (FLUSH_TABLE) vacuum_merge_timeout")
        c.execute("SET statement_timeout = '1s'")
        c.execute("SET GLOBAL sdb_faults = 'slow_vacuum_merge'")
        start = time.monotonic()
        with pytest.raises(psycopg.errors.QueryCanceled):
            c.execute("VACUUM (COMPACT_TABLE) vacuum_merge_timeout")
        elapsed = time.monotonic() - start
        c.execute("RESET GLOBAL sdb_faults")
        c.execute("RESET statement_timeout")
        c.execute("DROP TABLE vacuum_merge_timeout")
    assert elapsed < 5, elapsed


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_vacuum_reports_out_of_memory():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute("CREATE TABLE vacuum_oom (id BIGINT) WITH (compaction_interval = 0)")
        for _ in range(2):
            c.execute("INSERT INTO vacuum_oom SELECT i FROM range(1000) t(i)")
            c.execute("VACUUM (FLUSH_TABLE) vacuum_oom")
        c.execute("SET sdb_faults = 'irs::MergeUnitOutOfMemory'")
        with pytest.raises(psycopg.errors.OutOfMemory, match="failed to compact"):
            c.execute("VACUUM (COMPACT_TABLE) vacuum_oom")
        c.execute("RESET sdb_faults")
        c.execute("VACUUM (COMPACT_TABLE) vacuum_oom")
        assert c.execute("SELECT count(*) FROM vacuum_oom").fetchone() == (2000,)
        c.execute("DROP TABLE vacuum_oom")


def test_binary_parameters_after_an_untyped_null():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        assert c.execute("SELECT %s, %b::INTEGER", (None, 7)).fetchone() == (None, 7)
        assert c.execute(
            "SELECT * FROM (VALUES (%b::INTEGER, %s), (%b::INTEGER, %s)) t(a, b)",
            (1, None, 2, None),
        ).fetchall() == [(1, None), (2, None)]


def test_binary_parameters_after_an_untyped_null_in_a_transaction():
    with psycopg.connect(**conn_kwargs()) as c:
        assert c.execute("SELECT %s, %b::INTEGER", (None, 7)).fetchone() == (None, 7)
        c.rollback()


def _protocol_statements(c: psycopg.Connection) -> list[str]:
    rows = c.execute(
        "SELECT name FROM pg_prepared_statements WHERE NOT from_sql ORDER BY name",
        prepare=False,
    ).fetchall()
    return [name for (name,) in rows]


def test_prepared_statement_cache_flush_releases_server_statements():
    with psycopg.connect(**conn_kwargs(), prepare_threshold=0) as c:
        assert c.execute("SELECT %s::INTEGER + 1", (41,)).fetchone() == (42,)
        assert c.execute("SELECT %s::TEXT", ("x",)).fetchone() == ("x",)
        assert len(_protocol_statements(c)) == 2
        c.rollback()
        assert _protocol_statements(c) == []
        assert c.execute("SELECT %s::INTEGER + 1", (1,)).fetchone() == (2,)
        assert len(_protocol_statements(c)) == 1
        c.rollback()


def test_discard_all_drops_driver_prepared_statements():
    with psycopg.connect(**conn_kwargs(), autocommit=True, prepare_threshold=0) as c:
        assert c.execute("SELECT %s::INTEGER", (5,)).fetchone() == (5,)
        c.execute("DISCARD ALL", prepare=False)
        assert _protocol_statements(c) == []
        assert c.execute("SELECT %s::INTEGER + 1", (6,)).fetchone() == (7,)


def test_prepared_multi_statement_command_runs_every_execute():
    # A command the parser expands into several statements runs on every
    # Execute of its prepared statement, not only on the first.
    a, b = "prep_multi_a", "prep_multi_b"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f'DROP TABLE IF EXISTS "{a}"')
        c.execute(f'DROP TABLE IF EXISTS "{b}"')
        c.execute(f'CREATE TABLE "{a}" (x INT)')
        c.execute(f'CREATE TABLE "{b}" (y INT)')
        try:
            for attempt in range(3):
                for truncate in (f'TRUNCATE "{a}", "{b}"',
                                 f'TRUNCATE "{a}", "{b}" RESTART IDENTITY'):
                    c.execute(f'INSERT INTO "{a}" VALUES (1)')
                    c.execute(f'INSERT INTO "{b}" VALUES (2)')
                    c.execute(truncate, prepare=True)
                    counts = c.execute(
                        f'SELECT (SELECT count(*) FROM "{a}"), '
                        f'(SELECT count(*) FROM "{b}")').fetchone()
                    assert counts == (0, 0), (attempt, truncate)
        finally:
            c.execute(f'DROP TABLE IF EXISTS "{a}"')
            c.execute(f'DROP TABLE IF EXISTS "{b}"')


@pytest.mark.parametrize("binary", [False, True])
def test_a_bignum_is_received_as_a_numeric(binary):
    values = [0, -1, 9999, 10000, 100010000, 2**127, -(10**60) + 7, int("9" * 1000)]
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c, c.cursor(binary=binary) as cur:
        for value in values:
            cur.execute(f"SELECT '{value}'::BIGNUM, ARRAY['{value}'::BIGNUM, NULL]")
            assert [column.type_code for column in cur.description] == [1700, 1231]
            assert cur.fetchone() == (Decimal(value), [Decimal(value), None]), value
        if binary:
            with pytest.raises(psycopg.errors.NumericValueOutOfRange):
                cur.execute("SELECT repeat('9', 131069)::BIGNUM")
        else:
            cur.execute("SELECT repeat('9', 131069)::BIGNUM")
            assert cur.fetchone() == (Decimal("9" * 131069),)


@pytest.mark.parametrize("fmt", ["%s", "%t", "%b"])
def test_a_numeric_of_any_length_is_sent_to_a_bignum(fmt):
    values = [
        Decimal(value)
        for value in (12, -1, 10**60 + 7, -(10**45), int("9" * 1000), "1.2E+100", "-7E+40")
    ]
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c, c.cursor() as cur:
        cur.execute("CREATE TEMP TABLE numerics (id INT, v BIGNUM)")
        for i, value in enumerate(values):
            cur.execute(f"INSERT INTO numerics VALUES ({i}, {fmt})", [value])
            cur.execute(f"SELECT id, v FROM numerics WHERE v = {fmt}", [value])
            assert cur.fetchall() == [(i, value)]
        cur.execute(f"SELECT count(*) FROM numerics WHERE v = ANY({fmt}::BIGNUM[])", [values])
        assert cur.fetchone() == (len(values),)


def test_a_bignum_is_copied_in_binary():
    rows = [(1, Decimal(10**60 + 7)), (2, None), (3, Decimal(-5)), (4, Decimal(0))]
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c, c.cursor() as cur:
        cur.execute("CREATE TEMP TABLE copied (id INT, v BIGNUM)")
        with cur.copy("COPY copied FROM STDIN (FORMAT binary)") as copy:
            copy.set_types(["int4", "numeric"])
            for row in rows:
                copy.write_row(row)
        cur.execute("SELECT id, v FROM copied ORDER BY id")
        assert cur.fetchall() == rows
        with cur.copy("COPY (SELECT * FROM copied ORDER BY id) TO STDOUT (FORMAT binary)") as copy:
            copy.set_types(["int4", "numeric"])
            assert list(copy.rows()) == rows


@pytest.mark.parametrize("fmt", ["%s", "%b"])
def test_decimal_parameter_keeps_its_digits(fmt):
    values = [
        Decimal("1.5"),
        Decimal("-0.000123"),
        Decimal("0"),
        Decimal("1E+20"),
        Decimal("12345678901234567890.123456789012345678"),
    ]
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        for value in values:
            (got,) = c.execute(f"SELECT {fmt}", (value,)).fetchone()
            assert got == value, value
        assert c.execute(f"SELECT {fmt} * 2", (Decimal("1.25"),)).fetchone() == (
            Decimal("2.50"),
        )
        assert c.execute(
            f"SELECT {fmt}", ([Decimal("1.5"), None, Decimal("-2.25")],)
        ).fetchone() == ([Decimal("1.5"), None, Decimal("-2.25")],)


@pytest.mark.parametrize("fmt", ["%s", "%b"])
def test_decimal_parameter_rounds_once_into_a_column(fmt):
    table = "decimal_param_column"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.execute(f'CREATE TABLE "{table}" (a NUMERIC(10, 2))')
        try:
            c.execute(
                f'INSERT INTO "{table}" VALUES ({fmt}), ({fmt}), ({fmt})',
                (Decimal("1.005"), Decimal("1.2345"), Decimal("7")),
            )
            assert c.execute(f'SELECT a FROM "{table}" ORDER BY a').fetchall() == [
                (Decimal("1.01"),),
                (Decimal("1.23"),),
                (Decimal("7.00"),),
            ]
            for value, count in (
                (Decimal("1.005"), 0),
                (Decimal("1.010"), 1),
            ):
                assert c.execute(
                    f'SELECT count(*) FROM "{table}" WHERE a = {fmt}', (value,)
                ).fetchone() == (count,), value
            assert c.execute(
                f'SELECT count(*) FROM "{table}" WHERE a < {fmt}',
                (Decimal("1.0100001"),),
            ).fetchone() == (1,)
            for value in (Decimal("1E+40"), Decimal("99999999.995")):
                with pytest.raises(psycopg.errors.NumericValueOutOfRange):
                    c.execute(f'INSERT INTO "{table}" VALUES ({fmt})', (value,))
        finally:
            c.execute(f'DROP TABLE IF EXISTS "{table}"')


@pytest.mark.parametrize(
    "query, sqlstate",
    [
        ("SELECT '1e40'::NUMERIC(10, 2)", "22003"),
        ("SELECT '-Infinity'::NUMERIC(10, 2)", "22003"),
        ("SELECT 'abc'::NUMERIC(10, 2)", "22P02"),
        ("SELECT 12345.678::NUMERIC(5, 2)", "22003"),
        ("SELECT 123456::NUMERIC(5, 2)", "22003"),
        ("SELECT 0.99999::NUMERIC(5, 5)::NUMERIC(4, 4)", "22003"),
        ("SELECT 1e40::FLOAT8::NUMERIC(10, 2)", "22003"),
        ("SELECT 'Infinity'::FLOAT8::NUMERIC(10, 2)", "22003"),
    ],
)
def test_numeric_cast_errors_report_postgresql_sqlstates(query, sqlstate):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        with pytest.raises(psycopg.Error) as err:
            c.execute(query)
        assert err.value.sqlstate == sqlstate, query


@pytest.mark.parametrize(
    "query",
    ["SELECT 'NaN'::NUMERIC(10, 2)", "SELECT 'NaN'::FLOAT8::NUMERIC(10, 2)"],
)
def test_numeric_nan_is_refused_as_not_supported(query):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        with pytest.raises(psycopg.errors.FeatureNotSupported):
            c.execute(query)


def test_numeric_text_input_reports_postgresql_sqlstates():
    table = "numeric_text_input"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f'DROP TABLE IF EXISTS "{table}"')
        c.execute(f'CREATE TABLE "{table}" (a NUMERIC(10, 2))')
        try:
            for text, sqlstate in (("1e40", "22003"), ("abc", "22P02")):
                with pytest.raises(psycopg.Error) as err:
                    c.execute(f'INSERT INTO "{table}" VALUES (%t)', (text,))
                assert err.value.sqlstate == sqlstate, text
                with pytest.raises(psycopg.Error) as err:
                    with c.cursor().copy(f'COPY "{table}" FROM STDIN') as copy:
                        copy.write(f"{text}\n")
                assert err.value.sqlstate == sqlstate, text
        finally:
            c.execute(f'DROP TABLE IF EXISTS "{table}"')


@pytest.mark.parametrize("fmt", ["%s", "%b"])
def test_jsonb_parameter(fmt):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        assert c.execute(f"SELECT {fmt}", (Jsonb({"a": [1, "x"]}),)).fetchone() == (
            {"a": [1, "x"]},
        )
        assert c.execute(
            f"SELECT {fmt}", ([Jsonb({"a": 1}), Jsonb([2])],)
        ).fetchone() == ([{"a": 1}, [2]],)


def test_search_over_another_serenedb_server():
    kwargs = conn_kwargs()
    name = f"{schema_name(DRIVER_KEY)}_far"
    with psycopg.connect(**kwargs, autocommit=True) as c:
        c.execute(f'CREATE DATABASE "{name}"')
        try:
            with psycopg.connect(**{**kwargs, "dbname": name}, autocommit=True) as far:
                far.execute("CREATE TABLE books (id BIGINT PRIMARY KEY, title TEXT, price INTEGER)")
                far.execute(
                    "INSERT INTO books VALUES (1, 'Rust is fast', 900), (2, 'Go and Rust', 700), (3, 'Zig', 800)"
                )
            c.execute(
                f'CREATE SERVER "{name}_server" FOREIGN DATA WRAPPER postgres_fdw '
                f"OPTIONS (host '{kwargs['host']}', port '{kwargs['port']}', database '{name}', "
                f"user '{kwargs['user']}')"
            )
            c.execute(f'CREATE SCHEMA "{name}"')
            c.execute(f'CREATE TEXT SEARCH DICTIONARY "{name}".words AS split_text(case := \'lower\')')
            c.execute(f'CREATE VIEW "{name}".books AS SELECT id, title, price FROM "{name}_server".public.books')
            c.execute(f'CREATE INDEX books_idx ON "{name}".books USING inverted(id, title "{name}".words)')
            found = c.execute(
                f"SELECT title, price FROM \"{name}\".books_idx WHERE title @@ ts_phrase('rust') ORDER BY id"
            ).fetchall()
            assert found == [("Rust is fast", 900), ("Go and Rust", 700)]
        finally:
            c.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')
            c.execute(f'DROP SERVER IF EXISTS "{name}_server" CASCADE')
            c.execute(f'DROP DATABASE IF EXISTS "{name}"')


@pytest.mark.parametrize("prepare", [False, True])
@pytest.mark.parametrize(
    "query, params, columns, rows",
    [
        (
            "SELECT id, round(price, %s) AS price FROM value_columns ORDER BY id",
            (1,),
            ["id", "price"],
            [(1, Decimal("1.3")), (2, None)],
        ),
        (
            "SELECT id, strftime(at, %s) AS year FROM value_columns WHERE id = %s",
            ("%Y", 1),
            ["id", "year"],
            [(1, "2024")],
        ),
        (
            "SELECT list_aggregate([1, 2, 3], %s) AS total, id FROM value_columns "
            "ORDER BY id LIMIT %s",
            ("sum", 1),
            ["total", "id"],
            [(6, 1)],
        ),
        (
            "SELECT count(*) AS n, quantile_cont(id, %s::float8) AS middle "
            "FROM value_columns",
            (0.5,),
            ["n", "middle"],
            [(2, 1.5)],
        ),
        (
            "SELECT id FROM value_columns ORDER BY round(price, %s) LIMIT %s",
            (1, 1),
            ["id"],
            [(1,)],
        ),
    ],
)
def test_a_statement_that_reads_a_parameter_keeps_its_columns(
    query, params, columns, rows, prepare
):
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute("DROP TABLE IF EXISTS value_columns")
        c.execute(
            "CREATE TABLE value_columns (id INT, price NUMERIC(10, 3), at TIMESTAMP)"
        )
        try:
            c.execute(
                "INSERT INTO value_columns VALUES "
                "(1, 1.255, '2024-05-06 07:08:09'), (2, NULL, NULL)"
            )
            for _ in range(2):
                cur = c.execute(query, params, prepare=prepare)
                assert [d.name for d in cur.description] == columns
                assert cur.fetchall() == rows
        finally:
            c.execute("DROP TABLE value_columns")


def test_a_file_named_by_a_parameter_keeps_its_columns(tmp_path):
    path = tmp_path / "goods.csv"
    path.write_text("sku,amount\na1,3\nb2,5\n")
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        cur = c.execute("SELECT * FROM read_csv(%s) ORDER BY sku", (str(path),))
        assert [d.name for d in cur.description] == ["sku", "amount"]
        assert cur.fetchall() == [("a1", 3), ("b2", 5)]


def test_a_statement_that_refuses_a_parameter_value_can_run_again():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        query = "SELECT 1 AS one, list_aggregate([1, 2], %s) AS total"
        with pytest.raises(psycopg.errors.UndefinedFunction):
            c.execute(query, ("no_such_aggregate",), prepare=True)
        assert c.execute(query, ("max",), prepare=True).fetchall() == [(1, 2)]


def test_a_result_has_the_type_its_parameters_give_it():
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        query = "SELECT strptime(%s, %s) AS at"
        for text, form, value in [
            ("2024-01-02", "%Y-%m-%d", datetime(2024, 1, 2)),
            (
                "2024-01-02 +02",
                "%Y-%m-%d %z",
                datetime(2024, 1, 1, 22, tzinfo=timezone.utc),
            ),
        ]:
            assert c.execute(query, (text, form), prepare=True).fetchone() == (value,)


def test_call_with_parameters_for_out_arguments():
    name = f"{schema_name(DRIVER_KEY)}_out"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f"DROP PROCEDURE IF EXISTS {name}")
        c.execute(
            f"CREATE PROCEDURE {name}(a int, OUT b int, INOUT c text) "
            "LANGUAGE sql AS 'SELECT a + 1, c || ''!'''"
        )
        try:
            for unused in (None, 7):
                assert c.execute(f"CALL {name}(%s, %s, %s)", (1, unused, "x")).fetchone() == (2, "x!")
        finally:
            c.execute(f"DROP PROCEDURE {name}")


def test_an_own_parameter_returns_to_the_option_of_the_connection():
    def color(c):
        return c.execute("SELECT current_setting('my.color')").fetchone()[0]

    with psycopg.connect(**conn_kwargs(), options="-c my.color=red", autocommit=True) as c:
        c.execute("SET my.color = 'blue'")
        with c.transaction(force_rollback=True):
            c.execute("RESET my.color")
            assert color(c) == "red"
        assert color(c) == "blue"
        c.execute("RESET my.color")
        assert color(c) == "red"
        c.execute("SET my.color = 'red'")
        with c.transaction(force_rollback=True):
            c.execute("RESET my.color")
            c.execute("SET LOCAL my.color = 'green'")
        assert color(c) == "red"


def test_reset_all_returns_to_the_options_of_the_connection():
    def zone(c):
        return c.execute("SHOW TimeZone").fetchone()[0]

    with psycopg.connect(**conn_kwargs(), options="-c TimeZone=UTC", autocommit=True) as c:
        c.execute("SET TimeZone = 'Asia/Tokyo'")
        with c.transaction():
            c.execute("SET LOCAL TimeZone TO DEFAULT")
            assert zone(c) == "UTC"
            c.execute("RESET ALL")
        assert zone(c) == "Asia/Tokyo"
        with c.transaction():
            c.execute("SET LOCAL TimeZone = 'UTC'")
            c.execute("RESET ALL")
        assert zone(c) == "UTC"
        c.execute("SET TimeZone = 'Asia/Tokyo'")
        c.execute("RESET ALL")
        assert zone(c) == "UTC"
