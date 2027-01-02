"""asyncpg driver tests against SereneDB.

asyncpg always uses extended protocol with binary params for known types
and text for unknown ones. Round-trip same as psycopg3 but driven through
asyncio.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal

import asyncpg
import pytest
import pytest_asyncio
from spec_loader import (
    TypeSpec,
    cases_for_driver,
    conn_kwargs,
    schema_name,
)

DRIVER_KEY = "python_asyncpg"


# Function-scoped fixture: every test gets its own connection. Slower than
# session-scope but avoids pytest-asyncio's "Future attached to different
# loop" trap when the session fixture's loop differs from the per-test loop.
#
# We deliberately do NOT drop the schema on teardown: serened sometimes
# wedges on DROP SCHEMA CASCADE after binary-array tests (suspected pending-
# op cleanup race). The schema name is per-run-id and the data dir is
# throwaway, so leaking the schema for the run is harmless.
@pytest_asyncio.fixture
async def conn():
    kw = conn_kwargs()
    c = await asyncpg.connect(
        host=kw["host"], port=kw["port"],
        database=kw["dbname"], user=kw["user"],
    )
    schema = schema_name(DRIVER_KEY)
    await c.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
    await c.execute(f'SET search_path TO "{schema}", public, pg_catalog')
    yield c
    # Use terminate(), not close(): close() awaits a Terminate-ack from the
    # server which intermittently hangs the per-test fixture under load
    # (asyncpg sits on epoll waiting for a reply that never comes). For
    # test cleanup we just want the FD released; terminate() does that
    # without the round-trip.
    c.terminate()


@pytest.mark.asyncio
async def test_a_startup_role_needs_the_right_to_set_it():
    kw = conn_kwargs()
    admin = await asyncpg.connect(
        host=kw["host"], port=kw["port"],
        database=kw["dbname"], user=kw["user"],
    )
    try:
        await admin.execute("CREATE ROLE asp_vedernikoff LOGIN PASSWORD 'asp_pw'")
        try:
            with pytest.raises(asyncpg.InsufficientPrivilegeError,
                               match='permission denied to set role "postgres"'):
                await asyncpg.connect(
                    host=kw["host"], port=kw["port"], database=kw["dbname"],
                    user="asp_vedernikoff", password="asp_pw",
                    server_settings={"role": "postgres"},
                )
        finally:
            await admin.execute("DROP ROLE asp_vedernikoff")
    finally:
        admin.terminate()


@pytest.mark.asyncio
async def test_smoke_select_one(conn):
    v = await conn.fetchval("SELECT 1")
    assert v == 1


@pytest.mark.asyncio
async def test_smoke_server_version(conn):
    v = await conn.fetchval("SHOW server_version")
    assert isinstance(v, str) and v


CASES = list(cases_for_driver(DRIVER_KEY))


def _id(case):
    ts, p, idx, _ = case
    return f"{ts.oid}-{ts.name}-{p}-{idx}"


async def _server_text(conn, ts: TypeSpec, sample):
    if sample is None:
        return None
    lit = sample.replace("'", "''")
    return await conn.fetchval(f"SELECT ('{lit}'::{ts.pg_typname})::text")


@pytest.mark.asyncio
@pytest.mark.parametrize("case", CASES, ids=_id)
async def test_roundtrip(conn, case):
    ts, proto, _idx, sample = case
    expected = await _server_text(conn, ts, sample)

    if proto in ("simple", "extended-noparam"):
        if sample is None:
            sql = f"SELECT NULL::{ts.pg_typname}::text"
        else:
            lit = sample.replace("'", "''")
            sql = f"SELECT '{lit}'::{ts.pg_typname}::text"
        actual = await conn.fetchval(sql)
        assert actual == expected
        return

    # asyncpg insists on the Python type matching the PG OID, so we coerce
    # the sample string to a native value per type. Mirrors what a real
    # asyncpg user does and is the only protocol-meaningful path.
    bind = _coerce_for_asyncpg(ts.pg_typname, sample)
    sql = f"SELECT ({ts.cast_sql})::text"
    actual = await conn.fetchval(sql, bind)
    assert actual == expected


def _coerce_for_asyncpg(pg_typname: str, sample):
    """Convert a sample string to the Python value asyncpg's strict
    binder expects for a given PG type. Returns the sample unchanged
    when the type accepts plain strings (text/varchar/json)."""
    if sample is None:
        return None
    s = str(sample)
    import datetime as _dt
    import decimal
    import uuid as _uuid
    if pg_typname == "bool":
        return s in ("t", "true", "TRUE", "1")
    if pg_typname in ("int2", "int4", "int8", "oid"):
        return int(s)
    if pg_typname in ("float4", "float8"):
        if s in ("Infinity", "inf"):
            return float("inf")
        if s in ("-Infinity", "-inf"):
            return float("-inf")
        if s == "NaN":
            return float("nan")
        return float(s)
    if pg_typname == "numeric":
        if s == "NaN":
            return decimal.Decimal("NaN")
        return decimal.Decimal(s)
    if pg_typname == "uuid":
        return _uuid.UUID(s)
    if pg_typname == "date":
        # asyncpg encodes Python date.MAXYEAR / MINYEAR as PG +/-infinity
        # sentinels (DATEVAL_NOEND / DATEVAL_NOBEGIN). Map our matrix
        # samples back to those Python values for the bind path.
        if s == "infinity":
            return _dt.date(_dt.MAXYEAR, 12, 31)
        if s == "-infinity":
            return _dt.date(_dt.MINYEAR, 1, 1)
        return _dt.date.fromisoformat(s)
    if pg_typname == "time":
        return _dt.time.fromisoformat(s)
    if pg_typname == "timetz":
        # Python's time.fromisoformat handles "HH:MM:SS+HH" / "HH:MM:SS+HH:MM"
        # and produces a tzinfo-bearing time. asyncpg's timetz binder
        # requires that.
        return _dt.time.fromisoformat(s)
    if pg_typname == "timestamp":
        return _dt.datetime.fromisoformat(s.replace(" ", "T"))
    if pg_typname == "timestamptz":
        return _dt.datetime.fromisoformat(s.replace(" ", "T"))
    if pg_typname == "interval":
        # asyncpg accepts datetime.timedelta but not all PG intervals fit
        # (no months/years in timedelta). Skip the year/month-bearing
        # samples by raising; the test will mark that case as a bind
        # error which we intentionally surface in the matrix.
        if any(unit in s for unit in ("year", "mon")):
            raise ValueError(f"interval with year/mon not bindable: {s}")
        return s
    if pg_typname == "bytea":
        if s.startswith("\\x"):
            return bytes.fromhex(s[2:])
        return s.encode("utf-8")
    if pg_typname == "pg_lsn":
        high, low = s.split("/")
        return (int(high, 16) << 32) | int(low, 16)
    if pg_typname == "tid":
        block, offset = s.strip("()").split(",")
        return (int(block), int(offset))
    if pg_typname == "oidvector":
        return [int(oid) for oid in s.split()]
    return s


@pytest.mark.asyncio
async def test_fixed_size_array_parameters(conn):
    assert await conn.fetchval("SELECT $1::FLOAT[3]", [1.0, 2.0, 3.0]) == [
        1.0,
        2.0,
        3.0,
    ]
    assert await conn.fetchval("SELECT $1::INTEGER[2]", [4, None]) == [4, None]
    assert await conn.fetchval(
        "SELECT $1::FLOAT[3] <-> [0, 0, 0]::FLOAT[3]", [3.0, 4.0, 0.0]
    ) == pytest.approx(5.0)


@pytest.mark.asyncio
async def test_other_statements_run_while_a_cursor_is_open(conn):
    await conn.execute("CREATE TABLE cursor_log(i INTEGER)")
    try:
        async with conn.transaction():
            read = []
            async for record in conn.cursor(
                    "SELECT i::int4 AS i FROM generate_series(1, 5000) g(i)", prefetch=700):
                read.append(record["i"])
                if record["i"] % 1000 == 0:
                    await conn.execute("INSERT INTO cursor_log VALUES ($1)", record["i"])
                    first = await conn.fetchrow("SELECT i FROM cursor_log ORDER BY i")
                    assert first["i"] == 1000
        assert read == list(range(1, 5001))
        assert await conn.fetchval("SELECT count(*) FROM cursor_log") == 5
    finally:
        await conn.execute("DROP TABLE cursor_log")


@pytest.mark.asyncio
async def test_a_cursor_skips_rows(conn):
    async with conn.transaction():
        cursor = await conn.cursor("SELECT i::int4 AS i FROM generate_series(1, $1) g(i)", 20)
        assert await cursor.forward(5) == 5
        assert [record["i"] for record in await cursor.fetch(3)] == [6, 7, 8]
        assert await cursor.forward(2) == 2
        assert (await cursor.fetchrow())["i"] == 11
        assert await cursor.forward(100) == 9
        assert await cursor.fetch(1) == []


@pytest.mark.asyncio
async def test_fixed_size_array_parameter_of_the_wrong_length(conn):
    with pytest.raises(asyncpg.exceptions.InvalidBinaryRepresentationError):
        await conn.fetchval("SELECT $1::FLOAT[3]", [1.0, 2.0])


@pytest.mark.asyncio
async def test_a_statement_that_reads_a_parameter_keeps_its_columns(conn):
    await conn.execute(
        "CREATE TEMP TABLE value_columns (id INT, price NUMERIC(10, 3), at TIMESTAMP)"
    )
    await conn.execute(
        "INSERT INTO value_columns VALUES (1, 1.255, '2024-05-06 07:08:09'), (2, NULL, NULL)"
    )
    statement = await conn.prepare(
        "SELECT id, round(price, $1) AS price, strftime(at, $2) AS year "
        "FROM value_columns WHERE id = $3"
    )
    assert [(a.name, a.type.name) for a in statement.get_attributes()] == [
        ("id", "int4"),
        ("price", "numeric"),
        ("year", "text"),
    ]
    assert [t.name for t in statement.get_parameters()] == ["int4", "text", "int4"]
    assert [tuple(r) for r in await statement.fetch(1, "%Y", 1)] == [
        (1, Decimal("1.3"), "2024")
    ]
    assert [tuple(r) for r in await statement.fetch(2, "%m", 1)] == [
        (1, Decimal("1.26"), "05")
    ]
    assert [
        tuple(r)
        for r in await conn.fetch(
            "SELECT count(*) AS n, quantile_cont(id, $1::FLOAT8) AS middle FROM value_columns",
            0.5,
        )
    ] == [(2, 1.5)]
    assert [
        tuple(r)
        for r in await conn.fetch(
            "SELECT price * $1 AS product, round($1::NUMERIC, 2) AS rounded "
            "FROM value_columns WHERE id = 1",
            None,
        )
    ] == [(None, None)]


@pytest.mark.asyncio
async def test_a_result_whose_type_depends_on_a_value_is_read_as_text(conn):
    await conn.execute("SET TimeZone TO 'UTC'")
    statement = await conn.prepare("SELECT 7 AS id, strptime($1, $2) AS at")
    assert [(a.name, a.type.name) for a in statement.get_attributes()] == [
        ("id", "int4"),
        ("at", "unknown"),
    ]
    assert tuple(await statement.fetchrow("2024-01-02", "%Y-%m-%d")) == (
        7,
        "2024-01-02 00:00:00",
    )
    assert tuple(await statement.fetchrow("2024-01-02 +02", "%Y-%m-%d %z")) == (
        7,
        "2024-01-01 22:00:00+00",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, columns",
    [
        ("COPY ({}) TO '{}' (FORMAT parquet)", 0),
        ("INSERT INTO read_ids {}", 0),
        ("INSERT INTO read_ids {} RETURNING id", 1),
        ("CREATE TABLE read_copy AS {}", 0),
        ("DELETE FROM read_ids USING ({}) r WHERE r.id = read_ids.id", 0),
        ("UPDATE read_ids SET id = r.id FROM ({}) r WHERE r.id = read_ids.id", 0),
    ],
    ids=["copy", "insert", "returning", "create", "delete", "update"],
)
async def test_a_change_that_waits_for_a_value_says_whether_it_returns_rows(
    conn, tmp_path, change, columns
):
    source = tmp_path / "in.parquet"
    await conn.execute("CREATE TEMP TABLE read_ids (id INT8)")
    await conn.execute(
        f"COPY (SELECT i::INT8 AS id FROM range(3) t(i)) TO '{source}' (FORMAT parquet)"
    )

    def sql(prefix, file):
        query = f"SELECT id FROM read_parquet({file})"
        return prefix + change.format(query, tmp_path / "out.parquet")

    plan = [tuple(r) for r in await conn.fetch(sql("EXPLAIN ", f"'{source}'"))]
    statement = await conn.prepare(sql("EXPLAIN ", "$1"))
    assert len(statement.get_attributes()) == 1
    assert [tuple(r) for r in await statement.fetch(str(source))] == plan

    transaction = conn.transaction()
    await transaction.start()
    statement = await conn.prepare(sql("EXPLAIN ANALYZE ", "$1"))
    assert len(statement.get_attributes()) == 1
    assert await statement.fetch(str(source))
    await transaction.rollback()

    transaction = conn.transaction()
    await transaction.start()
    statement = await conn.prepare(sql("", "$1"))
    assert len(statement.get_attributes()) == columns
    assert len(await statement.fetch(str(source))) == 3 * columns
    await transaction.rollback()
