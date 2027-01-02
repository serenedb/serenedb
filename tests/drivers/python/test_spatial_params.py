"""Shapes as parameters: the SRID in their text or bytes counts as that of a
constant does, and a prepared statement is planned once for each SRID."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import asyncpg
import psycopg
import pytest
from spec_loader import conn_kwargs

POINT_3857 = "0101000020110F0000000000000000F03F0000000000000040"
POINT_4326 = "0101000020E6100000000000000000F03F0000000000000040"


@pytest.fixture()
def conn() -> Iterator[psycopg.Connection]:
    schema = f"spatial_params_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as c:
        c.execute(f"CREATE SCHEMA {schema}")
        c.execute(f"SET search_path = {schema}")
        c.execute("CREATE TABLE places (id int, g geometry(Point, 4326))")
        c.execute("CREATE TABLE shapes (id int, g geometry, h geometry)")
        yield c
        c.execute(f"DROP SCHEMA {schema} CASCADE")


def _run(conn: psycopg.Connection, sql: str, *args) -> list[tuple]:
    cursor = conn.execute(sql, args, prepare=True)
    return cursor.fetchall() if cursor.description else []


def _plans(conn: psycopg.Connection, marker: str) -> tuple[int, int]:
    return conn.execute(
        "SELECT generic_plans, custom_plans FROM pg_prepared_statements "
        "WHERE statement LIKE %s AND statement NOT LIKE '%%generic_plans%%'",
        (f"%{marker}%",)).fetchone()


def _parameter_types(conn: psycopg.Connection, sql: str) -> list[str]:
    conn.pgconn.prepare(b"described", sql.encode())
    described = conn.pgconn.describe_prepared(b"described")
    oids = [described.param_type(i) for i in range(described.nparams)]
    conn.pgconn.send_close_prepared(b"described")
    while conn.pgconn.get_result():
        pass
    return [conn.execute("SELECT format_type(%s, NULL)", (oid,)).fetchone()[0]
            for oid in oids]


@pytest.mark.parametrize("shape, srid", [
    ("SRID=3857;POINT(1 2)", 3857),
    ("SRID=4326;POINT(1 2)", 4326),
    ("POINT(1 2)", 0),
    (POINT_3857, 3857),
    ('{"type":"Point","coordinates":[1,2],'
     '"crs":{"type":"name","properties":{"name":"EPSG:3857"}}}', 3857),
])
def test_srid_of_a_parameter(conn, shape, srid):
    ewkt = "POINT(1 2)" if srid == 0 else f"SRID={srid};POINT(1 2)"
    for sql in ("SELECT ST_SRID(%s::geometry), ST_AsEWKT(%s::geometry)",
                "SELECT ST_SRID(%s), ST_AsEWKT(%s)"):
        for _ in range(2):
            assert _run(conn, sql, shape, shape) == [(srid, ewkt)]


def test_bytes_say_what_they_are(conn):
    shape = bytes.fromhex(POINT_3857)
    assert _run(conn, "SELECT ST_AsEWKT(%s::geometry)", shape) == [
        ("SRID=3857;POINT(1 2)",)]
    with pytest.raises(psycopg.errors.AmbiguousFunction):
        _run(conn, "SELECT ST_AsEWKT(%s)", shape)


def test_transform_of_a_parameter(conn):
    sql = "SELECT ST_AsEWKT(ST_Transform(%s::geometry, 4326), 3)"
    assert _run(conn, sql, "SRID=3857;POINT(100000 200000)") == [
        ("SRID=4326;POINT(0.898 1.796)",)]
    assert _run(conn, sql, "SRID=25833;POINT(400000 5800000)") == [
        ("SRID=4326;POINT(13.532 52.341)",)]
    assert _run(conn, sql, None) == [(None,)]
    with pytest.raises(psycopg.Error) as info:
        _run(conn, sql, "POINT(1 2)")
    assert info.value.diag.message_primary == (
        "ST_Transform needs to know the coordinate system of its input")


def test_a_statement_is_planned_once_for_an_srid(conn):
    sql = "SELECT ST_AsEWKT(%s::geometry) AS planned_once"
    for x in range(4):
        assert _run(conn, sql, f"SRID=3857;POINT({x} 0)") == [
            (f"SRID=3857;POINT({x} 0)",)]
    for x in range(3):
        assert _run(conn, sql, f"POINT({x} 0)") == [(f"POINT({x} 0)",)]
    assert _plans(conn, "planned_once") == (6, 1)


def test_nulls_among_shapes_keep_the_plan(conn):
    sql = "INSERT INTO shapes VALUES (%s, %s, %s) /* nulls */"
    a, b = "SRID=4326;POINT(1 1)", "SRID=4326;POINT(2 2)"
    for shapes in ((a, b), (a, None), (None, b), (a, b), (None, None)):
        _run(conn, sql, 1, *shapes)
    assert _run(conn, "SELECT count(*), count(g), count(h) FROM shapes") == [
        (5, 3, 3)]
    assert _plans(conn, "/* nulls */") == (4, 1)


def test_a_column_refuses_other_shapes(conn):
    sql = "INSERT INTO places VALUES (%s, %s)"
    for shape in ("SRID=4326;POINT(1 2)", POINT_4326, "POINT(1 2)", None):
        _run(conn, sql, 1, shape)
    for shape, message in (
            ("SRID=3857;POINT(1 2)",
             "Geometry SRID (3857) does not match column SRID (4326)"),
            (POINT_3857,
             "Geometry SRID (3857) does not match column SRID (4326)"),
            ("LINESTRING(1 2, 3 4)",
             "Geometry type (LineString) does not match column type (Point)"),
            ("POINT Z (1 2 3)",
             "Geometry has Z dimension but column does not")):
        with pytest.raises(psycopg.errors.InvalidParameterValue) as info:
            _run(conn, sql, 2, shape)
        assert info.value.diag.message_primary == message
    with pytest.raises(psycopg.errors.InvalidTextRepresentation) as info:
        _run(conn, sql, 2, "POINT(1")
    assert info.value.diag.message_primary == (
        "Failed to parse geometry: Expected number at offset 7")
    assert _run(conn, "SELECT count(*), count(g) FROM places") == [(4, 3)]


@pytest.mark.parametrize("cast, written", [
    ("geometry[]", lambda shapes: "{" + ":".join(shapes) + "}"),
    ("text[]::geometry[]", list),
])
def test_shapes_in_an_array(conn, cast, written):
    sql = f"INSERT INTO places SELECT * FROM unnest(%s::int[], %s::{cast})"
    _run(conn, sql, [1, 2], written([POINT_4326, "SRID=4326;POINT(3 4)"]))
    _run(conn, sql, [3], written(["POINT(5 6)"]))
    with pytest.raises(psycopg.errors.InvalidParameterValue) as info:
        _run(conn, sql, [4], written([POINT_3857]))
    assert info.value.diag.message_primary == (
        "Geometry SRID (3857) does not match column SRID (4326)")
    with pytest.raises(psycopg.errors.InvalidParameterValue) as info:
        _run(conn, f"SELECT %s::{cast}", written([POINT_3857, POINT_4326]))
    assert info.value.diag.message_primary == (
        "The shapes of an array share one coordinate system, but these have "
        "the SRIDs 3857 and 4326")
    assert _run(conn, "SELECT id, ST_AsEWKT(g) FROM places ORDER BY id") == [
        (1, "SRID=4326;POINT(1 2)"), (2, "SRID=4326;POINT(3 4)"),
        (3, "SRID=4326;POINT(5 6)")]


@pytest.mark.parametrize("call, types", [
    ("ST_DWithin(g, $1, $2)", ["geometry", "double precision"]),
    ("ST_DWithin(g::geography, $1, $2)", ["geography", "double precision"]),
    ("ST_AsGeoJSON(g, $1)", ["integer"]),
    ("ST_Union(g, $1)", ["geometry"]),
    ("ST_Intersects(g, $1)", ["geometry"]),
    ("g && $1", ["geometry"]),
    ("ST_AsMVTGeom(g, $1)", ["box2d"]),
    ("ST_Buffer(g, $1)", ["double precision"]),
])
def test_types_of_parameters(conn, call, types):
    assert _parameter_types(conn, f"SELECT {call} FROM places") == types


@pytest.mark.asyncio
async def test_asyncpg_sends_shapes_as_text():
    kwargs = conn_kwargs()
    conn = await asyncpg.connect(
        host=kwargs["host"], port=kwargs["port"], user=kwargs["user"],
        database=kwargs["dbname"])
    try:
        for name in ("geometry", "geography"):
            await conn.set_type_codec(name, schema="pg_catalog", encoder=str,
                                      decoder=str, format="text")
        await conn.execute(
            "CREATE TEMP TABLE spatial_places (id int, g geometry)")
        await conn.executemany(
            "INSERT INTO spatial_places VALUES ($1, $2)",
            [(1, "SRID=4326;POINT(1 2)"), (2, "POINT(3 4)"), (3, None)])
        near = await conn.fetchval(
            "SELECT count(*) FROM spatial_places WHERE ST_DWithin(g, $1, $2)",
            "POINT(1 2)", 0.5)
        assert near == 1
        assert await conn.fetchval(
            "SELECT ST_SRID($1::geography)", "SRID=4269;POINT(1 2)") == 4269
        assert await conn.fetchval(
            "SELECT $1::geometry", "SRID=3857;POINT(1 2)") == POINT_3857
    finally:
        await conn.close()
