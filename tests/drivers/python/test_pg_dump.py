"""pg_dump writes a database, and what it wrote makes the same database again."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import psycopg
import pytest
from serened import Serened  # type: ignore[import-untyped]

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)
PG_DUMP = os.environ.get("SDB_DRV_PG_DUMP") or shutil.which("pg_dump")

pytestmark = pytest.mark.skipif(
    not os.access(SERENED_BIN, os.X_OK),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)

SCHEMA = """
CREATE SCHEMA shop;
CREATE TYPE shop.mood AS ENUM ('sad', 'it''s ok');
CREATE TYPE shop.point3 AS (x INTEGER, y NUMERIC(6, 2));
CREATE DOMAIN shop.positive AS INTEGER CHECK (VALUE > 0);
CREATE SEQUENCE shop.numbers START WITH 5 INCREMENT BY 2;
CREATE TABLE shop.customers (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL DEFAULT 'nobody',
    mood shop.mood,
    age shop.positive,
    place shop.point3,
    tags TEXT[],
    since TIMESTAMPTZ,
    twice INTEGER GENERATED ALWAYS AS (id * 2) STORED,
    UNIQUE (name),
    CONSTRAINT young CHECK (age < 150)
);
CREATE TABLE shop."Order Lines" (
    id INTEGER DEFAULT nextval('shop.numbers'),
    customer INTEGER REFERENCES shop.customers(id),
    price NUMERIC(10, 2),
    note TEXT
);
CREATE INDEX lines_note ON shop."Order Lines" USING inverted (note);
CREATE VIEW shop.totals AS
    SELECT c.name, sum(l.price) AS total FROM shop.customers c JOIN shop."Order Lines" l ON l.customer = c.id GROUP BY c.name;
CREATE FUNCTION shop.discount(price NUMERIC, percent INTEGER DEFAULT 10) RETURNS NUMERIC(10, 2)
    LANGUAGE sql AS 'SELECT price * (100 - percent) / 100';
COMMENT ON TABLE shop.customers IS 'who buys';
COMMENT ON COLUMN shop.customers.since IS 'the first order''s time';
CREATE ROLE dump_reader;
GRANT USAGE ON SCHEMA shop TO dump_reader;
GRANT SELECT ON shop.customers TO dump_reader;
GRANT SELECT (id) ON shop."Order Lines" TO dump_reader;
INSERT INTO shop.customers (id, name, mood, age, place, tags, since) VALUES
    (1, 'Ann', 'it''s ok', 30, ROW(1, 2.5), ARRAY['a', 'b c', NULL], '2026-01-02 03:04:05+00'),
    (2, E'Tab\t and \\ backslash', NULL, NULL, NULL, NULL, NULL);
INSERT INTO shop."Order Lines" (customer, price, note) VALUES (1, 10.50, 'red shoes'), (1, 2.25, ''), (2, NULL, NULL);
"""


@pytest.fixture
def server(tmp_path: Path):
    server = Serened(SERENED_BIN, datadir_root=str(tmp_path), log_path=str(tmp_path / "serened.log"))
    server.start()
    yield server
    server.stop()


def connect(server: Serened, database: str) -> psycopg.Connection:
    return psycopg.connect(server.dsn(), dbname=database, autocommit=True)


def run(server: Serened, *command: str, **options) -> subprocess.CompletedProcess:
    environment = os.environ | {"PGHOST": "127.0.0.1", "PGPORT": str(server.port), "PGUSER": "postgres"}
    result = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=120, **options)
    assert result.returncode == 0, result.stderr
    return result


def dump(server: Serened, database: str, *options: str) -> str:
    assert PG_DUMP, "pg_dump not found: set SDB_DRV_PG_DUMP or put it on PATH"
    text = run(server, PG_DUMP, *options, database).stdout
    return re.sub(r"^\\(un)?restrict .*$", "", text, flags=re.MULTILINE)


def restore(server: Serened, database: str, text: str) -> None:
    with connect(server, "postgres") as connection:
        connection.execute(f"CREATE DATABASE {database}")
    ours = re.sub(r"^(CREATE|ALTER) FOREIGN DATA WRAPPER .*;$", "", text, flags=re.MULTILINE)
    run(server, "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", database, input=ours)


def test_a_restored_database_gives_the_same_dump(server):
    with connect(server, "postgres") as connection:
        connection.execute(SCHEMA)
    written = dump(server, "postgres")
    assert "CREATE TYPE shop._mood" not in written
    assert "pg_catalog.pg_subscription" not in written
    assert "CREATE ACCESS METHOD" not in written
    restore(server, "copy", written)
    assert dump(server, "copy") == written
    query = ("SELECT name, mood::text, age, place::text, tags, since, twice FROM shop.customers ORDER BY id",
             "SELECT * FROM shop.\"Order Lines\" ORDER BY id", "SELECT * FROM shop.totals ORDER BY name",
             "SELECT note FROM shop.lines_note WHERE note @@ 'shoes'", "SELECT shop.discount(50)",
             "SELECT nextval('shop.numbers')")
    with connect(server, "postgres") as one, connect(server, "copy") as other:
        for statement in query:
            assert one.execute(statement).fetchall() == other.execute(statement).fetchall()


def test_a_dump_keeps_to_its_snapshot(server):
    with connect(server, "postgres") as connection:
        connection.execute("CREATE TABLE kept (i INTEGER)")
        connection.execute("INSERT INTO kept SELECT * FROM generate_series(1, 1000)")
    with connect(server, "postgres") as reader, connect(server, "postgres") as writer:
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        reader.execute("LOCK TABLE kept IN ACCESS SHARE MODE")
        writer.execute("DROP TABLE kept")
        assert reader.execute("SELECT count(*), sum(i) FROM kept").fetchone() == (1000, 500500)
        reader.execute("COMMIT")
        with pytest.raises(psycopg.errors.UndefinedTable):
            reader.execute("SELECT * FROM kept")
