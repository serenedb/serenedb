"""Statements over a table larger than the server's memory.

On a small machine every kind of statement over such a table either works or
fails with out_of_memory. The server never outgrows the machine, keeps
answering, and no refused statement changes a row.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from hashlib import md5
from pathlib import Path

import psycopg
import pytest
from small_machine import SANITIZED, SERENED_BIN, SmallMachine

MEGABYTES = 1024
ROWS = 3_000_000
GROUPS = 1000

LOADED = (ROWS, sum(range(ROWS)), 0, 0)
UPDATED = (*LOADED[:2], ROWS // 3, 0)
DELETED = (ROWS - ROWS // 3, LOADED[1] - sum(range(1, ROWS, 3)), ROWS // 3, 0)

WORKS = [
    ("CREATE TABLE sorted AS FROM big ORDER BY body", LOADED),
    ("SELECT count(*) FROM (SELECT body FROM big GROUP BY body)", LOADED),
    ("SELECT count(DISTINCT body) FROM big", LOADED),
    ("SELECT count(*) FROM big l JOIN big r ON l.body = r.body", LOADED),
    ("SELECT max(n) FROM (SELECT row_number() OVER "
     "(PARTITION BY g ORDER BY body) AS n FROM big)", LOADED),
    ("COPY big TO '{files}/big.parquet' (FORMAT parquet)", LOADED),
    ("CREATE INDEX second_idx ON big USING inverted (g)", LOADED),
    ("ALTER TABLE big ADD COLUMN extra TEXT DEFAULT 'more'", LOADED),
    ("ALTER TABLE big ALTER COLUMN g TYPE TEXT", LOADED),
    ("UPDATE big SET body = body || ' new' WHERE id % 3 = 0", UPDATED),
    ("DELETE FROM big WHERE id % 3 = 1", DELETED),
    ("VACUUM (COMPACT_TABLE) big", DELETED),
]
REFUSED = [
    "SELECT length(string_agg(repeat(body, 8), ',')) FROM big",
    "SELECT len(list(repeat(body, 8))) FROM big",
    "SELECT len(list(repeat(body, 8) ORDER BY id)) FROM big",
    "SELECT quantile_disc(repeat(body, 8), 0.5) FROM big",
    "SELECT len(range_agg(int8range(id * 8 + n * 2, id * 8 + n * 2 + 1))) "
    "FROM big, range(4) r(n)",
    "SELECT cardinality(histogram(body || n)) FROM big, range(4) r(n)",
    "INSERT INTO big SELECT -1, 0, string_agg(repeat(body, 8), ',') FROM big",
]

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


@pytest.fixture
def server(tmp_path: Path) -> Iterator[SmallMachine]:
    with SmallMachine(tmp_path, MEGABYTES, threads=4) as machine:
        machine.start()
        with machine.connect() as conn:
            conn.execute("CREATE TABLE big (id BIGINT, g BIGINT, body TEXT)")
            conn.execute("CREATE INDEX big_idx ON big USING inverted (body)")
            conn.execute(
                f"INSERT INTO big SELECT i, i % {GROUPS}, md5(i::TEXT) || ' ' "
                f"|| md5((i * 7)::TEXT) FROM range({ROWS}) r(i)")
        yield machine


def _rows(conn: psycopg.Connection) -> tuple[int, ...]:
    return conn.execute(
        "SELECT count(*), sum(id), count(*) FILTER (WHERE body LIKE '% new'), "
        "count(*) FILTER (WHERE NOT starts_with(body, md5(id::TEXT))) "
        "FROM big").fetchone()


def _found(conn: psycopg.Connection, i: int, suffix: str) -> list[int]:
    body = " ".join(md5(str(n).encode()).hexdigest() for n in (i, i * 7))
    return [row[0] for row in conn.execute(
        "SELECT id FROM big_idx WHERE body = %s", (body + suffix,))]


def test_statements_that_spill(server: SmallMachine, tmp_path: Path) -> None:
    with server.connect() as conn:
        for statement, rows in WORKS:
            peak = server.peak_while(
                lambda: conn.execute(statement.format(files=tmp_path)))
            assert SANITIZED or peak < server.memory, statement
            assert _rows(conn) == rows, statement
        assert _found(conn, 12, " new") == [12]
        assert _found(conn, 12, "") == []
        assert _found(conn, 13, "") == []
        assert _found(conn, 14, "") == [14]


def test_statements_that_need_more_than_the_machine_has(
        server: SmallMachine) -> None:
    with server.connect() as conn:
        for statement in REFUSED:

            def refused() -> None:
                with pytest.raises(psycopg.errors.OutOfMemory):
                    conn.execute(statement)

            peak = server.peak_while(refused)
            assert SANITIZED or peak < server.memory, statement
            server.use_most_memory()
            assert _rows(conn) == LOADED, statement
        conn.execute("INSERT INTO big VALUES (-1, 0, 'afterwards')")
        conn.execute("DELETE FROM big WHERE id = -1")
        assert _rows(conn) == LOADED
        assert _found(conn, 12, "") == [12]
