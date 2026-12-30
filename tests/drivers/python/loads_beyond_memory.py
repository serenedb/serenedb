"""Loads of more rows than fit in the server's memory.

A server on a small machine loads a dataset from an object store: the load
succeeds whatever its size, the server never outgrows the machine, and what
can't fit fails with out_of_memory and leaves the server working.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3
from serened import Serened  # type: ignore[import-untyped]
from small_machine import SANITIZED, SERENED_BIN, SmallMachine

FILES_PER_GB = 24
LARGEST_MEGABYTES = 4096
ROWS = 500_000
WORDS = 1000
BODY = ("md5(i::TEXT) || ' ' || md5((i * 7)::TEXT) || ' word' || "
        f"(i % {WORDS})")

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


def _files(megabytes: int) -> int:
    return FILES_PER_GB * megabytes // 1024


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> Iterator[FakeS3]:
    root = tmp_path_factory.mktemp("files")
    with FakeS3() as fake, Serened(
            SERENED_BIN, datadir=str(root / "data"),
            log_path=str(root / "serened.log")) as writer:
        writer.start()
        with psycopg.connect(writer.dsn(), autocommit=True) as conn:
            file = root / "rows.parquet"
            conn.execute(
                f"COPY (SELECT i AS id, {BODY} AS body FROM range({ROWS}) r(i))"
                f" TO '{file}' (FORMAT parquet)")
            rows = file.read_bytes()
            for i in range(_files(LARGEST_MEGABYTES)):
                fake.replace("bucket", f"rows/{i:03}.parquet", rows)
        yield fake


def _create_table(conn: psycopg.Connection, store: FakeS3) -> None:
    conn.execute(
        "CREATE SECRET bucket (TYPE s3, KEY_ID 'key', SECRET 'secret', "
        f"ENDPOINT '{store.endpoint}', URL_STYLE 'path', USE_SSL false)")
    conn.execute("CREATE TEXT SEARCH DICTIONARY words AS "
                 "split_text(case := 'lower') WITH (frequency, position)")
    conn.execute("CREATE TABLE loaded (id BIGINT, body TEXT)")
    conn.execute("CREATE INDEX loaded_idx ON loaded USING inverted (body words)")


def _check_rows(conn: psycopg.Connection, files: int) -> None:
    assert conn.execute("SELECT count(*), sum(id) FROM loaded").fetchone() == (
        files * ROWS, files * ROWS * (ROWS - 1) // 2)


def _check_index(conn: psycopg.Connection, files: int) -> None:
    assert conn.execute(
        "SELECT count(*), sum(id) FROM loaded_idx WHERE body @@ 'word7'"
    ).fetchone() == (files * ROWS // WORDS,
                     files * sum(range(7, ROWS, WORDS)))


def a_load_from_an_object_store(tmp_path: Path, store: FakeS3, megabytes: int,
                                threads: int) -> None:
    files = _files(megabytes)
    listed = ", ".join(f"'s3://bucket/rows/{i:03}.parquet'"
                       for i in range(files))
    with SmallMachine(tmp_path, megabytes, threads) as server:
        server.start()
        with server.connect() as conn:
            _create_table(conn, store)
            peak = server.peak_while(lambda: conn.execute(
                f"INSERT INTO loaded FROM read_parquet([{listed}])"))
            assert SANITIZED or peak < server.memory
            _check_rows(conn, files)
            _check_index(conn, files)

            with pytest.raises(psycopg.errors.OutOfMemory):
                conn.execute("SELECT length(string_agg(repeat(body, 8), ',')) "
                             "FROM loaded")
            _check_rows(conn, files)
            conn.execute("INSERT INTO loaded VALUES (-1, 'afterwards')")
            conn.execute("DELETE FROM loaded WHERE id = -1")
        server.restart()
        with server.connect() as conn:
            _check_rows(conn, files)
            _check_index(conn, files)
