"""How often a statement's files are looked at. A client that sends a statement as one batch (Parse, Bind,
Describe, Execute, Sync) has them looked at once, as for a simple query. A client that waits for an answer
in between, or runs something else first, gets the files as they are when the statement runs.
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3
from test_pgwire_raw import (WireConn, described_columns, errors, first_field,
                             tags, types)

FILES = "read_csv('s3://bucket/csv/*.csv')"


@pytest.fixture(scope="module")
def store(own_server_module) -> Iterator[FakeS3]:
    with FakeS3() as fake, psycopg.connect(own_server_module.dsn(), autocommit=True) as admin:
        fake.replace("bucket", "csv/a.csv", b"id,name\n1,one\n2,two\n")
        fake.replace("bucket", "csv/b.csv", b"id,name\n3,three\n4,four\n")
        admin.execute(
            "CREATE PERSISTENT SECRET (TYPE s3, KEY_ID 'key', SECRET 'secret', "
            f"ENDPOINT '{fake.endpoint}', URL_STYLE 'path', USE_SSL false)")
        admin.execute("CREATE TABLE copies (id BIGINT, name TEXT)")
        admin.execute(f"COPY (SELECT * FROM {FILES}) TO 's3://bucket/one.parquet'")
        yield fake


@pytest.fixture()
def admin(own_server_module) -> Iterator[psycopg.Connection]:
    with psycopg.connect(own_server_module.dsn(), autocommit=True) as conn:
        yield conn


@pytest.fixture()
def conn(store: FakeS3) -> Iterator[WireConn]:
    wire = WireConn()
    yield wire
    wire.close()


def _looks(store: FakeS3) -> dict[str, int]:
    with store.lock:
        looks = {kind: store.requests[kind] for kind in ("LIST", "HEAD") if store.requests[kind]}
        store.requests.clear()
    return looks


def _run(conn: WireConn, name: str = "", params=()) -> list:
    conn.bind("", name, params)
    conn.describe("P")
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), errors(msgs)
    return msgs


def _batch(conn: WireConn, query: str, params=()) -> list:
    conn.parse("", query)
    return _run(conn, params=params)


@pytest.mark.parametrize("query, params, answer", [
    (f"SELECT sum(id) FROM {FILES}", [], b"10"),
    (f"SELECT sum(id) FROM {FILES} WHERE id > $1", [b"1"], b"9"),
    ("SELECT sum(id) FROM read_csv('s3://bucket/csv/*.csv', "
     "columns = {'id': 'BIGINT', 'name': 'TEXT'}) WHERE id > $1", [b"1"], b"9"),
    ("SELECT sum(id) FROM read_csv($1)", [b"s3://bucket/csv/*.csv"], b"10"),
    (f"SELECT count(*) FROM {FILES} a JOIN copies b USING (id) WHERE a.id > $1", [b"1"], b"0"),
    (f"SELECT sum(n) FROM (SELECT id AS n FROM {FILES} WITH ORDINALITY WHERE id > $1)", [b"1"], b"9"),
])
def test_a_batch_looks_at_the_files_once(conn: WireConn, store: FakeS3, query: str,
                                         params: list[bytes], answer: bytes) -> None:
    _looks(store)
    assert first_field(_batch(conn, query, params)) == answer
    assert _looks(store) == {"LIST": 1}


@pytest.mark.parametrize("params", [[], [b"1"]])
def test_a_batch_asks_for_a_single_file_once(conn: WireConn, store: FakeS3,
                                             params: list[bytes]) -> None:
    query = "SELECT sum(id) FROM 's3://bucket/one.parquet'" + (" WHERE id >= $1" if params else "")
    _looks(store)
    assert first_field(_batch(conn, query, params)) == b"10"
    assert _looks(store) == {"HEAD": 1}

    conn.parse("later", query)
    conn.parse("", query)
    conn.bind("", "", params)
    conn.execute("")
    assert first_field(_run(conn, "later", params)) == b"10"
    assert _looks(store) == {"HEAD": 3}


def test_a_batch_that_writes_looks_at_the_files_once(conn: WireConn, store: FakeS3,
                                                     tmp_path: Path) -> None:
    for query, params, tag in [
        (f"INSERT INTO copies SELECT * FROM {FILES}", [], b"INSERT 0 4"),
        (f"INSERT INTO copies SELECT * FROM {FILES} WHERE id > $1", [b"1"], b"INSERT 0 3"),
        (f"DELETE FROM copies WHERE id IN (SELECT id FROM {FILES})", [], b"DELETE 7"),
        (f"CREATE TABLE made AS SELECT * FROM {FILES}", [], b"SELECT 4"),
        (f"COPY (SELECT * FROM {FILES}) TO '{tmp_path}/copied.csv'", [], b"COPY 4"),
        (f"EXPLAIN ANALYZE SELECT * FROM {FILES}", [], b"EXPLAIN"),
    ]:
        _looks(store)
        assert tags(_batch(conn, query, params)) == [tag + b"\0"], query
        assert _looks(store) == {"LIST": 1}, query
    conn.run_ok("DROP TABLE made")


def test_every_execution_looks_at_the_files(conn: WireConn, store: FakeS3) -> None:
    conn.parse("sums", f"SELECT sum(id) FROM {FILES} WHERE id > $1")
    conn.sync()
    conn.drain_to_ready()
    for least, answer in ((b"1", b"9"), (b"2", b"7")):
        _looks(store)
        assert first_field(_run(conn, "sums", [least])) == answer
        assert _looks(store) == {"LIST": 1}

    _looks(store)
    for portal, least in (("a", b"1"), ("b", b"2")):
        conn.bind(portal, "sums", [least])
        conn.execute(portal)
    conn.sync()
    msgs = conn.drain_to_ready()
    assert [p[6:] for t, p in msgs if t == "D"] == [b"9", b"7"]
    assert _looks(store) == {"LIST": 2}


def test_sql_execute_behind_its_prepare_looks_at_the_files_once(
        admin: psycopg.Connection, store: FakeS3) -> None:
    _looks(store)
    prepared = f"PREPARE sums AS SELECT sum(id) FROM {FILES}"
    assert admin.pgconn.exec_(f"{prepared}; EXECUTE sums".encode()).get_value(0, 0) == b"10"
    assert _looks(store) == {"LIST": 1}
    assert admin.pgconn.exec_(b"EXECUTE sums; EXECUTE sums").get_value(0, 0) == b"10"
    assert _looks(store) == {"LIST": 2}


@pytest.mark.parametrize("params", [[], [b"0"]])
@pytest.mark.parametrize("wait", ["H", "S"])
def test_a_client_that_waited_gets_the_file_as_it_is_now(conn: WireConn, store: FakeS3,
                                                         wait: str, params: list[bytes]) -> None:
    condition = "WHERE id > $1" if params else ""
    store.replace("bucket", "now.csv", b"id\n1\n")
    conn.run_ok("BEGIN")
    conn.parse("", f"SELECT id FROM read_csv('s3://bucket/now.csv') {condition}")
    conn.send(wait)
    assert conn.read_msg()[0] == "1"
    if wait == "S":
        assert conn.read_msg()[0] == "Z"
    store.replace("bucket", "now.csv", b"id\n22\n333\n")
    conn.bind("", "", params)
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert [p[6:] for t, p in msgs if t == "D"] == [b"22", b"333"], errors(msgs)
    conn.run_ok("COMMIT")


def test_a_statement_in_between_replaces_the_file(conn: WireConn, tmp_path: Path) -> None:
    file = tmp_path / "replaced.csv"
    file.write_text("id\n1\n")
    conn.parse("sums", f"SELECT sum(id) FROM read_csv('{file}')")
    conn.parse("", f"COPY (SELECT 20 AS id UNION ALL SELECT 22) TO '{file}' (FORMAT csv, HEADER)")
    conn.bind("", "")
    conn.execute("")
    assert first_field(_run(conn, "sums")) == b"42"


@pytest.mark.parametrize("change, answer", [
    ("CREATE OR REPLACE VIEW seen AS SELECT id * 10 AS id, name FROM " + FILES, b"100"),
    ("INSERT INTO added VALUES (5)", b"15"),
])
def test_a_change_of_another_session_in_between_is_seen(
        conn: WireConn, admin: psycopg.Connection, change: str, answer: bytes) -> None:
    admin.execute(f"CREATE OR REPLACE VIEW seen AS SELECT * FROM {FILES}")
    admin.execute("CREATE TABLE added (id BIGINT)")
    try:
        conn.parse("", "SELECT sum(id) FROM (SELECT id FROM seen UNION ALL SELECT id FROM added)")
        time.sleep(0.5)
        admin.execute(change)
        assert first_field(_run(conn)) == answer
    finally:
        admin.execute("DROP TABLE added")


@pytest.mark.parametrize("params", [[], [b"1"]])
def test_a_view_reads_its_files_with_the_rights_of_its_owner(
        conn: WireConn, admin: psycopg.Connection, store: FakeS3, tmp_path: Path,
        params: list[bytes]) -> None:
    for i in range(3):
        (tmp_path / f"{i}.csv").write_text(f"id\n{i}\n")
    admin.execute("CREATE ROLE reader")
    admin.execute(f"CREATE VIEW local AS SELECT * FROM read_csv('{tmp_path}/*.csv')")
    admin.execute(f"CREATE VIEW remote AS SELECT * FROM {FILES}")
    admin.execute("GRANT SELECT ON local, remote TO reader")
    condition = "WHERE id >= $1" if params else ""
    try:
        conn.run_ok("SET ROLE reader")
        assert first_field(_batch(conn, f"SELECT sum(id) FROM local {condition}", params)) == b"3"
        _looks(store)
        assert first_field(_batch(conn, f"SELECT sum(id) FROM remote {condition}", params)) == b"10"
        assert _looks(store) == {"LIST": 1}
        conn.parse("", f"SELECT sum(id) FROM {FILES} {condition}")
        conn.sync()
        assert errors(conn.drain_to_ready())[0]["C"] == "42501"
    finally:
        admin.execute("DROP VIEW local, remote")
        conn.run_ok("RESET ROLE")
        admin.execute("DROP ROLE reader")


@pytest.mark.parametrize("params", [[], [b"1"]])
def test_a_pipe_is_read_once(conn: WireConn, tmp_path: Path, params: list[bytes]) -> None:
    pipe = tmp_path / "rows.csv"
    os.mkfifo(pipe)
    writer = threading.Thread(target=pipe.write_text, args=("id\n" + "7\n" * 1000,), daemon=True)
    writer.start()
    condition = "WHERE id > $1" if params else ""
    query = f"SELECT sum(id) FROM read_csv('{pipe}') {condition}"
    assert first_field(_batch(conn, query, params)) == b"7000"
    writer.join(10)


@pytest.mark.parametrize("params", [[], [b"1"]])
def test_a_profile_counts_the_reads_of_the_planning(conn: WireConn, tmp_path: Path,
                                                    params: list[bytes]) -> None:
    source = tmp_path / "source.csv"
    source.write_text("id\n" + "7\n" * 1000)
    profile = tmp_path / "profile.json"
    conn.run_ok("SET enable_profiling = 'json'")
    conn.run_ok(f"SET profiling_output = '{profile}'")
    conn.run_ok("SET tracked_metrics = ['io.*']")
    condition = "WHERE id > $1" if params else ""
    query = f"SELECT sum(id) FROM read_csv('{source}') {condition}"
    assert first_field(_batch(conn, query, params)) == b"7000"
    assert json.loads(profile.read_text())["io"]["total_bytes_read"] == source.stat().st_size


def test_columns_name_their_table_beside_a_value_of_the_run(conn: WireConn) -> None:
    conn.run_ok("CREATE TABLE named (a INTEGER, b TEXT)")
    table = int(first_field(conn.run_ok("SELECT 'named'::regclass::oid::BIGINT")))
    conn.parse("", "SELECT b, now(), a FROM named WHERE now() > '2020-01-01'")
    conn.describe("S")
    msgs = _run(conn)
    assert types(msgs).count("T") == 2
    for description in (msgs[:types(msgs).index("T") + 1], msgs[types(msgs).index("2"):]):
        assert [column[1:3] for column in described_columns(description)] == [
            (table, 2), (0, 0), (table, 1)]
    conn.run_ok("DROP TABLE named")
