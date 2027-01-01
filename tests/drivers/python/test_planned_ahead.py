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
from test_pgwire_raw import (WireConn, all_fields, described_columns, errors,
                             first_field, rows, tags, types)

FILES = "read_csv('s3://bucket/csv/*.csv')"
INTEGER, NUMERIC = 23, 1700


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


def _batch(conn: WireConn, query: str, params=(), oids=()) -> list:
    conn.parse("", query, oids)
    return _run(conn, params=params)


def _values(msgs: list) -> list[bytes]:
    return [payload[6:] for payload in rows(msgs)]


@pytest.mark.parametrize("query, params, oids, answer", [
    (f"SELECT sum(id) FROM {FILES}", [], [], b"10"),
    (f"SELECT sum(id) FROM {FILES} WHERE id > $1", [b"1"], [], b"9"),
    (f"SELECT sum(id) FROM {FILES} WHERE id > $1", [b"1.5"], [NUMERIC], b"9"),
    (f"SELECT sum(id), $1 FROM {FILES}", [b"1"], [], b"10"),
    (f"SELECT sum(id) FROM {FILES} WHERE $1 IS NULL OR name = $1", [b"one"], [], b"1"),
    (f"WITH listed AS (SELECT * FROM {FILES}) SELECT sum(id), $1 FROM listed", [b"1"], [], b"10"),
    (f"SELECT max(COLUMNS($1)) FROM {FILES}", [b"id"], [], b"4"),
    (f"SELECT count(*) FROM {FILES} JOIN read_csv($1) USING (id)",
     [b"s3://bucket/csv/a*.csv"], [], b"2"),
    (f"SELECT sum(id) FROM (SELECT id FROM {FILES} UNION ALL SELECT id FROM read_csv($1))",
     [b"s3://bucket/csv/a*.csv"], [], b"13"),
    ("SELECT sum(id) FROM read_csv('s3://bucket/csv/*.csv', "
     "columns = {'id': 'BIGINT', 'name': 'TEXT'}) WHERE id > $1", [b"1"], [], b"9"),
    ("SELECT sum(id) FROM read_csv($1)", [b"s3://bucket/csv/*.csv"], [], b"10"),
    (f"SELECT sum(id) FROM {FILES}, generate_series(1, $1)", [b"3"], [INTEGER], b"30"),
    (f"SELECT count(*) FROM {FILES} a JOIN copies b USING (id) WHERE a.id > $1", [b"1"], [], b"0"),
    (f"SELECT sum(n) FROM (SELECT id AS n FROM {FILES} WITH ORDINALITY WHERE id > $1)",
     [b"1"], [], b"9"),
    (f"SELECT count(*) FROM {FILES} a JOIN {FILES} b USING (id) WHERE a.id > $1", [b"1"], [], b"3"),
])
def test_a_batch_looks_at_the_files_once(conn: WireConn, store: FakeS3, query: str,
                                         params: list[bytes], oids: list[int],
                                         answer: bytes) -> None:
    _looks(store)
    assert first_field(_batch(conn, query, params, oids)) == answer
    assert _looks(store) == {"LIST": query.count("read_csv")}


@pytest.mark.parametrize("params", [[], [b"1"]])
def test_a_batch_asks_for_a_single_file_once(conn: WireConn, store: FakeS3,
                                             params: list[bytes]) -> None:
    query = "SELECT sum(id) FROM 's3://bucket/one.parquet'" + (" WHERE id >= $1" if params else "")
    _looks(store)
    assert first_field(_batch(conn, query, params)) == b"10"
    assert _looks(store) == {"HEAD": 1}

    conn.parse("later", query)
    conn.parse("", "SELECT 1")
    conn.bind("", "")
    conn.execute("")
    assert _values(_run(conn, "later", params)) == [b"1", b"10"]
    assert _looks(store) == {"HEAD": 2}


def test_a_batch_that_writes_looks_at_the_files_once(conn: WireConn, store: FakeS3,
                                                     tmp_path: Path) -> None:
    for query, params, tag in [
        (f"INSERT INTO copies SELECT * FROM {FILES}", [], b"INSERT 0 4"),
        (f"INSERT INTO copies SELECT * FROM {FILES} WHERE id > $1", [b"1"], b"INSERT 0 3"),
        (f"DELETE FROM copies WHERE id IN (SELECT id FROM {FILES})", [], b"DELETE 7"),
        (f"CREATE TABLE made AS SELECT * FROM {FILES}", [], b"SELECT 4"),
        (f"COPY (SELECT * FROM {FILES}) TO '{tmp_path}/copied.csv'", [], b"COPY 4"),
        ("COPY copies FROM 's3://bucket/csv/*.csv' (FORMAT csv, HEADER)", [], b"COPY 4"),
        (f"EXPLAIN ANALYZE SELECT * FROM {FILES}", [], b"EXPLAIN"),
        ("DELETE FROM copies", [], b"DELETE 4"),
    ]:
        _looks(store)
        assert tags(_batch(conn, query, params)) == [tag + b"\0"], query
        assert _looks(store) == ({"LIST": 1} if "s3:" in query else {}), query
    conn.run_ok("DROP TABLE made")


@pytest.mark.parametrize("query, given", [
    (f"SELECT sum(id) FROM {FILES} WHERE id > $1", {b"1": b"9", b"2": b"7"}),
    ("SELECT sum(id) FROM read_csv($1)",
     {b"s3://bucket/csv/*.csv": b"10", b"s3://bucket/csv/a*.csv": b"3"}),
])
def test_every_execution_looks_at_the_files(conn: WireConn, admin: psycopg.Connection,
                                            store: FakeS3, query: str,
                                            given: dict[bytes, bytes]) -> None:
    conn.parse("sums", query)
    conn.sync()
    conn.drain_to_ready()
    for param, answer in given.items():
        admin.execute("CREATE TABLE unrelated (id BIGINT)")
        admin.execute("DROP TABLE unrelated")
        _looks(store)
        assert first_field(_run(conn, "sums", [param])) == answer
        assert _looks(store) == {"LIST": 1}

    _looks(store)
    for i, param in enumerate(given):
        conn.bind(str(i), "sums", [param])
        conn.describe("P", str(i))
        conn.execute(str(i))
    conn.sync()
    assert _values(conn.drain_to_ready()) == list(given.values())
    assert _looks(store) == {"LIST": 2}


@pytest.mark.parametrize("query", [
    "SELECT sum(id) FROM read_csv($1)",
    "PIVOT read_csv($1) ON kind USING sum(id)",
])
def test_a_portal_never_gets_the_files_of_another_one(conn: WireConn, tmp_path: Path,
                                                      query: str) -> None:
    conn.parse("", query)
    for portal in ("a", "b"):
        file = tmp_path / f"{portal}.csv"
        file.write_text("kind,id\n" + ("x,1\nx,2\n" if portal == "a" else "x,3\nx,4\n"))
        conn.bind(portal, "", [str(file).encode()])
        conn.describe("P", portal)
    for portal in ("b", "a"):
        conn.execute(portal)
    conn.sync()
    msgs = conn.drain_to_ready()
    assert _values(msgs) == [b"7", b"3"], errors(msgs)


def test_two_statements_of_one_text_run_beside_each_other(conn: WireConn, store: FakeS3) -> None:
    query = f"SELECT sum(id) FROM {FILES} WHERE id > $1"
    _looks(store)
    conn.parse("texts", query)
    conn.parse("numbers", query, [NUMERIC])
    for name, param in (("texts", b"1"), ("numbers", b"2.5")):
        conn.bind("", name, [param])
        conn.execute("")
    conn.sync()
    assert _values(conn.drain_to_ready()) == [b"9", b"7"]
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
    assert _values(msgs) == [b"22", b"333"], errors(msgs)
    conn.run_ok("COMMIT")


def test_a_statement_in_between_replaces_the_file(conn: WireConn, tmp_path: Path) -> None:
    file = tmp_path / "replaced.csv"
    file.write_text("id\n1\n")
    conn.parse("sums", f"SELECT sum(id) FROM read_csv('{file}')")
    conn.parse("", f"COPY (SELECT 20 AS id UNION ALL SELECT 22) TO '{file}' (FORMAT csv, HEADER)")
    conn.bind("", "")
    conn.execute("")
    assert first_field(_run(conn, "sums")) == b"42"


@pytest.mark.parametrize("params", [[], [b"0"]])
@pytest.mark.parametrize("change, answer, looks", [
    ("CREATE OR REPLACE VIEW seen AS SELECT id * 10 AS id, name FROM " + FILES, b"100", {"LIST": 1}),
    ("INSERT INTO added VALUES (5)", b"15", {}),
])
def test_a_change_in_between_is_seen(
        conn: WireConn, admin: psycopg.Connection, store: FakeS3, change: str, answer: bytes,
        looks: dict[str, int], params: list[bytes]) -> None:
    admin.execute(f"CREATE OR REPLACE VIEW seen AS SELECT * FROM {FILES}")
    admin.execute("CREATE TABLE added (id BIGINT)")
    query = "SELECT sum(id) FROM (SELECT id FROM seen UNION ALL SELECT id FROM added)"
    if params:
        query += " WHERE id > $1"
    try:
        conn.parse("", query)
        time.sleep(0.5)
        admin.execute(change)
        _looks(store)
        assert first_field(_run(conn, params=params)) == answer
        assert _looks(store) == looks

        conn.run_ok("BEGIN")
        conn.run_ok("INSERT INTO added VALUES (1000)")
        _looks(store)
        assert int(first_field(_batch(conn, query, params))) == int(answer) + 1000
        assert _looks(store) == {"LIST": 1}
        conn.run_ok("ROLLBACK")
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


@pytest.mark.parametrize("params, oids", [([], []), ([b"1"], []), ([b"1"], [NUMERIC])])
def test_a_pipe_is_read_once(conn: WireConn, tmp_path: Path, params: list[bytes],
                             oids: list[int]) -> None:
    pipe = tmp_path / "rows.csv"
    os.mkfifo(pipe)
    writer = threading.Thread(target=pipe.write_text, args=("id\n" + "7\n" * 1000,), daemon=True)
    writer.start()
    condition = "WHERE id > $1" if params else ""
    query = f"SELECT sum(id) FROM read_csv('{pipe}') {condition}"
    assert first_field(_batch(conn, query, params, oids)) == b"7000"
    writer.join(10)


@pytest.mark.parametrize("params", [[], [b"1"]])
def test_a_pivot_over_a_cte_reads_it_once(conn: WireConn, params: list[bytes]) -> None:
    pivot = ("WITH sold AS MATERIALIZED (SELECT * FROM "
             "(VALUES (1, 2022, 10), (1, 2018, 20)) v(shop, year, amount)) "
             "SELECT * FROM (PIVOT sold ON year USING sum(amount) GROUP BY shop)")
    msgs = _batch(conn, pivot + (" WHERE shop = $1" if params else ""), params)
    assert [column[0] for column in described_columns(msgs)] == ["shop", "2018", "2022"]
    assert all_fields(msgs) == [b"1", b"20", b"10"]

    conn.run_ok("CREATE SEQUENCE numbered")
    counted = ("WITH numbers AS (SELECT nextval('numbered') AS n FROM range(3)), "
               "again AS (SELECT n FROM numbers) "
               "SELECT count(*) FROM (UNPIVOT (PIVOT again ON n USING count(*)) "
               "ON COLUMNS(*) INTO NAME n VALUE c)")
    msgs = _batch(conn, counted + (" WHERE c >= $1" if params else ""), params)
    assert first_field(msgs) == b"3"
    conn.run_ok("DROP SEQUENCE numbered")


def test_a_pivot_reads_a_file_again_whose_types_changed(conn: WireConn, tmp_path: Path) -> None:
    source = tmp_path / "changed.csv"
    source.write_text("kind,v\nx,1\ny,2\n")
    conn.parse("", f"SELECT * FROM (PIVOT read_csv('{source}') ON kind USING max(v::TEXT)) "
                   "WHERE $1::INTEGER = 1")
    time.sleep(0.5)
    source.write_text("kind,v\nx,a word longer than twelve bytes\ny,two\n")
    assert all_fields(_run(conn, params=[b"1"])) == [b"a word longer than twelve bytes", b"two"]


def test_a_statement_that_took_a_scan_over_follows_later_settings(
        conn: WireConn, admin: psycopg.Connection, tmp_path: Path) -> None:
    file = tmp_path / "bytes.parquet"
    admin.execute(f"COPY (SELECT 1 AS id, 'a'::BYTEA AS b) TO '{file}' (FORMAT parquet)")
    admin.execute("CREATE TABLE touched AS SELECT 1 AS id")
    conn.parse("joined", f"SELECT b FROM read_parquet('{file}') JOIN touched USING (id)")
    time.sleep(0.5)
    admin.execute("INSERT INTO touched VALUES (2)")
    for expected in (b"\\x61", b"a"):
        conn.bind("", "joined")
        conn.execute("")
        conn.sync()
        msgs = conn.drain_to_ready()
        assert _values(msgs) == [expected], errors(msgs)
        conn.run_ok("SET binary_as_string = true")
    admin.execute("DROP TABLE touched")


def test_describing_a_portal_ends_at_the_timeout(conn: WireConn, store: FakeS3) -> None:
    conn.run_ok("SET statement_timeout = '300ms'")
    store.latency = 3
    try:
        conn.parse("", "SELECT sum(id) FROM read_csv($1)")
        conn.bind("", "", [b"s3://bucket/csv/*.csv"])
        conn.describe("P")
        conn.sync()
        assert errors(conn.drain_to_ready())[0]["C"] == "57014"
    finally:
        store.latency = 0


def test_a_portal_is_described_after_running_what_its_columns_need(conn: WireConn,
                                                                   tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_text("name,id\na,1\nb,2\na,3\n")
    msgs = _batch(conn, "PIVOT read_csv($1) ON name USING sum(id)", [str(source).encode()])
    assert [column[0] for column in described_columns(msgs)] == ["a", "b"]
    assert all_fields(msgs) == [b"4", b"2"]

    query = "SELECT count(*) FROM generate_series(1, length(current_query()) + $1)"
    assert first_field(_batch(conn, query, [b"0"])) == str(len(query)).encode()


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

    conn.run_ok("RESET enable_profiling")
    for _ in range(2):
        reads = json.loads(first_field(
            _batch(conn, f"EXPLAIN (ANALYZE, FORMAT JSON) {query}", params)))["io"]
        assert (reads["total_read_operations"], reads["total_bytes_read"]) == (
            1, source.stat().st_size)


def test_a_profile_leaves_out_the_reads_of_another_statement(conn: WireConn,
                                                             tmp_path: Path) -> None:
    mine, other = tmp_path / "mine.csv", tmp_path / "other.csv"
    mine.write_text("id\n7\n")
    other.write_text("id\n" + "7\n" * 1000)
    profile = tmp_path / "profile.json"
    conn.run_ok("SET enable_profiling = 'json'")
    conn.run_ok(f"SET profiling_output = '{profile}'")
    conn.run_ok("SET tracked_metrics = ['io.*']")
    conn.parse("mine", "SELECT sum(id) FROM read_csv($1)")
    conn.parse("other", f"SELECT sum(id) FROM read_csv('{other}')")
    assert first_field(_run(conn, "mine", [str(mine).encode()])) == b"7"
    assert json.loads(profile.read_text())["io"]["total_bytes_read"] == mine.stat().st_size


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
