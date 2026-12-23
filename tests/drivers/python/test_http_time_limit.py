from __future__ import annotations

import json
import time
from collections.abc import Iterator

import psycopg
import pytest
from fake_s3 import FakeS3
from serened import SLOWDOWN

ATTACH_LAKE = ("ATTACH 'warehouse' AS lake (TYPE iceberg, AUTHORIZATION_TYPE 'none', "
               "URI 'http://{endpoint}/catalog')")
LAKE_ORDERS = "SELECT * FROM lake.sales.orders"
MODEL = "CREATE SECRET model (TYPE openai, MODEL 'm', BASE_URL 'http://{endpoint}')"


@pytest.fixture()
def fake() -> Iterator[FakeS3]:
    with FakeS3() as store:
        try:
            yield store
        finally:
            store.read_resumed.set()
            store.release.set()


@pytest.fixture()
def conn(own_server) -> Iterator[psycopg.Connection]:
    with psycopg.connect(own_server.dsn(), autocommit=True) as connection:
        connection.execute("SET GLOBAL enable_external_file_cache = false")
        yield connection


def _exceeds_its_limit(conn, statement: str) -> None:
    conn.execute(f"SET statement_timeout = '{SLOWDOWN:g}s'")
    began = time.monotonic()
    with pytest.raises(psycopg.errors.QueryCanceled,
                       match="canceling statement due to statement timeout"):
        conn.execute(statement)
    assert time.monotonic() - began < SLOWDOWN + 5


def _store(conn, fake: FakeS3) -> None:
    conn.execute(
        "CREATE SECRET store (TYPE s3, KEY_ID 'key', SECRET 'secret', "
        f"ENDPOINT '{fake.endpoint}', URL_STYLE 'path', USE_SSL false)")
    fake.replace("bucket", "lines.csv", b"a\n" + b"1\n" * 2_000_000)


@pytest.mark.parametrize("options", ["", ", columns = {'a': 'INTEGER'}, auto_detect = false"],
                         ids=["bind", "pipeline"])
def test_a_time_limit_ends_a_stalled_read(conn, fake: FakeS3, options: str) -> None:
    _store(conn, fake)
    fake.hold_read("lines.csv", 64 * 1024, every=True)
    _exceeds_its_limit(
        conn, f"SELECT sum(a) FROM read_csv('s3://bucket/lines.csv', header = true{options})")
    assert fake.read_held.is_set()


@pytest.mark.parametrize("kind, statement", [
    ("HEAD", "SELECT * FROM read_blob('s3://bucket/lines.csv')"),
    ("LIST", "SELECT * FROM glob('s3://bucket/*')"),
], ids=["HEAD", "LIST"])
def test_a_time_limit_ends_a_wait_for_an_answer(conn, fake: FakeS3, kind: str,
                                                statement: str) -> None:
    _store(conn, fake)
    fake.latency = 20
    _exceeds_its_limit(conn, statement)
    assert fake.requests[kind] == 1, dict(fake.requests)


def test_a_time_limit_ends_the_wait_before_another_attempt(conn, fake: FakeS3) -> None:
    _store(conn, fake)
    conn.execute("SET http_retry_wait_ms = 30000")
    fake.throttle_kind = "COMPLETE_UPLOAD"
    fake.throttle = 100
    _exceeds_its_limit(
        conn, "COPY (SELECT repeat('x', 1000) AS v FROM range(20000)) "
              "TO 's3://bucket/slow.csv' (FORMAT csv)")
    assert fake.throttled.is_set()
    assert fake.requests["ABORT_UPLOAD"] == 1, dict(fake.requests)
    assert not fake.uploads


def _iceberg_catalog(fake: FakeS3) -> None:
    fake.missing = b'{"error": {"message": "", "type": "NoSuchTableException", "code": 404}}'
    for path, answer in (
            ("config", {"defaults": {}, "overrides": {}}),
            ("namespaces", {"namespaces": [["sales"]]}),
            ("namespaces/sales", {"namespace": ["sales"]}),
            ("namespaces/sales/tables",
             {"identifiers": [{"namespace": ["sales"], "name": "orders"}]}),
            ("namespaces/sales/tables/orders", {})):
        fake.replace("catalog", f"v1/{path}", json.dumps(answer).encode())


@pytest.mark.parametrize("held, setup, statement", [
    ("config", None, ATTACH_LAKE),
    ("orders", ATTACH_LAKE, LAKE_ORDERS),
], ids=["config", "table"])
def test_a_time_limit_ends_a_wait_for_an_iceberg_catalog(
        conn, fake: FakeS3, held: str, setup: str | None, statement: str) -> None:
    _iceberg_catalog(fake)
    if setup:
        conn.execute(setup.format(endpoint=fake.endpoint))
    fake.hold_read(held, 0, every=True)
    _exceeds_its_limit(conn, statement.format(endpoint=fake.endpoint))
    assert fake.read_held.is_set()


def test_a_time_limit_ends_a_wait_for_the_plan_of_an_iceberg_scan(conn, fake: FakeS3) -> None:
    table = "v1/namespaces/sales/tables/orders"
    location = f"http://{fake.endpoint}/bucket/orders"
    _iceberg_catalog(fake)
    fake.replace("catalog", "v1/config", json.dumps({
        "defaults": {}, "overrides": {},
        "endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                      "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan"],
    }).encode())
    fake.replace("catalog", table, json.dumps({"metadata": {
        "format-version": 2, "table-uuid": "1", "location": location, "last-updated-ms": 1,
        "current-schema-id": 0, "default-spec-id": 0, "current-snapshot-id": 1,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "a", "type": "int", "required": False}]}],
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1, "schema-id": 0,
                       "summary": {"operation": "append"},
                       "manifest-list": f"{location}/1.avro"}]}}).encode())
    fake.replace("catalog", f"{table}/plan", b'{"status": "submitted", "plan-id": "1"}',
                 {"Retry-After": "10"})
    conn.execute(ATTACH_LAKE.format(endpoint=fake.endpoint))
    conn.execute("SET iceberg_use_server_side_scan_planning = true")
    _exceeds_its_limit(conn, LAKE_ORDERS)
    assert fake.requests["DELETE"] == 1, dict(fake.requests)


@pytest.mark.parametrize("setup, statement", [
    (None, "ATTACH 'clickhouse://{endpoint}' AS ch (TYPE clickhouse)"),
    (None, "ATTACH 'warehouse' AS lake (TYPE iceberg, CLIENT_ID 'id', CLIENT_SECRET 'secret', "
           "OAUTH2_SERVER_URI 'http://{endpoint}/token', URI 'http://{endpoint}/catalog')"),
    (ATTACH_LAKE, "CREATE TABLE lake.sales.items (a INTEGER)"),
    (MODEL, "SELECT ai_generate('a', secret_name := 'model')"),
], ids=["clickhouse", "iceberg_token", "iceberg_table", "model"])
def test_a_time_limit_ends_a_request_without_a_reply(
        conn, fake: FakeS3, setup: str | None, statement: str) -> None:
    _iceberg_catalog(fake)
    if setup:
        conn.execute(setup.format(endpoint=fake.endpoint))
    fake.stall("POST", "")
    _exceeds_its_limit(conn, statement.format(endpoint=fake.endpoint))
    assert fake.stalled.is_set()


def test_a_time_limit_keeps_the_refresh_token_of_an_iceberg_catalog(conn, fake: FakeS3) -> None:
    _iceberg_catalog(fake)
    conn.execute("CREATE SECRET login (TYPE iceberg, TOKEN 'access', REFRESH_TOKEN 'refresh', "
                 "CLIENT_ID 'id', CLIENT_SECRET 'secret', "
                 f"OAUTH2_SERVER_URI 'http://{fake.endpoint}/token')")
    conn.execute("ATTACH 'warehouse' AS lake (TYPE iceberg, SECRET login, "
                 f"URI 'http://{fake.endpoint}/catalog')")
    conn.execute("SET iceberg_test_force_token_expiry = true")
    fake.stall("POST", "")
    _exceeds_its_limit(conn, LAKE_ORDERS)
    fake.release.set()
    with pytest.raises(psycopg.Error, match="Could not get token"):
        conn.execute(LAKE_ORDERS)
    assert ["grant_type=refresh_token" in post.decode() for post in fake.posts] == [
        True, True, False]


@pytest.mark.parametrize("wait", ["permit", "attempt"])
def test_a_time_limit_ends_a_wait_before_a_request_to_a_model(conn, fake: FakeS3,
                                                              wait: str) -> None:
    conn.execute(MODEL.format(endpoint=fake.endpoint))
    conn.execute("SET sdb_ai_max_concurrent_requests = 1")
    if wait == "permit":
        fake.stall("POST", "")
    else:
        conn.execute("SET sdb_ai_retry_initial_delay_ms = 20000")
        fake.throttle = 1
    _exceeds_its_limit(conn, "SELECT count(ai_generate(i::TEXT, secret_name := 'model')) "
                             "FROM range(2) t(i)")
    assert len(fake.posts) == (1 if wait == "permit" else 0)
    assert fake.requests["THROTTLED"] == (0 if wait == "permit" else 1)


def test_a_time_limit_counts_for_its_own_statement(own_server, conn, fake: FakeS3) -> None:
    fake.replace("bucket", "lines.csv", b"a\n1\n")
    fake.latency = 0.5
    read = f"SELECT a FROM read_csv('http://{fake.endpoint}/bucket/lines.csv')"
    conn.execute("SET statement_timeout = '4s'")
    began = time.monotonic()
    while time.monotonic() - began < 6:
        assert conn.execute(read).fetchall() == [(1,)]
    conn.execute("SET statement_timeout = '1h'")
    conn.execute(read)
    conn.close()
    assert own_server.graceful_stop() == 0
