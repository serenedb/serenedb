"""What a role with USAGE on a persistent secret reaches, and with whose credentials.

The server has AWS keys of its own in its environment. The object store and the
service that gives out the credentials of an assumed role are in this process, so
each test sees every request the server made and the key that signed it.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3
from fake_store import FakeStore, Handler
from serened import Serened
from test_pgwire_raw import WireConn, errors, first_field

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)

ASSUMED_ROLE = b"""<AssumeRoleResponse><AssumeRoleResult><Credentials>
<AccessKeyId>assumed</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>
<SessionToken>token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>
</Credentials></AssumeRoleResult></AssumeRoleResponse>"""

Refused = psycopg.errors.InsufficientPrivilege
Canceled = psycopg.errors.QueryCanceled

OPENED_BY_THE_QUERY = "columns => {'n': 'INTEGER'}, header => true, auto_detect => false"


class _Lake:
    def __init__(self, store: FakeS3, server: Serened) -> None:
        self.store = store
        self.server = server

    def connect(self, role: str = "postgres") -> psycopg.Connection:
        return psycopg.connect(self.server.dsn(user=role), password="pw", autocommit=True)

    def signers(self) -> dict[str, int]:
        with self.store.lock:
            signers = dict(self.store.signers)
            self.store.signers.clear()
            return signers

    def wait_for_requests(self, signer: str, count: int) -> None:
        deadline = time.monotonic() + 60
        while True:
            with self.store.lock:
                found = self.store.signers[signer]
            if found >= count:
                return
            assert time.monotonic() < deadline, f"{found} of {count} requests"
            time.sleep(0.01)


@pytest.fixture(scope="module")
def running(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Lake]:
    root = tmp_path_factory.mktemp("secret_grants")
    with FakeS3() as store:
        env = {name: value for name, value in os.environ.items()
               if not name.startswith(("AWS_", "SDB_S3_"))}
        env.update({
            "AWS_ACCESS_KEY_ID": "server",
            "AWS_SECRET_ACCESS_KEY": "secret",
            "AWS_REGION": "us-east-1",
            "AWS_ENDPOINT_URL_STS": f"http://{store.endpoint}",
            "SDB_S3_ENDPOINT": store.endpoint,
            "SDB_S3_USE_SSL": "false",
            "SDB_S3_URL_STYLE": "path",
        })
        with Serened(SERENED_BIN, datadir_root=str(root), log_path=root / "serened.log",
                     env=env) as server:
            server.start()
            yield _Lake(store, server)


@pytest.fixture()
def lake(running: _Lake) -> Iterator[_Lake]:
    for bucket in ("lake", "lake-archive", "private"):
        running.store.replace(bucket, "orders.csv", b"n\n1\n2\n")
    with running.connect() as admin:
        for role in ("analyst", "reader"):
            admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'pw'")
        admin.execute("CREATE PERSISTENT SECRET private "
                      "(TYPE s3, KEY_ID 'private', SECRET 'secret', SCOPE 's3://private')")
        running.signers()
        yield running
        for name in ("private", "lake"):
            admin.execute(f"DROP PERSISTENT SECRET IF EXISTS {name}")
        admin.execute("DROP VIEW IF EXISTS private_orders")
        admin.execute("DROP OWNED BY analyst, reader CASCADE")
        admin.execute("DROP ROLE analyst, reader")


def _create_lake(admin: psycopg.Connection, options: str) -> None:
    admin.execute(f"CREATE PERSISTENT SECRET lake (TYPE s3, {options}, SCOPE 's3://lake')")


def _count(conn: psycopg.Connection, source: str) -> int:
    row = conn.execute(f"SELECT count(*) FROM read_csv({source})").fetchone()
    assert row is not None
    return row[0]


def test_a_role_opens_what_its_secret_covers_and_nothing_else(lake: _Lake, tmp_path: Path) -> None:
    local = tmp_path / "orders.csv"
    local.write_text("n\n1\n")
    with lake.connect() as admin, lake.connect("analyst") as analyst:
        _create_lake(admin, "KEY_ID 'lake', SECRET 'secret'")
        with pytest.raises(Refused, match="USAGE on a persistent secret for this URL"):
            _count(analyst, "'s3://lake/orders.csv'")
        assert lake.signers() == {}

        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        assert _count(analyst, "'s3://lake/orders.csv'") == 2
        analyst.execute("COPY (SELECT 3 AS n) TO 's3://lake/new/3.csv' (HEADER)")
        assert _count(analyst, "'s3://lake/**/*.csv'") == 3
        assert set(lake.signers()) == {"lake"}

        for path in ("s3://private/orders.csv", "s3://lake-archive/orders.csv",
                     "s3://lake*/orders.csv", "s3://*/orders.csv",
                     "s3://lake/../private/orders.csv",
                     "s3a://lake/orders.csv",
                     f"http://{lake.store.endpoint}/lake/orders.csv",
                     str(local), f"file://{local}"):
            with pytest.raises(Refused):
                _count(analyst, f"'{path}'")
            with pytest.raises(Refused):
                _count(analyst, f"['s3://lake/orders.csv', '{path}']")
            with pytest.raises(Refused):
                analyst.execute(f"COPY (SELECT 1 AS n) TO '{path}'")
        assert set(lake.signers()) <= {"lake"}
        assert lake.store.keys("private") == ["orders.csv"]


@pytest.mark.parametrize("statement", [
    "SELECT * FROM read_csv('s3://lake/orders.csv')",
    "SELECT * FROM glob('s3://lake/*')",
    "SELECT * FROM read_csv('s3://lake/orders.csv'), glob('s3://lake/*')",
    "COPY (SELECT 1 AS n) TO 's3://lake/copied'",
])
def test_a_prepared_statement_opens_what_the_secret_still_covers(lake: _Lake,
                                                                 statement: str) -> None:
    with (lake.connect() as admin, lake.connect() as session,
          lake.connect("analyst") as analyst):
        _create_lake(admin, "KEY_ID 'lake', SECRET 'secret'")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        session.execute("SET ROLE analyst")
        for conn in (analyst, session):
            conn.execute(f"PREPARE prepared AS {statement}")
            conn.execute("EXECUTE prepared")
        analyst.execute(f"PREPARE unexecuted AS {statement}")
        session.execute("SET ROLE reader")
        with pytest.raises(Refused):
            session.execute("EXECUTE prepared")

        admin.execute("CREATE OR REPLACE PERSISTENT SECRET lake "
                      "(TYPE s3, KEY_ID 'rotated', SECRET 'secret', SCOPE 's3://lake')")
        lake.signers()
        analyst.execute("EXECUTE prepared")
        assert set(lake.signers()) == {"rotated"}

        admin.execute("CREATE OR REPLACE PERSISTENT SECRET lake "
                      "(TYPE s3, KEY_ID 'lake', SECRET 'secret', SCOPE 's3://lake-archive')")
        with pytest.raises(Refused):
            analyst.execute("EXECUTE prepared")
        admin.execute("CREATE OR REPLACE PERSISTENT SECRET lake "
                      "(TYPE s3, KEY_ID 'lake', SECRET 'secret', SCOPE 's3://lake')")
        analyst.execute("EXECUTE prepared")

        lake.signers()
        admin.execute("REVOKE USAGE ON SECRET lake FROM analyst")
        for name in ("prepared", "unexecuted"):
            with pytest.raises(Refused):
                analyst.execute(f"EXECUTE {name}")
        assert lake.signers() == {}


@pytest.mark.parametrize("query, params", [
    (f"SELECT count(*) FROM read_csv('s3://lake/*.csv', {OPENED_BY_THE_QUERY})", []),
    (f"SELECT count(*) FROM read_csv('s3://lake/*.csv', {OPENED_BY_THE_QUERY}) a "
     f"JOIN read_csv('s3://lake/*.csv', {OPENED_BY_THE_QUERY}) b USING (n) WHERE n < $1", [b"9"]),
    (f"SELECT count(*) FROM read_csv($1, {OPENED_BY_THE_QUERY})", [b"s3://lake/*.csv"]),
])
def test_a_statement_planned_ahead_opens_what_its_role_still_may(
        lake: _Lake, monkeypatch: pytest.MonkeyPatch, query: str, params: list[bytes]) -> None:
    monkeypatch.setenv("SDB_DRV_HOST", "127.0.0.1")
    monkeypatch.setenv("SDB_DRV_PORT", str(lake.server.port))
    with lake.connect() as admin, closing(WireConn()) as conn:
        def plan() -> None:
            lake.signers()
            lake.store.requests.clear()
            conn.parse("", query)
            conn.bind("", "", params)
            conn.describe("P")

        def run() -> list:
            conn.execute("")
            conn.sync()
            return conn.drain_to_ready()

        _create_lake(admin, "KEY_ID 'lake', SECRET 'secret'")
        admin.execute("CREATE OR REPLACE PERSISTENT SECRET private "
                      "(TYPE s3, KEY_ID 'private', SECRET 'secret', SCOPE 's3://lake/orders')")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        conn.run_ok("SET ROLE analyst")
        admin.execute("SET GLOBAL enable_external_file_cache = false")
        try:
            plan()
            answer = run()
            assert not errors(answer), errors(answer)
            assert first_field(answer) == b"2"
            assert lake.store.requests["LIST"] == query.count("read_csv")
            assert set(lake.signers()) == {"lake"}

            plan()
            conn.send("H")
            while (message := conn.read_msg())[0] != "T":
                assert message[0] != "E", message
            planning = lake.signers()
            assert set(planning) == {"lake"}
            conn.sync()
            conn.drain_to_ready()

            plan()
            lake.wait_for_requests("lake", planning["lake"])
            admin.execute("REVOKE USAGE ON SECRET lake FROM analyst")
            assert errors(run())[0]["C"] == "42501"
            assert lake.signers() == planning
        finally:
            admin.execute("RESET GLOBAL enable_external_file_cache")


def test_a_view_reads_with_the_secrets_of_its_owner(lake: _Lake) -> None:
    with (lake.connect() as admin, lake.connect("analyst") as analyst,
          lake.connect("reader") as reader):
        _create_lake(admin, "KEY_ID 'lake', SECRET 'secret'")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        admin.execute("CREATE SCHEMA analyst AUTHORIZATION analyst")
        analyst.execute("CREATE VIEW analyst.orders AS SELECT n "
                        f"FROM read_csv('s3://lake/orders.csv', {OPENED_BY_THE_QUERY})")
        analyst.execute("GRANT USAGE ON SCHEMA analyst TO reader")
        analyst.execute("GRANT SELECT ON analyst.orders TO reader")
        admin.execute("CREATE VIEW private_orders AS SELECT n "
                      f"FROM read_csv('s3://private/orders.csv', {OPENED_BY_THE_QUERY})")
        admin.execute("GRANT SELECT ON private_orders TO analyst")
        lake.signers()

        assert reader.execute("SELECT count(*) FROM analyst.orders").fetchone() == (2,)
        assert set(lake.signers()) == {"lake"}
        with pytest.raises(Refused):
            _count(reader, "'s3://lake/orders.csv'")
        admin.execute("GRANT USAGE ON SECRET private TO reader")
        both = reader.execute("SELECT count(*) FROM analyst.orders JOIN read_csv("
                              f"'s3://private/orders.csv', {OPENED_BY_THE_QUERY}) USING (n)")
        assert both.fetchone() == (2,)
        assert set(lake.signers()) == {""}

        assert analyst.execute("SELECT count(*) FROM private_orders").fetchone() == (2,)
        assert set(lake.signers()) == {"private"}
        both = analyst.execute("SELECT count(*) FROM private_orders JOIN read_csv("
                               f"'s3://lake/orders.csv', {OPENED_BY_THE_QUERY}) USING (n)")
        assert both.fetchone() == (2,)
        assert lake.signers() == {"lake": 1, "": 1}

        admin.execute("REVOKE USAGE ON SECRET lake FROM analyst")
        with pytest.raises(Refused):
            reader.execute("SELECT count(*) FROM analyst.orders")


def test_a_grant_never_gives_the_credentials_of_the_server(lake: _Lake) -> None:
    with lake.connect() as admin, lake.connect("analyst") as analyst:
        _create_lake(admin, "REGION 'us-east-1'")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        assert _count(admin, "'s3://lake/orders.csv'") == 2
        assert set(lake.signers()) == {"server"}
        assert _count(analyst, "'s3://lake/orders.csv'") == 2
        assert set(lake.signers()) == {""}

        admin.execute("GRANT pg_read_server_files TO analyst")
        assert _count(analyst, "'s3://lake/orders.csv'") == 2
        assert set(lake.signers()) == {"server"}


def test_an_anonymous_secret_sends_no_credentials(lake: _Lake) -> None:
    with lake.connect() as admin, lake.connect("analyst") as analyst:
        _create_lake(admin, "PROVIDER none")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        for conn in (admin, analyst):
            assert _count(conn, "'s3://lake/orders.csv'") == 2
            assert set(lake.signers()) == {""}


@pytest.mark.parametrize("half", ["KEY_ID 'lake'", "SECRET 'secret'"])
def test_half_a_key_is_not_completed_from_the_server(lake: _Lake, half: str) -> None:
    with lake.connect() as admin:
        _create_lake(admin, half)
        assert _count(admin, "'s3://lake/orders.csv'") == 2
        assert "server" not in lake.signers()


def test_a_granted_secret_may_assume_a_role(lake: _Lake) -> None:
    lake.store.replace("", "", ASSUMED_ROLE)
    with lake.connect() as admin, lake.connect("analyst") as analyst:
        _create_lake(admin, "PROVIDER credential_chain, CHAIN 'sts', "
                            "ASSUME_ROLE_ARN 'arn:aws:iam::123456789012:role/lake'")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        assert set(lake.signers()) == {"server"}
        assert b"role%2Flake" in lake.store.posts[-1]
        assert _count(analyst, "'s3://lake/orders.csv'") == 2
        assert set(lake.signers()) == {"assumed"}


def test_sessions_wait_for_the_first_credentials_of_a_secret(lake: _Lake) -> None:
    lake.store.replace("", "", ASSUMED_ROLE)
    with (lake.connect() as admin, lake.connect() as first, lake.connect() as second,
          ThreadPoolExecutor(2) as sessions):
        _create_lake(admin, "PROVIDER credential_chain, CHAIN 'sts', VALIDATION 'none', "
                            "ASSUME_ROLE_ARN 'arn:aws:iam::123456789012:role/shared'")
        assert lake.signers() == {}
        lake.store.stall("POST", "", answer=True)
        try:
            counts = [sessions.submit(_count, first, "'s3://lake/orders.csv'")]
            assert lake.store.stalled.wait(60)
            counts.append(sessions.submit(_count, second, "'s3://lake/orders.csv'"))
            assert not wait(counts, timeout=1).done
        finally:
            lake.store.release.set()
        assert [count.result(60) for count in counts] == [2, 2]
        signers = lake.signers()
        assert set(signers) == {"server", "assumed"}
        assert signers["server"] == 1


def _create_renewed_lake(lake: _Lake, admin: psycopg.Connection, role: str, seconds: int) -> None:
    def answer(left: int) -> None:
        until = datetime.now(timezone.utc) + timedelta(seconds=left)
        lake.store.replace("", "", ASSUMED_ROLE.replace(
            b"2099-01-01T00:00:00Z", until.strftime("%Y-%m-%dT%H:%M:%SZ").encode()))

    answer(seconds)
    _create_lake(admin, "PROVIDER credential_chain, CHAIN 'sts', REFRESH auto, "
                        f"ASSUME_ROLE_ARN 'arn:aws:iam::123456789012:role/{role}'")
    answer(3600)
    lake.signers()


def test_a_renewal_does_not_hold_up_who_has_credentials(lake: _Lake) -> None:
    with (lake.connect() as admin, lake.connect() as first, lake.connect() as second,
          ThreadPoolExecutor(2) as sessions):
        _create_renewed_lake(lake, admin, "lasting", 200)
        lake.store.stall("POST", "", answer=True)
        try:
            renewing = sessions.submit(_count, first, "'s3://lake/orders.csv'")
            assert lake.store.stalled.wait(60)
            counting = sessions.submit(_count, second, "'s3://lake/orders.csv'")
            assert wait([renewing, counting], return_when=FIRST_COMPLETED).done == {counting}
        finally:
            lake.store.release.set()
        assert [counting.result(60), renewing.result(60)] == [2, 2]
        assert lake.signers()["server"] == 1


def test_who_waits_for_credentials_can_be_canceled(lake: _Lake) -> None:
    with (lake.connect() as admin, lake.connect() as first, lake.connect() as second,
          ThreadPoolExecutor(2) as sessions):
        _create_renewed_lake(lake, admin, "expired", 1)
        time.sleep(1.5)
        lake.store.stall("POST", "", answer=True)
        try:
            renewing = sessions.submit(_count, first, "'s3://lake/orders.csv'")
            assert lake.store.stalled.wait(60)
            waiting = sessions.submit(_count, second, "'s3://lake/orders.csv'")
            assert not wait([renewing, waiting], timeout=1).done
            second.cancel()
            assert wait([renewing, waiting], return_when=FIRST_COMPLETED).done == {waiting}
            with pytest.raises(Canceled):
                waiting.result()
        finally:
            lake.store.release.set()
        assert renewing.result(60) == 2
        assert _count(second, "'s3://lake/orders.csv'") == 2
        assert lake.signers()["server"] == 1


def test_an_address_cannot_name_another_store(lake: _Lake) -> None:
    with (lake.connect() as admin, lake.connect("analyst") as analyst,
          FakeS3() as other):
        other.replace("lake", "orders.csv", b"n\n1\n")
        _create_lake(admin, "KEY_ID 'lake', SECRET 'secret'")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        admin.execute("SET s3_enable_deprecated_url_parameters = true")
        try:
            source = f"'s3://lake/orders.csv?s3_endpoint={other.endpoint}'"
            assert _count(admin, source) == 1
            other.signers.clear()
            with pytest.raises(psycopg.Error):
                _count(analyst, source)
            assert not other.signers
        finally:
            admin.execute("RESET s3_enable_deprecated_url_parameters")


def test_a_bucket_cannot_name_another_host(lake: _Lake) -> None:
    options = "TYPE s3, KEY_ID 'lake', SECRET 'secret', URL_STYLE 'vhost', SCOPE 's3://'"
    port = lake.store.endpoint.rpartition(":")[2]
    with (lake.connect() as admin, lake.connect("analyst") as analyst,
          FakeS3() as other):
        other.replace("", "orders.csv", b"n\n1\n")
        admin.execute(f"CREATE PERSISTENT SECRET lake ({options}, ENDPOINT 'localhost:{port}')")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        for end_of_host in ("#", "?", "\\"):
            with pytest.raises(psycopg.Error):
                _count(analyst, f"'s3://{other.endpoint}{end_of_host}/orders.csv'")
        assert not other.signers
        assert set(lake.signers()) == {"lake"}

        admin.execute("CREATE OR REPLACE PERSISTENT SECRET lake "
                      f"({options}, ENDPOINT 'local host')")
        with pytest.raises(psycopg.Error, match="Invalid S3 endpoint host"):
            _count(analyst, "'s3://lake/orders.csv'")


def test_a_file_cannot_name_one_elsewhere(lake: _Lake, tmp_path: Path) -> None:
    schema = {"type": "struct", "schema-id": 0,
              "fields": [{"id": 1, "name": "n", "required": False, "type": "int"}]}
    with lake.connect() as admin, lake.connect("analyst") as analyst:
        _create_lake(admin, "KEY_ID 'lake', SECRET 'secret'")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        for manifests in ("s3://private/manifests.avro", str(tmp_path / "manifests.avro")):
            lake.store.replace("lake", "t/metadata/v1.metadata.json", json.dumps({
                "format-version": 2, "table-uuid": "00000000-0000-0000-0000-000000000001",
                "location": "s3://lake/t", "last-sequence-number": 1, "last-updated-ms": 1,
                "last-column-id": 1, "current-schema-id": 0, "schemas": [schema],
                "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999, "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}], "current-snapshot-id": 1,
                "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1,
                               "manifest-list": manifests, "schema-id": 0,
                               "summary": {"operation": "append"}}],
            }).encode())
            with pytest.raises(Refused, match="manifests.avro"):
                analyst.execute(
                    "SELECT * FROM iceberg_scan('s3://lake/t/metadata/v1.metadata.json')")
        assert set(lake.signers()) == {"lake"}


class _Moved(Handler):
    def do_GET(self) -> None:
        self.fake.count(self.path)
        moved = self.path == "/open/orders.csv"
        body = b"" if moved else b"n\n1\n2\n"
        self.send_response(302 if moved else 200)
        if moved:
            self.send_header("Location", "/closed/orders.csv")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)

    do_HEAD = do_GET


def test_a_granted_address_cannot_redirect_elsewhere(lake: _Lake) -> None:
    with (lake.connect() as admin, lake.connect("analyst") as analyst,
          FakeStore(_Moved) as web):
        site = f"http://127.0.0.1:{web.server.server_address[1]}"
        admin.execute(f"CREATE PERSISTENT SECRET lake (TYPE http, BEARER_TOKEN 'token', "
                      f"SCOPE '{site}/open/')")
        admin.execute("GRANT USAGE ON SECRET lake TO analyst")
        assert _count(admin, f"'{site}/open/orders.csv'") == 2
        web.requests.clear()
        with pytest.raises(psycopg.Error):
            _count(analyst, f"'{site}/open/orders.csv'")
        assert set(web.requests) == {"/open/orders.csv"}
