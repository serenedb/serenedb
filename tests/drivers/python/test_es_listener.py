import os
from pathlib import Path

import psycopg
import pytest
from elasticsearch import AuthenticationException, AuthorizationException, Elasticsearch
from serened import Serened

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)


pytestmark = pytest.mark.skipif(not os.access(SERENED_BIN, os.X_OK), reason="serened unavailable")


@pytest.fixture()
def listeners(tmp_path):
    with Serened(SERENED_BIN, datadir_root=str(tmp_path),
                 log_path=str(tmp_path / "serened.log"),
                 http=("api=es", "api=es&anonymous_role=feeder")) as server:
        server.start()
        with psycopg.connect(server.dsn(), autocommit=True) as db:
            db.execute("ALTER ROLE postgres PASSWORD 'local-admin-test'")
            db.execute("CREATE ROLE feeder LOGIN")
            db.execute("CREATE SCHEMA es")
            db.execute("GRANT USAGE, CREATE ON SCHEMA es TO feeder")
            db.execute("SET hba = 'host postgres feeder 127.0.0.1/32 trust\n"
                       "host all all 127.0.0.1/32 scram-sha-256'")
            normal, trusted = [f"http://127.0.0.1:{port}" for port in server.http_ports]
            with Elasticsearch(normal) as default, Elasticsearch(trusted) as anon:
                yield db, default, anon


def test_es_feeder_listener(listeners):
    _, _, anon = listeners
    assert not anon.indices.exists(index="subjects")
    assert anon.indices.create(index="subjects")["acknowledged"]
    assert anon.indices.exists(index="subjects")
    feeder = anon.options(basic_auth=("feeder", ""))
    for name in ("subjects", "comments"):
        result = feeder.bulk(index=name, refresh=True, operations=[
            {"index": {"_id": "1"}}, {"title": "New issue"}])
        assert not result["errors"], result
        assert anon.count(index=name, query={"match": {"title": "issue"}})["count"] == 1
        assert feeder.delete(index=name, id="1")["result"] == "deleted"
    assert feeder.indices.delete(index="subjects")["acknowledged"]


def test_anonymous_role_only_on_configured_listener(listeners):
    _, default, anon = listeners
    with pytest.raises(AuthenticationException):
        default.info()
    assert anon.security.authenticate()["username"] == "feeder"
    assert default.options(basic_auth=("feeder", "")).security.authenticate()["username"] == "feeder"


@pytest.mark.parametrize("user", ["postgres", "unknown"])
def test_failed_login_cannot_fall_back_to_anonymous(listeners, user):
    _, _, anon = listeners
    assert anon.security.authenticate()["username"] == "feeder"
    with pytest.raises(AuthenticationException):
        anon.options(basic_auth=(user, "invalid")).info()


def test_listener_rechecks_hba(listeners):
    db, _, anon = listeners
    assert anon.security.authenticate()["username"] == "feeder"
    db.execute("SET hba = 'host all all 127.0.0.1/32 scram-sha-256'")
    with pytest.raises(AuthenticationException):
        anon.info()


def test_feeder_cannot_drop_other_tables(listeners):
    db, _, anon = listeners
    db.execute("CREATE TABLE es.private_data (_id TEXT PRIMARY KEY, _source TEXT)")
    assert not anon.indices.exists(index="private_data")
    db.execute("GRANT SELECT ON es.private_data TO feeder")
    with pytest.raises(AuthorizationException):
        anon.indices.delete(index="private_data")
    assert anon.indices.exists(index="private_data")


def test_first_write_requires_create(listeners):
    db, _, anon = listeners
    anon.index(index="existing", id="1", document={"priority": 1})
    db.execute("REVOKE CREATE ON SCHEMA es FROM feeder")
    with pytest.raises(AuthorizationException):
        anon.index(index="private_data", id="1", document={"priority": 2})
    assert not anon.indices.exists(index="private_data")
    response = anon.bulk(operations=[
        {"index": {"_index": "private_data", "_id": "1"}}, {"priority": 3},
        {"index": {"_index": "existing", "_id": "2"}}, {"priority": 4}])
    assert [op["index"]["status"] for op in response["items"]] == [403, 201]
    assert anon.get(index="existing", id="2")["_source"] == {"priority": 4}
    assert db.execute("SELECT to_regclass('es.private_data')").fetchone() == (None,)


def test_non_owner_can_write_but_cannot_add_fields(listeners):
    db, _, anon = listeners
    db.execute("""CALL es_create_index('shared', '{"mappings":{"properties":{"n":{"type":"long"}}}}')""")
    db.execute("GRANT INSERT, SELECT ON es.shared TO feeder")
    assert anon.index(index="shared", id="1", document={"n": 1})["result"] == "created"
    with pytest.raises(AuthorizationException):
        anon.index(index="shared", id="2", document={"new": 2})
    assert not anon.exists(index="shared", id="2")
    assert anon.indices.get_mapping(index="shared")["shared"]["mappings"]["properties"] == {
        "n": {"type": "long"}}
    with pytest.raises(AuthorizationException):
        anon.delete(index="shared", id="1")
    assert anon.get(index="shared", id="1")["_source"] == {"n": 1}
