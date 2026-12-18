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


@pytest.mark.skipif(not os.access(SERENED_BIN, os.X_OK), reason="serened unavailable")
def test_es_feeder_listener(tmp_path):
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
                with pytest.raises(AuthenticationException):
                    default.info()
                assert anon.security.authenticate()["username"] == "feeder"
                for user in ("postgres", "unknown"):
                    with pytest.raises(AuthenticationException):
                        anon.options(basic_auth=(user, "invalid")).info()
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
                db.execute("CREATE TABLE es.private_data (_id TEXT PRIMARY KEY, _source TEXT)")
                assert not anon.indices.exists(index="private_data")
                db.execute("GRANT SELECT ON es.private_data TO feeder")
                with pytest.raises(AuthorizationException):
                    anon.indices.delete(index="private_data")
                db.execute("SET hba = 'host all all 127.0.0.1/32 scram-sha-256'")
                with pytest.raises(AuthenticationException):
                    anon.info()
