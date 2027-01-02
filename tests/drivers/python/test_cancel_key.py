from __future__ import annotations

import os
import urllib.error
import urllib.request
from pathlib import Path

import psycopg
import pytest
from serened import Serened  # type: ignore[import-untyped]

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("cancel_key")
    serened = Serened(SERENED_BIN, datadir_root=str(root),
                      log_path=str(root / "serened.log"), http="api=es")
    serened.start()
    try:
        yield serened
    finally:
        serened.stop()


@pytest.mark.faults
def test_connections_are_refused_when_no_random_cancel_key_can_be_drawn(server):
    with psycopg.connect(server.dsn(), autocommit=True) as admin:
        admin.execute("SET GLOBAL sdb_faults = 'cancel_key_random_fails'")
        try:
            with pytest.raises(psycopg.OperationalError,
                               match="could not generate random cancel key"):
                psycopg.connect(server.dsn())
            with pytest.raises(urllib.error.HTTPError) as refused:
                urllib.request.urlopen(f"http://127.0.0.1:{server.http_port}/",
                                       timeout=10)
            assert refused.value.code == 500
            assert b"random_cancel_key_failed" in refused.value.read()
        finally:
            admin.execute("RESET GLOBAL sdb_faults")
    with psycopg.connect(server.dsn()) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)
