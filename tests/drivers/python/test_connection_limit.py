from __future__ import annotations

import os
import time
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


def _connect(server):
    deadline = time.monotonic() + 60
    while True:
        try:
            return psycopg.connect(server.dsn(), autocommit=True)
        except psycopg.OperationalError as error:
            assert "too many connections" in str(error)
            assert time.monotonic() < deadline, "a closed connection still counts"
            time.sleep(0.1)


def test_a_connection_over_the_limit_of_the_server_is_refused(tmp_path):
    serened = Serened(SERENED_BIN, datadir_root=str(tmp_path),
                      log_path=str(tmp_path / "serened.log"), http="api=es",
                      extra_args=["--max_connections=1"])
    with serened.start(), _connect(serened) as conn:
        with pytest.raises(psycopg.OperationalError,
                           match="FATAL: +too many connections"):
            psycopg.connect(serened.dsn())
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(f"http://127.0.0.1:{serened.http_port}/",
                                   timeout=10)
        assert refused.value.code == 503
        assert b"too_many_connections" in refused.value.read()
        assert conn.execute("SELECT 1").fetchone() == (1,)
        conn.close()
        with _connect(serened) as again:
            assert again.execute("SELECT 1").fetchone() == (1,)
