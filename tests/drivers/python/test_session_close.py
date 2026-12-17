from __future__ import annotations

import base64
import http.client
import os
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

_CLEAN_EXITS = (0, -15) + ((66,) if os.environ.get("TSAN_OPTIONS") else ())


@pytest.fixture()
def server(tmp_path: Path):
    serened = Serened(SERENED_BIN, datadir_root=str(tmp_path),
                      log_path=str(tmp_path / "serened.log"), http="api=test")
    serened.start()
    try:
        yield serened
    finally:
        serened.stop()


def _pg_session(server: Serened) -> None:
    with psycopg.connect(server.dsn(), autocommit=True) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)


def _http_session(server: Serened) -> None:
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)
    try:
        auth = "Basic " + base64.b64encode(b"postgres:").decode()
        conn.request("GET", "/test/session_user", headers={"Authorization": auth})
        response = conn.getresponse()
        assert (response.status, response.read()) == (200, b"postgres")
    finally:
        conn.close()


@pytest.mark.faults
@pytest.mark.parametrize("session", [_pg_session, _http_session], ids=["pg", "http"])
def test_a_session_whose_socket_closes_after_its_task_releases_its_connection_on_the_task(
        server: Serened, session) -> None:
    with psycopg.connect(server.dsn(), autocommit=True) as admin:
        admin.execute("SET sdb_faults = 'close_outlives_session_task'")
        session(server)
        assert admin.execute("SELECT 1").fetchone() == (1,)
    assert server.graceful_stop(timeout=60) in _CLEAN_EXITS, server.log.tail(0)[-4000:]
