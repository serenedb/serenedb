from __future__ import annotations

import base64
import concurrent.futures
import hashlib
import http.client
import os
import time
from datetime import datetime, timedelta, timezone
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

PASSWORD = "drv-login-pw"


def _md5(role: str) -> str:
    return "md5" + hashlib.md5((PASSWORD + role).encode()).hexdigest()


ROLES = {
    "drv_login_scram": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_md5": f"LOGIN PASSWORD '{_md5('drv_login_md5')}'",
    "drv_login_md5_rule": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_md5_secret": f"LOGIN PASSWORD '{_md5('drv_login_md5_secret')}'",
    "drv_login_password": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_reject": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_trust": "LOGIN",
    "drv_login_nopassword": "LOGIN",
    "drv_login_expired": f"LOGIN PASSWORD '{PASSWORD}' VALID UNTIL '2000-01-01'",
    "drv_login_expired_trust": f"LOGIN PASSWORD '{PASSWORD}' VALID UNTIL '2000-01-01'",
    "drv_login_nologin": f"NOLOGIN PASSWORD '{PASSWORD}'",
    "drv_login_ldap": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_unlisted": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_samehost": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_recreated": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_raced": f"LOGIN PASSWORD '{PASSWORD}'",
    "drv_login_limited": f"LOGIN PASSWORD '{PASSWORD}'",
}

RULES = """
host all drv_login_scram 127.0.0.1/32 scram-sha-256
host all drv_login_md5 127.0.0.1/32 md5
host all drv_login_md5_rule 127.0.0.1/32 md5
host all drv_login_md5_secret 127.0.0.1/32 scram-sha-256
host all drv_login_password 127.0.0.1/32 password
host all drv_login_reject 127.0.0.1/32 reject
host all drv_login_trust 127.0.0.1/32 trust
host all drv_login_nopassword 127.0.0.1/32 scram-sha-256
host all drv_login_missing 127.0.0.1/32 trust
host all drv_login_expired 127.0.0.1/32 scram-sha-256
host all drv_login_expired_trust 127.0.0.1/32 trust
host all drv_login_nologin 127.0.0.1/32 trust
host all drv_login_ldap 127.0.0.1/32 ldap ldapserver=nope ldapbasedn=dc=x
host all drv_login_samehost samehost scram-sha-256
host all drv_login_recreated 127.0.0.1/32 scram-sha-256
host all drv_login_raced 127.0.0.1/32 scram-sha-256
host all drv_login_limited 127.0.0.1/32 scram-sha-256
"""


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("http_login")
    serened = Serened(SERENED_BIN, datadir_root=str(root),
                      log_path=str(root / "serened.log"),
                      http=("api=test", "api=test&db=drv_login_limited"))
    serened.start()
    try:
        with psycopg.connect(serened.dsn(), autocommit=True) as conn:
            conn.execute("CREATE DATABASE drv_login_limited")
            for role, options in ROLES.items():
                conn.execute(f"CREATE ROLE {role} {options}")
                conn.execute(f"GRANT CONNECT ON DATABASE postgres TO {role}")
            conn.execute(f"SET hba = $rules${RULES}$rules$")
        yield serened
    finally:
        serened.stop()


def _session_user_as(server: Serened, authorization: str) -> tuple[int, str]:
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)
    try:
        conn.request("GET", "/test/session_user",
                     headers={"Authorization": authorization})
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        conn.close()


def _session_user(server: Serened, role: str, password: str,
                  scheme: str = "Basic") -> tuple[int, str]:
    credentials = base64.b64encode(f"{role}:{password}".encode()).decode()
    return _session_user_as(server, f"{scheme} {credentials}")


def _psql_login(server: Serened, role: str, password: str) -> bool:
    try:
        psycopg.connect(host="127.0.0.1", port=server.port, dbname="postgres",
                        user=role, password=password, connect_timeout=10,
                        sslmode="disable").close()
    except psycopg.OperationalError:
        return False
    return True


@pytest.mark.parametrize("scheme", ["Basic", "ApiKey", "Bearer"])
@pytest.mark.parametrize("role, password, allowed", [
    ("drv_login_scram", PASSWORD, True),
    ("drv_login_scram", "wrong", False),
    ("drv_login_md5", PASSWORD, True),
    ("drv_login_md5", "wrong", False),
    ("drv_login_md5_rule", PASSWORD, True),
    ("drv_login_md5_secret", PASSWORD, False),
    ("drv_login_reject", PASSWORD, False),
    ("drv_login_trust", "anything", True),
    ("drv_login_nopassword", "", False),
    ("drv_login_missing", PASSWORD, False),
    ("drv_login_expired", PASSWORD, False),
    ("drv_login_expired_trust", PASSWORD, True),
    ("drv_login_nologin", PASSWORD, False),
    ("drv_login_ldap", PASSWORD, False),
    ("drv_login_unlisted", PASSWORD, False),
    ("drv_login_samehost", PASSWORD, True),
    ("drv_login_samehost", "wrong", False),
    ("postgres", "", True),
])
def test_an_http_login_is_decided_as_a_psql_login(server, scheme, role,
                                                 password, allowed):
    assert _psql_login(server, role, password) == allowed
    expected = (200, role) if allowed else (401, '{"error":"unauthorized"}')
    assert _session_user(server, role, password, scheme) == expected


def test_a_password_rule_checks_the_password(server):
    assert _session_user(server, "drv_login_password", PASSWORD) == (
        200, "drv_login_password")
    assert _session_user(server, "drv_login_password", "wrong")[0] == 401


def test_a_kept_alive_login_follows_role_and_rule_changes(server):
    role = "drv_login_kept_alive"
    rule = f"host all {role} 127.0.0.1/32"
    credentials = base64.b64encode(f"{role}:{PASSWORD}".encode()).decode()
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)

    def get() -> tuple[int, str]:
        conn.request("GET", "/test/session_user",
                     headers={"Authorization": f"Basic {credentials}"})
        response = conn.getresponse()
        return response.status, response.read().decode()

    with psycopg.connect(server.dsn(), autocommit=True) as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{PASSWORD}'")
        admin.execute(f"GRANT CONNECT ON DATABASE postgres TO {role}")
        admin.execute(f"SET hba = $rules${RULES}{rule} scram-sha-256\n$rules$")
        try:
            assert get() == (200, role)
            admin.execute(f"ALTER ROLE {role} PASSWORD 'changed'")
            assert get()[0] == 401
            admin.execute(f"ALTER ROLE {role} PASSWORD '{PASSWORD}'")
            assert get() == (200, role)
            admin.execute(f"SET hba = $rules${RULES}{rule} reject\n$rules$")
            assert get()[0] == 401
            admin.execute(f"SET hba = $rules${RULES}{rule} scram-sha-256\n$rules$")
            assert get() == (200, role)
            until = datetime.now(timezone.utc) + timedelta(seconds=2)
            admin.execute(f"ALTER ROLE {role} VALID UNTIL '{until.isoformat()}'")
            assert get() == (200, role)
            time.sleep(max(0.0, (until - datetime.now(timezone.utc))
                           .total_seconds()) + 0.5)
            assert get()[0] == 401
        finally:
            conn.close()
            admin.execute(f"SET hba = $rules${RULES}$rules$")


def _get(conn: http.client.HTTPConnection, path: str, role: str,
         password: str) -> tuple[int, str]:
    credentials = base64.b64encode(f"{role}:{password}".encode()).decode()
    conn.request("GET", path, headers={"Authorization": f"Basic {credentials}"})
    response = conn.getresponse()
    return response.status, response.read().decode()


@pytest.mark.parametrize("role, password, system_user", [
    ("drv_login_scram", PASSWORD, "scram-sha-256:drv_login_scram"),
    ("drv_login_md5", PASSWORD, "md5:drv_login_md5"),
    ("drv_login_trust", "anything", "NULL"),
])
def test_system_user_names_the_rule_method_and_the_identity(server, role,
                                                            password,
                                                            system_user):
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)
    try:
        assert _get(conn, "/test/system_user", role, password) == (
            200, system_user)
    finally:
        conn.close()


def test_a_connection_forgets_a_login_whose_role_was_recreated(server):
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)
    try:
        assert _get(conn, "/test/session_user", "drv_login_recreated",
                    PASSWORD) == (200, "drv_login_recreated")
        with psycopg.connect(server.dsn(), autocommit=True) as admin:
            admin.execute(
                "REVOKE CONNECT ON DATABASE postgres FROM drv_login_recreated")
            admin.execute("DROP ROLE drv_login_recreated")
            admin.execute(
                "CREATE ROLE drv_login_recreated LOGIN PASSWORD 'other'")
            admin.execute(
                "GRANT CONNECT ON DATABASE postgres TO drv_login_recreated")
        assert _get(conn, "/test/session_user", "drv_login_recreated",
                    PASSWORD) == (401, '{"error":"unauthorized"}')
        assert _get(conn, "/test/session_user", "drv_login_recreated",
                    "other") == (200, "drv_login_recreated")
    finally:
        conn.close()


def _wait_parked(conn: psycopg.Connection, point: str) -> None:
    deadline = time.monotonic() + 30
    while True:
        try:
            conn.execute(f"SET sdb_faults = '-{point}:parked'")
            return
        except psycopg.Error:
            assert time.monotonic() < deadline, f"nothing parked at {point}"
            time.sleep(0.05)


@pytest.mark.faults
def test_a_request_refuses_a_role_recreated_after_its_login(server):
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)
    with psycopg.connect(server.dsn(), autocommit=True) as admin, \
            concurrent.futures.ThreadPoolExecutor(1) as pool:
        admin.execute("SET sdb_faults = 'pause_http_connection'")
        try:
            request = pool.submit(_get, conn, "/test/session_user",
                                  "drv_login_raced", PASSWORD)
            _wait_parked(admin, "pause_http_connection")
            admin.execute(
                "REVOKE CONNECT ON DATABASE postgres FROM drv_login_raced")
            admin.execute("DROP ROLE drv_login_raced")
            admin.execute("CREATE ROLE drv_login_raced LOGIN PASSWORD 'other'")
            admin.execute(
                "GRANT CONNECT ON DATABASE postgres TO drv_login_raced")
        finally:
            admin.execute("RESET sdb_faults")
        assert request.result(timeout=30)[0] == 500
    conn.close()


@pytest.mark.parametrize("limited, endpoint, role", [
    ("ROLE drv_login_limited", 0, "drv_login_limited"),
    ("DATABASE drv_login_limited", 1, "drv_login_scram"),
])
def test_a_refused_request_leaves_the_connection_limit(server, limited,
                                                       endpoint, role):
    first, refused, second = (
        http.client.HTTPConnection("127.0.0.1", server.http_ports[endpoint],
                                   timeout=30) for _ in range(3))

    def get(conn: http.client.HTTPConnection) -> tuple[int, str]:
        return _get(conn, "/test/session_user", role, PASSWORD)

    with psycopg.connect(server.dsn(), autocommit=True) as admin:
        try:
            admin.execute(f"ALTER {limited} CONNECTION LIMIT 1")
            assert get(first) == (200, role)
            assert get(refused)[0] == 500
            open_socket = refused.sock
            admin.execute(f"ALTER {limited} CONNECTION LIMIT 2")
            assert get(second) == (200, role)
            admin.execute(f"ALTER {limited} CONNECTION LIMIT 3")
            assert get(refused) == (200, role)
            assert refused.sock is open_socket
        finally:
            admin.execute(f"ALTER {limited} CONNECTION LIMIT -1")
            for conn in (first, refused, second):
                conn.close()


def _connect_http(server: Serened) -> http.client.HTTPConnection:
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)
    status, body = _get(conn, "/test/session_user", "postgres", "")
    if status != 200:
        raise ConnectionRefusedError(body)
    return conn


def _wait_alone(conn: psycopg.Connection) -> None:
    deadline = time.monotonic() + 30
    while conn.execute("SELECT count(*) FROM pg_stat_activity "
                       "WHERE pid <> pg_backend_pid()").fetchone() != (0,):
        assert time.monotonic() < deadline, "other sessions stay"
        time.sleep(0.05)


@pytest.mark.faults
@pytest.mark.parametrize("connect", [
    pytest.param(lambda server: psycopg.connect(server.dsn()), id="postgres"),
    pytest.param(_connect_http, id="http"),
])
def test_a_connection_over_max_connections_leaves_the_count(tmp_path, connect):
    with Serened(SERENED_BIN, datadir_root=str(tmp_path),
                 log_path=str(tmp_path / "serened.log"), http="api=test",
                 extra_args=["--max_connections=2"]) as server:
        server.start()
        with psycopg.connect(server.dsn(), autocommit=True) as admin:
            _wait_alone(admin)
            first = connect(server)
            admin.execute("SET sdb_faults = 'pause_session_end'")
            try:
                with pytest.raises(
                        (psycopg.OperationalError, ConnectionRefusedError),
                        match="too.many.connections"):
                    connect(server)
                _wait_parked(admin, "pause_session_end")
                first.close()
                _wait_alone(admin)
                connect(server).close()
            finally:
                admin.execute("RESET sdb_faults")


def _run_over_postgres(server: Serened, sql: str) -> None:
    with psycopg.connect(server.dsn(), autocommit=True) as conn:
        conn.execute(sql)


def _run_over_http(server: Serened, sql: str) -> None:
    conn = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=30)
    try:
        conn.request("POST", "/test/copy", body=sql, headers={
            "Authorization": "Basic " + base64.b64encode(b"postgres:").decode()})
        conn.getresponse()
    finally:
        conn.close()


@pytest.mark.faults
@pytest.mark.parametrize("run", [
    pytest.param(_run_over_postgres, id="postgres"),
    pytest.param(_run_over_http, id="http"),
])
def test_a_session_terminated_between_two_statements_does_not_begin_the_second(
        server, run):
    with psycopg.connect(server.dsn(), autocommit=True) as admin, \
            concurrent.futures.ThreadPoolExecutor(1) as pool:
        admin.execute("SET sdb_faults = 'pause_between_statements'")
        try:
            batch = pool.submit(run, server,
                                "SELECT 1; CREATE TABLE drv_login_ended(a INT)")
            _wait_parked(admin, "pause_between_statements")
            admin.execute("SELECT pg_terminate_backend(pid) "
                          "FROM pg_stat_activity WHERE pid <> pg_backend_pid()")
        finally:
            admin.execute("RESET sdb_faults")
        with pytest.raises((psycopg.OperationalError, ConnectionError)):
            batch.result(timeout=30)
        _wait_alone(admin)
        assert admin.execute("SELECT count(*) FROM pg_class "
                             "WHERE relname = 'drv_login_ended'").fetchone() == (0,)


@pytest.mark.parametrize("authorization", [
    "",
    "Digest drv_login_scram",
    "Basic !!!",
    "Basic " + base64.b64encode(b"drv_login_scram").decode(),
    "Basic " + base64.b64encode(f":{PASSWORD}".encode()).decode(),
    "Bearer opaque-token",
    "ApiKey " + base64.b64encode(b"drv_login_scram").decode(),
])
def test_a_malformed_authorization_is_refused(server, authorization):
    assert _session_user_as(server, authorization) == (
        401, '{"error":"unauthorized"}')


def test_an_api_without_logins_answers_anyone_and_runs_no_sql(tmp_path):
    serened = Serened(SERENED_BIN, datadir_root=str(tmp_path),
                      log_path=str(tmp_path / "serened.log"),
                      http=("api=test-open", "api=test"))
    serened.start()
    try:
        open_port, test_port = serened.http_ports

        def get(port: int, path: str) -> tuple[int, str]:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
            try:
                conn.request("GET", path)
                response = conn.getresponse()
                return response.status, response.read().decode()
            finally:
                conn.close()

        assert get(open_port, "/test/ping")[0] == 200
        assert get(test_port, "/test/ping")[0] == 401
        status, body = get(open_port, "/test/session_user")
        assert status == 500 and "postgres" not in body, body
    finally:
        serened.stop()
