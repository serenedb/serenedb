from __future__ import annotations

import base64
import functools
import hashlib
import os
import shutil
import socket
import ssl
import struct
import subprocess
import tempfile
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

SERENEDB_BIN = os.environ.get(
    "SDB_DRV_SERENEDB_BIN", str(Path(SERENED_BIN).with_name("serenedb")))

PASSWORD = "drv-pg-login-pw"
SASLPREP_PASSWORDS = {
    "drv_pg_login_nbsp": "pass" + chr(0xA0) + "word",
    "drv_pg_login_shy": "pa" + chr(0xAD) + "ss",
}
CERT = Path(__file__).resolve().parents[3] / "resources" / "ca.pem"

RULES = """
local all drv_pg_login_password password
hostssl all drv_pg_login_cert 127.0.0.1/32 scram-sha-256 clientcert=verify-ca
host all drv_pg_login_scram 127.0.0.1/32 scram-sha-256
host all drv_pg_login_nbsp 127.0.0.1/32 scram-sha-256
host all drv_pg_login_shy 127.0.0.1/32 scram-sha-256
host all drv_pg_login_md5 127.0.0.1/32 md5
host all drv_pg_login_password 127.0.0.1/32 password
host all drv_pg_login_radius 127.0.0.1/32 radius radiusservers=127.0.0.1 radiussecrets=secret
host all drv_pg_login_oauth 127.0.0.1/32 oauth issuer=https://issuer.invalid scope=openid
"""


class _Server(Serened):
    def __init__(self, socket_dir: str, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.socket_dir = socket_dir

    def argv(self):
        return [self.binary, self.datadir,
                f"--listen=postgres://{self.host}:{self.port}"
                f"?sslmode=prefer&cert={CERT}&key={CERT},"
                f"postgres://{self.socket_dir}?port=5432"]


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("pg_login")
    socket_dir = tempfile.mkdtemp(prefix="sdb-", dir="/tmp")
    serened = _Server(socket_dir, SERENED_BIN, datadir_root=str(root),
                      log_path=str(root / "serened.log"))
    serened.start()
    try:
        with psycopg.connect(serened.dsn(), autocommit=True) as conn:
            for role in ("drv_pg_login_scram", "drv_pg_login_password",
                         "drv_pg_login_radius", "drv_pg_login_oauth",
                         "drv_pg_login_cert"):
                conn.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{PASSWORD}'")
            for role, password in SASLPREP_PASSWORDS.items():
                conn.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{password}'")
            md5 = hashlib.md5(f"{PASSWORD}drv_pg_login_md5".encode()).hexdigest()
            conn.execute(
                f"CREATE ROLE drv_pg_login_md5 LOGIN PASSWORD 'md5{md5}'")
            conn.execute(f"SET hba = $rules${RULES}$rules$")
        yield serened
    finally:
        serened.stop()
        shutil.rmtree(socket_dir, ignore_errors=True)


class _Wire:
    def __init__(self, server: _Server, user: str, tls: bool = False,
                 unix: bool = False) -> None:
        if unix:
            self._sock = socket.socket(socket.AF_UNIX)
            self._sock.settimeout(30)
            self._sock.connect(f"{server.socket_dir}/.s.PGSQL.5432")
        else:
            self._sock = socket.create_connection(("127.0.0.1", server.port),
                                                  timeout=30)
        if tls:
            self._sock.sendall(struct.pack("!II", 8, 80877103))
            assert self._sock.recv(1) == b"S"
            context = ssl.create_default_context()
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
            self._sock = context.wrap_socket(self._sock)
        params = f"user\0{user}\0database\0postgres\0\0".encode()
        self._sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)

    def __enter__(self) -> _Wire:
        return self

    def __exit__(self, *_) -> None:
        self._sock.close()

    def _exact(self, n: int) -> bytes:
        data = b""
        while len(data) < n:
            chunk = self._sock.recv(n - len(data))
            assert chunk, "the server closed the connection"
            data += chunk
        return data

    def _read(self) -> tuple[bytes, bytes]:
        kind = self._exact(1)
        (length,) = struct.unpack("!I", self._exact(4))
        return kind, self._exact(length - 4)

    def request(self) -> tuple[int, bytes]:
        kind, body = self._read()
        assert kind == b"R", (kind, body)
        return struct.unpack("!I", body[:4])[0], body[4:]

    def error(self) -> tuple[str, str]:
        kind, body = self._read()
        assert kind == b"E", (kind, body)
        fields = {chr(f[0]): f[1:].decode() for f in body.split(b"\0") if f}
        return fields["C"], fields["M"]

    def send(self, kind: bytes, payload: bytes) -> None:
        self._sock.sendall(kind + struct.pack("!I", len(payload) + 4) + payload)


def _sasl(mechanism: bytes, data: bytes) -> bytes:
    return mechanism + b"\0" + struct.pack("!i", len(data)) + data


SCRAM_FIRST = _sasl(b"SCRAM-SHA-256", b"n,,n=,r=nonce")
NO_PROOF = base64.b64encode(bytes(32)).decode()


@pytest.mark.parametrize("message, error", [
    (_sasl(b"", b"n,,n=,r=nonce"),
     ("08P01", "malformed SASL initial response")),
    (_sasl(b"SCRAM-SHA-1", b"n,,n=,r=nonce"),
     ("08P01", "unsupported SASL mechanism: SCRAM-SHA-1")),
    (_sasl(b"SCRAM-SHA-256-PLUS", b"n,,n=,r=nonce"),
     ("08P01", "unsupported SASL mechanism: SCRAM-SHA-256-PLUS")),
    (_sasl(b"SCRAM-SHA-256", b"n=,r=nonce"),
     ("08P01", "malformed SCRAM message")),
    (_sasl(b"SCRAM-SHA-256", b"p=tls-server-end-point,,n=,r=nonce"),
     ("08P01", "unsupported SCRAM channel binding type")),
    (_sasl(b"SCRAM-SHA-256", b"q,,n=,r=nonce"),
     ("08P01", "malformed SCRAM channel binding flag")),
    (_sasl(b"SCRAM-SHA-256", b"n,a=drv_pg_login_scram,n=,r=nonce"),
     ("0A000", "authorization identity not supported")),
    (_sasl(b"SCRAM-SHA-256", b"n,,n="),
     ("08P01", "malformed SCRAM message")),
    (_sasl(b"SCRAM-SHA-256", b"n,,m=extension,n=,r=nonce"),
     ("0A000", "client requires an unsupported SCRAM extension")),
    (_sasl(b"SCRAM-SHA-256", b"n,,r=nonce"),
     ("08P01", "malformed SCRAM message")),
    (_sasl(b"SCRAM-SHA-256", b"n,,n=,x=1,r=nonce"),
     ("08P01", "malformed SCRAM message")),
    (_sasl(b"SCRAM-SHA-256", b"n,,n=,r=non\x7fce"),
     ("08P01", "non-printable characters in SCRAM nonce")),
    (_sasl(b"SCRAM-SHA-256", b"n,,n=,r=nonce,1=x"),
     ("08P01", "malformed SCRAM message")),
], ids=["no mechanism", "unknown mechanism", "plus without tls",
        "no gs2 header", "channel binding without plus", "unknown binding flag",
        "authorization identity", "no nonce", "mandatory extension",
        "no user name", "nonce after another attribute", "non-printable nonce",
        "malformed extension"])
def test_a_malformed_scram_first_message_is_refused(server, message, error):
    with _Wire(server, "drv_pg_login_scram") as wire:
        assert wire.request()[0] == 10
        wire.send(b"p", message)
        assert wire.error() == error


@pytest.mark.parametrize("first", [
    b"n,,n=ar=3Db,r=nonce",
    b"n,,n=,r=nonce,x=extension",
], ids=["user name holding r=", "extension"])
def test_the_client_nonce_is_the_attribute_after_the_user_name(server, first):
    with _Wire(server, "drv_pg_login_scram") as wire:
        assert wire.request()[0] == 10
        wire.send(b"p", _sasl(b"SCRAM-SHA-256", first))
        code, server_first = wire.request()
        assert code == 11
        nonce = dict(field.split("=", 1)
                     for field in server_first.decode().split(","))["r"]
        assert nonce.startswith("nonce") and len(nonce) > len("nonce")


def test_a_scram_login_over_tls_binds_the_channel(server):
    dsn = (f"host=127.0.0.1 port={server.port} user=drv_pg_login_scram "
           f"password={PASSWORD} dbname=postgres sslmode=require "
           "channel_binding=require")
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT current_user").fetchone() == (
            "drv_pg_login_scram",)


@pytest.mark.parametrize("role", sorted(SASLPREP_PASSWORDS))
def test_psql_logs_in_with_a_password_saslprep_changes(server, role):
    result = subprocess.run(
        ["psql", f"host=127.0.0.1 port={server.port} user={role} "
         "dbname=postgres", "-XAtc", "SELECT current_user"],
        capture_output=True, text=True, timeout=60,
        env={**os.environ, "PGPASSWORD": SASLPREP_PASSWORDS[role],
             "PGCONNECT_TIMEOUT": "10"})
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == role


@pytest.mark.parametrize("role", sorted(SASLPREP_PASSWORDS))
def test_the_postgres_client_logs_in_with_a_password_saslprep_changes(
        server, role):
    sql = (f"ATTACH 'host=127.0.0.1 port={server.port} dbname=postgres "
           f"user={role} password={SASLPREP_PASSWORDS[role]}' AS self "
           "(TYPE postgres); "
           "SELECT * FROM postgres_query('self', 'SELECT current_user')")
    result = subprocess.run(
        [SERENEDB_BIN, "shell", "-c", sql], capture_output=True, text=True,
        timeout=60, env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"})
    assert result.returncode == 0, result.stderr
    assert role in result.stdout


@pytest.mark.parametrize("message, error", [
    (_sasl(b"SCRAM-SHA-256-PLUS", b"n,,n=,r=nonce"),
     ("08P01", "SCRAM-SHA-256-PLUS selected without channel binding")),
    (_sasl(b"SCRAM-SHA-256", b"y,,n=,r=nonce"),
     ("08P01", "channel binding required")),
], ids=["plus without binding", "binding declined"])
def test_a_scram_exchange_over_tls_refuses_a_downgrade(server, message, error):
    with _Wire(server, "drv_pg_login_scram", tls=True) as wire:
        assert wire.request()[0] == 10
        wire.send(b"p", message)
        assert wire.error() == error


def test_a_client_certificate_rule_without_a_ca_is_refused(server):
    with _Wire(server, "drv_pg_login_cert", tls=True) as wire:
        assert wire.error() == (
            "F0000", "client certificates can only be checked if a root "
            "certificate store is available")


@pytest.mark.parametrize("final, error", [
    ("c=biws", ("08P01", "malformed SCRAM message")),
    ("c=biws,r=other,p=" + NO_PROOF, ("08P01", "SCRAM nonce mismatch")),
    ("c=Zm9v,r={nonce},p=" + NO_PROOF,
     ("08P01", "SCRAM channel binding check failed")),
    ("c=biws,r={nonce},p=AAAA", ("08P01", "malformed SCRAM proof")),
], ids=["no proof", "other nonce", "other channel binding", "short proof"])
def test_a_malformed_scram_final_message_is_refused(server, final, error):
    with _Wire(server, "drv_pg_login_scram") as wire:
        assert wire.request()[0] == 10
        wire.send(b"p", SCRAM_FIRST)
        code, server_first = wire.request()
        assert code == 11
        nonce = dict(field.split("=", 1)
                     for field in server_first.decode().split(","))["r"]
        wire.send(b"p", final.format(nonce=nonce).encode())
        assert wire.error() == error


@pytest.mark.parametrize("role, steps, what", [
    ("drv_pg_login_md5", [5], "password"),
    ("drv_pg_login_scram", [10, SCRAM_FIRST, 11], "SASL"),
    ("drv_pg_login_oauth", [10], "SASL"),
    ("drv_pg_login_oauth",
     [10, _sasl(b"OAUTHBEARER", b"n,,\x01auth=Bearer not-a-jwt\x01\x01"), 11],
     "SASL"),
], ids=["md5", "scram final", "oauth token", "oauth refusal"])
def test_a_query_inside_a_login_exchange_is_refused(server, role, steps, what):
    with _Wire(server, role) as wire:
        for step in steps:
            if isinstance(step, int):
                assert wire.request()[0] == step
            else:
                wire.send(b"p", step)
        wire.send(b"Q", b"SELECT 1\0")
        assert wire.error() == (
            "08P01", f"expected {what} response, got message type 81")


def test_a_query_at_the_password_prompt_is_refused(server):
    with _Wire(server, "drv_pg_login_password", unix=True) as wire:
        assert wire.request()[0] == 3
        wire.send(b"Q", b"SELECT 1\0")
        assert wire.error() == (
            "08P01", "expected password response, got message type 81")


@pytest.mark.parametrize("role", ["drv_pg_login_password", "drv_pg_login_radius"])
def test_a_cleartext_login_over_plain_tcp_is_refused(server, role):
    with _Wire(server, role) as wire:
        assert wire.error() == (
            "28000", "cleartext password authentication requires TLS")


def _connect(server, user="postgres", **parameters):
    return psycopg.connect(
        host="127.0.0.1", port=server.port, user=user, password=PASSWORD,
        dbname="postgres", autocommit=True, connect_timeout=10, **parameters)


def test_a_warning_does_not_refuse_a_login(own_server):
    role = "drv_pg_login_warned"
    with _connect(own_server) as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{PASSWORD}'")
        admin.execute(f"ALTER ROLE {role} SET default_tablespace = 'drv_missing'")
        admin.execute("SET logging_storage = 'memory'")
        admin.execute("SET warnings_as_errors = true")
        with pytest.raises(psycopg.Error,
                           match="there is no transaction in progress"):
            admin.execute("COMMIT")

        with _connect(own_server, role, client_encoding="LATIN1") as conn:
            assert conn.execute("SELECT 1").fetchone() == (1,)
        logged = [message for message, in admin.execute(
            "SELECT message FROM sdb_logs WHERE log_level = 'WARNING' "
            "ORDER BY timestamp")]
        assert len(logged) == 2, logged
        assert "default_tablespace" in logged[0], logged
        assert logged[1] == ('client_encoding "LATIN1" is not supported; '
                             'using "UTF8"'), logged


def test_a_login_passes_a_locked_configuration(own_server):
    role = "drv_pg_login_locked"
    connect = functools.partial(_connect, own_server)

    def values(conn, *names):
        return [conn.execute(f"SHOW {name}").fetchone()[0] for name in names]

    with connect() as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{PASSWORD}'")
        admin.execute(f"ALTER ROLE {role} SET extra_float_digits = 0")
        admin.execute(f"ALTER ROLE {role} SET progress_bar_time = 100")
        admin.execute(f"ALTER ROLE {role} SET login.note = 'stored'")
        admin.execute("SET GLOBAL lock_configuration = true")

    sent = ["statement_timeout", "application_name", "login.client"]
    with connect(application_name="drv_locked",
                 options="-c statement_timeout=5s -c login.client=sent") as conn:
        assert values(conn, *sent) == ["5s", "drv_locked", "sent"]
        for name in sent:
            with pytest.raises(psycopg.Error, match="the configuration has been locked"):
                conn.execute(f"SET {name} = '7'")
        conn.execute("RESET statement_timeout")
        conn.execute("RESET login.client")
        conn.execute("DISCARD ALL")
        assert values(conn, *sent) == ["5s", "drv_locked", "sent"]

    with connect(role, application_name="drv_locked") as conn:
        assert values(conn, "extra_float_digits", "progress_bar_time",
                      "login.note") == ["0", "100", "stored"]
    with pytest.raises(psycopg.OperationalError,
                       match='permission denied to set parameter "enable_progress_bar_print"'):
        connect(role, options="-c enable_progress_bar_print=true").close()
    with pytest.raises(psycopg.OperationalError,
                       match='parameter "lock_configuration" cannot be set locally'):
        connect(options="-c lock_configuration=false").close()

    result = subprocess.run(
        ["psql", f"host=127.0.0.1 port={own_server.port} user=postgres "
         "dbname=postgres", "-XAtc", "SHOW application_name"],
        capture_output=True, text=True, timeout=60,
        env={**os.environ, "PGCONNECT_TIMEOUT": "10"})
    assert (result.returncode, result.stdout.strip()) == (0, "psql"), result.stderr
