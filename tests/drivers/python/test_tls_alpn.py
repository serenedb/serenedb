from __future__ import annotations

import os
import socket
import ssl
import struct
from pathlib import Path

import psycopg
import pytest
from serened import Serened, reserve_port  # type: ignore[import-untyped]

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)
CERT = Path(__file__).resolve().parents[3] / "resources" / "ca.pem"
SSL_REQUEST = struct.pack("!II", 8, 80877103)
STARTUP_BODY = b"user\0postgres\0database\0postgres\0\0"
STARTUP = struct.pack("!II", len(STARTUP_BODY) + 8, 196608) + STARTUP_BODY
NO_APPLICATION_PROTOCOL = 120

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


class _Server(Serened):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.reserved.append(reserve_port())
        self.ports.append(self.reserved[-1].getsockname()[1])
        self.plain_port = self.ports[-1]

    def argv(self):
        return [self.binary, self.datadir,
                f"--listen=postgres://{self.host}:{self.port},"
                f"postgres://{self.host}:{self.plain_port}?sslmode=disable,"
                f"https://{self.host}:{self.http_port}?api=es",
                f"--tls_cert={CERT}", f"--tls_key={CERT}"]


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("tls_alpn")
    serened = _Server(SERENED_BIN, datadir_root=str(root),
                      log_path=str(root / "serened.log"), http="api=es")
    serened.start()
    try:
        yield serened
    finally:
        serened.stop()


def _client(protocols: list[str] | None) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    if protocols:
        context.set_alpn_protocols(protocols)
    return context


def _direct(port: int, protocols: list[str] | None) -> ssl.SSLSocket:
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    return _client(protocols).wrap_socket(sock)


def _after_ssl_request(port: int, protocols: list[str] | None) -> ssl.SSLSocket:
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    sock.sendall(SSL_REQUEST)
    assert sock.recv(1) == b"S"
    return _client(protocols).wrap_socket(sock)


def _alert(port: int, protocols: list[str], ssl_request: bool) -> int | None:
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        if ssl_request:
            sock.sendall(SSL_REQUEST)
            assert sock.recv(1) == b"S"
        incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
        tls = _client(protocols).wrap_bio(incoming, outgoing)
        with pytest.raises(ssl.SSLWantReadError):
            tls.do_handshake()
        sock.sendall(outgoing.read())
        record = b""
        while len(record) < 7:
            data = sock.recv(7 - len(record))
            if not data:
                break
            record += data
    if len(record) == 7 and record[0] == 0x15 and record[5] == 2:
        return record[6]
    return None


def _ready(tls: ssl.SSLSocket) -> bool:
    tls.sendall(STARTUP)
    received = b""
    while True:
        try:
            data = tls.recv(65536)
        except (ssl.SSLError, ConnectionError):
            return False
        if not data:
            return False
        received += data
        while len(received) >= 5:
            (length,) = struct.unpack("!I", received[1:5])
            if len(received) < length + 1:
                break
            if received[:1] == b"Z":
                return True
            received = received[length + 1:]


def test_libpq_starts_tls_directly(server):
    dsn = (f"host=127.0.0.1 port={server.port} user=postgres dbname=postgres "
           "sslmode=require sslnegotiation=direct")
    with psycopg.connect(dsn) as conn:
        assert conn.execute(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
        ).fetchone() == (True,)


def test_direct_tls_has_to_name_postgresql(server):
    with _direct(server.port, ["postgresql"]) as tls:
        assert tls.selected_alpn_protocol() == "postgresql"
        assert _ready(tls)
    with _direct(server.port, None) as tls:
        assert not _ready(tls)
    assert _alert(server.port, ["http/1.1"],
                  ssl_request=False) == NO_APPLICATION_PROTOCOL


def test_tls_after_ssl_request_may_leave_out_alpn(server):
    with _after_ssl_request(server.port, None) as tls:
        assert tls.selected_alpn_protocol() is None
        assert _ready(tls)
    with _after_ssl_request(server.port, ["http/1.1", "postgresql"]) as tls:
        assert tls.selected_alpn_protocol() == "postgresql"
        assert _ready(tls)
    assert _alert(server.port, ["http/1.1"],
                  ssl_request=True) == NO_APPLICATION_PROTOCOL


def test_an_endpoint_without_tls_refuses_direct_tls(server):
    with pytest.raises(OSError):
        _direct(server.plain_port, ["postgresql"])
    socket.create_connection(("127.0.0.1", server.plain_port), timeout=10).close()
    dsn = (f"host=127.0.0.1 port={server.plain_port} user=postgres "
           "dbname=postgres sslmode=disable")
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)


def test_https_serves_http_1_1(server):
    assert _alert(server.http_port, ["h2"],
                  ssl_request=False) == NO_APPLICATION_PROTOCOL
    with _direct(server.http_port, ["h2", "http/1.1"]) as tls:
        assert tls.selected_alpn_protocol() == "http/1.1"
        tls.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        assert tls.recv(65536).startswith(b"HTTP/1.1 ")


class _VerifyingServer(_Server):
    def argv(self):
        return [*super().argv(), f"--tls_ca={CERT}"]


def test_a_tls_1_2_session_resumes_where_client_certificates_are_asked(tmp_path):
    serened = _VerifyingServer(SERENED_BIN, datadir_root=str(tmp_path),
                               log_path=str(tmp_path / "serened.log"),
                               http="api=es")
    serened.start()
    try:
        context = _client(["http/1.1"])
        context.maximum_version = ssl.TLSVersion.TLSv1_2
        session = None
        reused = []
        for _ in range(2):
            with socket.create_connection(("127.0.0.1", serened.http_port),
                                          timeout=10) as sock:
                with context.wrap_socket(sock, session=session) as tls:
                    tls.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    assert tls.recv(65536).startswith(b"HTTP/1.1 ")
                    session = tls.session
                    reused.append(tls.session_reused)
        assert reused == [False, True]
    finally:
        serened.stop()
