from __future__ import annotations

import os
import shutil
import socket
import ssl
import struct
import subprocess
from pathlib import Path

import psycopg
import pytest
from serened import Serened  # type: ignore[import-untyped]

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)
SSL_REQUEST = struct.pack("!II", 8, 80877103)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


class _Server(Serened):
    def __init__(self, *args, tls_dir: Path, **kwargs):
        super().__init__(*args, **kwargs)
        self.tls_dir = tls_dir

    def argv(self):
        return [self.binary, self.datadir,
                f"--listen=postgres://{self.host}:{self.port},"
                f"https://{self.host}:{self.http_port}?api=es",
                f"--tls_cert={self.tls_dir / 'server.crt'}",
                f"--tls_key={self.tls_dir / 'server.key'}"]


def _certificate(directory: Path, name: str) -> tuple[Path, Path]:
    cert = directory / f"{name}.crt"
    key = directory / f"{name}.key"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "ec",
         "-pkeyopt", "ec_paramgen_curve:prime256v1", "-noenc", "-days", "1",
         "-subj", f"/CN={name}", "-keyout", str(key), "-out", str(cert)],
        check=True, capture_output=True)
    return cert, key


def _install(tls_dir: Path, cert: Path, key: Path) -> None:
    shutil.copyfile(cert, tls_dir / "server.crt")
    shutil.copyfile(key, tls_dir / "server.key")


def _der(cert: Path) -> bytes:
    return ssl.PEM_cert_to_DER_cert(cert.read_text())


def _served(port: int, ssl_request: bool) -> bytes:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        if ssl_request:
            sock.sendall(SSL_REQUEST)
            assert sock.recv(1) == b"S"
        with context.wrap_socket(sock) as tls:
            return tls.getpeercert(binary_form=True)


def test_pg_reload_conf_serves_a_renewed_certificate(tmp_path):
    first = _certificate(tmp_path, "first")
    second = _certificate(tmp_path, "second")
    tls_dir = tmp_path / "tls"
    tls_dir.mkdir()
    _install(tls_dir, *first)
    server = _Server(SERENED_BIN, datadir_root=str(tmp_path),
                     log_path=str(tmp_path / "serened.log"), http="api=es",
                     tls_dir=tls_dir)
    server.start()
    try:
        assert _served(server.port, ssl_request=True) == _der(first[0])
        assert _served(server.http_port, ssl_request=False) == _der(first[0])
        with psycopg.connect(server.dsn() + " sslmode=require",
                             autocommit=True) as conn:
            notices: list[str] = []
            conn.add_notice_handler(
                lambda diag: notices.append(diag.message_primary or ""))

            _install(tls_dir, *second)
            conn.execute("SELECT pg_reload_conf()")
            assert not notices
            assert _served(server.port, ssl_request=True) == _der(second[0])
            assert _served(server.http_port, ssl_request=False) == _der(second[0])
            assert conn.execute("SELECT 1").fetchone() == (1,)

            (tls_dir / "server.crt").write_text("not a certificate\n")
            conn.execute("SELECT pg_reload_conf()")
            assert len(notices) == 2
            assert all("SSL configuration was not reloaded: could not load "
                       f"server certificate file \"{tls_dir / 'server.crt'}\""
                       in notice for notice in notices)
            assert _served(server.port, ssl_request=True) == _der(second[0])
            assert _served(server.http_port, ssl_request=False) == _der(second[0])
    finally:
        server.stop()
