from __future__ import annotations

import os
import socket
import ssl
import struct
import time
from pathlib import Path

import pytest
from serened import Serened  # type: ignore[import-untyped]

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)
CERT = Path(__file__).resolve().parents[3] / "resources" / "ca.pem"

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


class _Server(Serened):
    def argv(self):
        return [self.binary, self.datadir,
                f"--listen=postgres://{self.host}:{self.port},"
                f"https://{self.host}:{self.http_port}?api=es",
                f"--tls_cert={CERT}", f"--tls_key={CERT}"]


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    root = tmp_path_factory.mktemp("tls_pipeline")
    serened = _Server(SERENED_BIN, datadir_root=str(root),
                      log_path=str(root / "serened.log"), http="api=es")
    serened.start()
    try:
        yield serened
    finally:
        serened.stop()


class _Tls:
    def __init__(self, sock: socket.socket) -> None:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        self._sock = sock
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()
        self._tls = context.wrap_bio(self._incoming, self._outgoing)
        while True:
            try:
                self._tls.do_handshake()
                break
            except ssl.SSLWantReadError:
                self._flush()
                self._fill()
        self._flush()

    def write(self, *records: bytes) -> None:
        for record in records:
            self._tls.write(record)
        self._flush()

    def read(self) -> bytes:
        data = b""
        while True:
            try:
                data += self._tls.read(65536)
            except ssl.SSLWantReadError:
                if data:
                    return data
                self._fill()

    def _flush(self) -> None:
        data = self._outgoing.read()
        if data:
            self._sock.sendall(data)

    def _fill(self) -> None:
        data = self._sock.recv(65536)
        assert data, "the server closed the connection"
        self._incoming.write(data)


def _message(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload) + 4) + payload


def _ready_for_query(tls: _Tls, buffer: bytes, count: int) -> bytes:
    seen = 0
    while True:
        while len(buffer) >= 5:
            (length,) = struct.unpack("!I", buffer[1:5])
            if len(buffer) < length + 1:
                break
            seen += buffer[:1] == b"Z"
            buffer = buffer[length + 1:]
            if seen == count:
                return buffer
        buffer += tls.read()


def test_pipelined_queries_whose_records_arrive_together_are_all_answered(server):
    with socket.create_connection(("127.0.0.1", server.port), timeout=10) as sock:
        sock.sendall(struct.pack("!II", 8, 80877103))
        assert sock.recv(1) == b"S"
        tls = _Tls(sock)
        params = b"user\0postgres\0database\0postgres\0\0"
        tls.write(struct.pack("!II", len(params) + 8, 196608) + params)
        rest = _ready_for_query(tls, b"", 1)
        tls.write(_message(b"Q", b"SELECT 1\0"), _message(b"Q", b"SELECT 2\0"))
        _ready_for_query(tls, rest, 2)


def test_pipelined_requests_whose_records_arrive_together_are_all_answered(server):
    with socket.create_connection(("127.0.0.1", server.http_port), timeout=10) as sock:
        tls = _Tls(sock)
        request = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"
        tls.write(request, request)
        received = b""
        while received.count(b"HTTP/1.1 ") < 2:
            received += tls.read()


def _rows(tls: _Tls, buffer: bytes, pause: float = 0) -> tuple[int, bytes]:
    rows = 0
    data = bytearray(buffer)
    while True:
        time.sleep(pause)
        at = 0
        while len(data) - at >= 5:
            (length,) = struct.unpack_from("!I", data, at + 1)
            if len(data) - at < length + 1:
                break
            kind = data[at]
            at += length + 1
            if kind == ord("D"):
                rows += 1
            elif kind == ord("Z"):
                return rows, bytes(data[at:])
        del data[:at]
        data += tls.read()


def _slow_reader(server) -> tuple[socket.socket, _Tls, bytes]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.settimeout(60)
    sock.connect(("127.0.0.1", server.port))
    sock.sendall(struct.pack("!II", 8, 80877103))
    assert sock.recv(1) == b"S"
    tls = _Tls(sock)
    params = b"user\0postgres\0database\0postgres\0\0"
    tls.write(struct.pack("!II", len(params) + 8, 196608) + params)
    return sock, tls, _ready_for_query(tls, b"", 1)


def test_a_large_result_to_a_slow_reader_arrives_whole(server):
    sock, tls, rest = _slow_reader(server)
    with sock:
        tls.write(_message(
            b"Q", b"SELECT repeat('x', 1000) FROM generate_series(1, 10000)\0"))
        assert _rows(tls, rest)[0] == 10000


def test_drives_that_start_behind_unsent_results_send_them_all(server):
    sock, tls, rest = _slow_reader(server)
    with sock:
        small = _message(b"Q", b"SELECT repeat('x', 1000) FROM generate_series(1, 60)\0")
        tls.write(*([small] * 40), _message(
            b"Q", b"SELECT repeat('x', 1000) FROM generate_series(1, 10000)\0"))
        counts = []
        buffer = rest
        while len(counts) < 41:
            rows, buffer = _rows(tls, buffer, pause=0.0005)
            counts.append(rows)
        assert counts == [60] * 40 + [10000]
