from __future__ import annotations

import os
import select
import socket
import ssl
import struct
import time
from pathlib import Path

import psycopg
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
        listen = f"postgres://{self.host}:{self.port}"
        for params, port in zip(self.http, self.http_ports):
            listen += f",https://{self.host}:{port}?{params}"
        return [self.binary, self.datadir, f"--listen={listen}",
                f"--tls_cert={CERT}", f"--tls_key={CERT}", *self.extra_args]


def _serve(root: Path, *extra_args: str, http: str | None = "api=es"):
    serened = _Server(SERENED_BIN, datadir_root=str(root),
                      log_path=str(root / "serened.log"), http=http,
                      extra_args=extra_args)
    serened.start()
    try:
        yield serened
    finally:
        serened.stop()


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    yield from _serve(tmp_path_factory.mktemp("tls_pipeline"))


@pytest.fixture()
def own_tls_server(tmp_path):
    yield from _serve(tmp_path)


@pytest.fixture()
def own_tls_server_two_io_threads(tmp_path):
    yield from _serve(tmp_path, "--io_threads=2", http=None)


def _client_context() -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


class _Tls:
    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()
        self._tls = _client_context().wrap_bio(self._incoming, self._outgoing)
        while True:
            try:
                self._tls.do_handshake()
                break
            except ssl.SSLWantReadError:
                self._flush()
                self._fill()
        self._flush()

    @property
    def session(self) -> ssl.SSLSession:
        return self._tls.session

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


class _EightKbPerWakeup:
    def __init__(self, tls: ssl.SSLSocket) -> None:
        self._tls = tls

    def write(self, *records: bytes) -> None:
        self._tls.sendall(b"".join(records))

    def read(self) -> bytes:
        readable, _, _ = select.select([self._tls], [], [], 10)
        assert readable, f"no more data comes, {self._tls.pending()} bytes are unread"
        data = self._tls.recv(8192)
        assert data, "the server closed the connection"
        return data


class _Plain:
    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock

    def write(self, *records: bytes) -> None:
        self._sock.sendall(b"".join(records))

    def read(self) -> bytes:
        data = self._sock.recv(65536)
        assert data, "the server closed the connection"
        return data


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


@pytest.mark.faults
def test_tls_starts_after_the_read_of_its_request_has_completed(
        own_tls_server_two_io_threads):
    server = own_tls_server_two_io_threads
    with psycopg.connect(server.dsn(), sslmode="disable", autocommit=True) as control:
        with socket.create_connection(("127.0.0.1", server.port), timeout=10) as sock:
            time.sleep(0.3)
            control.execute("SET GLOBAL sdb_faults='pause_recv_committed'")
            sock.sendall(struct.pack("!II", 8, 80877103))
            assert sock.recv(1) == b"S"
            time.sleep(0.3)
            control.execute("SET GLOBAL sdb_faults='pause_recv_committed:release'")
            tls = _Tls(sock)
            params = b"user\0postgres\0database\0postgres\0\0"
            tls.write(struct.pack("!II", len(params) + 8, 196608) + params)
            rest = _ready_for_query(tls, b"", 1)
            tls.write(_message(b"Q", b"SELECT 1\0"))
            _ready_for_query(tls, rest, 1)


@pytest.mark.faults
def test_a_connection_whose_tls_cannot_start_is_closed(own_tls_server):
    server = own_tls_server
    with psycopg.connect(server.dsn(), sslmode="disable", autocommit=True) as control:
        control.execute("SET GLOBAL sdb_faults='ssl_new_fails'")
        with socket.create_connection(("127.0.0.1", server.port), timeout=10) as sock:
            sock.sendall(struct.pack("!II", 8, 80877103))
            assert sock.recv(1) == b"S"
            assert sock.recv(1) == b""
        control.execute("RESET GLOBAL sdb_faults")
    with psycopg.connect(server.dsn(), sslmode="require") as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)


def test_session_tickets_go_to_https_clients_only(server):
    with socket.create_connection(("127.0.0.1", server.port), timeout=10) as sock:
        sock.sendall(struct.pack("!II", 8, 80877103))
        assert sock.recv(1) == b"S"
        tls = _Tls(sock)
        params = b"user\0postgres\0database\0postgres\0\0"
        tls.write(struct.pack("!II", len(params) + 8, 196608) + params)
        _ready_for_query(tls, b"", 1)
        assert not tls.session.has_ticket
    with socket.create_connection(("127.0.0.1", server.http_port), timeout=10) as sock:
        tls = _Tls(sock)
        tls.write(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        assert b"HTTP/1.1 " in tls.read()
        assert tls.session.has_ticket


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


def test_a_client_that_reads_8_kb_per_wakeup_gets_whole_results(server):
    with socket.create_connection(("127.0.0.1", server.port), timeout=10) as sock:
        sock.sendall(struct.pack("!II", 8, 80877103))
        assert sock.recv(1) == b"S"
        with _client_context().wrap_socket(sock) as connection:
            tls = _EightKbPerWakeup(connection)
            params = b"user\0postgres\0database\0postgres\0\0"
            tls.write(struct.pack("!II", len(params) + 8, 196608) + params)
            rest = _ready_for_query(tls, b"", 1)
            for size, count in ((100, 1), (8192, 3), (9000, 3), (9000, 100),
                                (20000, 1), (100000, 2)):
                query = f"SELECT repeat('x', {size}) FROM generate_series(1, {count})"
                tls.write(_message(b"Q", query.encode() + b"\0"))
                rows, rest = _rows(tls, rest)
                assert rows == count


def _pipelined_results_arrive_whole(server) -> None:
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


def test_drives_that_start_behind_unsent_results_send_them_all(server):
    _pipelined_results_arrive_whole(server)


def _last_row(stream, buffer: bytes) -> tuple[list[bytes], bytes]:
    row: list[bytes] = []
    data = bytearray(buffer)
    while True:
        at = 0
        while len(data) - at >= 5:
            (length,) = struct.unpack_from("!I", data, at + 1)
            if len(data) - at < length + 1:
                break
            kind = data[at]
            body = bytes(data[at + 5:at + 1 + length])
            at += length + 1
            assert kind != ord("E"), body
            if kind == ord("D"):
                (columns,) = struct.unpack_from("!H", body, 0)
                row, pos = [], 2
                for _ in range(columns):
                    (size,) = struct.unpack_from("!i", body, pos)
                    row.append(body[pos + 4:pos + 4 + size])
                    pos += 4 + size
            elif kind == ord("Z"):
                return row, bytes(data[at:])
        del data[:at]
        data += stream.read()


def _in_pieces(messages: list[bytes]):
    for message in messages:
        for at in range(0, len(message), 1 << 17):
            yield message[at:at + (1 << 17)]
    yield _message(b"c", b"")


def _mostly_at_once(messages: list[bytes]):
    for message in messages:
        cut = len(message) * 9 // 10
        yield message[:cut]
        yield message[cut:]
    yield _message(b"c", b"")


def _header_then_burst(messages: list[bytes]):
    for message in messages:
        yield message[:1 << 16]
        yield message[1 << 16:(1 << 16) + (600 << 10)]
        yield message[(1 << 16) + (600 << 10):]
    yield _message(b"c", b"")


def _rest_at_once(messages: list[bytes]):
    yield messages[0][:1 << 16]
    yield messages[0][1 << 16:1 << 17]
    yield messages[0][1 << 17:] + b"".join(messages[1:]) + _message(b"c", b"")


@pytest.mark.parametrize(
    "pieces", [_in_pieces, _mostly_at_once, _header_then_burst, _rest_at_once],
    ids=["in_pieces", "mostly_at_once", "header_then_burst", "rest_at_once"])
@pytest.mark.parametrize("tls", [False, True], ids=["plain", "tls"])
def test_copy_messages_larger_than_a_read_end_the_copy(server, tls, pieces):
    _copy_large_messages(server, tls, pieces)


@pytest.mark.parametrize("tls", [False, True], ids=["plain", "tls"])
def test_streamed_copies_take_the_next_query(server, tls):
    sock = socket.create_connection(("127.0.0.1", server.port), timeout=30)
    with sock:
        if tls:
            sock.sendall(struct.pack("!II", 8, 80877103))
            assert sock.recv(1) == b"S"
            stream = _Tls(sock)
        else:
            stream = _Plain(sock)
        params = b"user\0postgres\0database\0postgres\0\0"
        stream.write(struct.pack("!II", len(params) + 8, 196608) + params)
        rest = _ready_for_query(stream, b"", 1)
        table = f"streamed_copy_{'tls' if tls else 'plain'}"
        stream.write(_message(b"Q", f"CREATE TABLE {table}(a BIGINT)\0".encode()))
        rest = _ready_for_query(stream, rest, 1)
        lines = b"".join(b"%d\n" % i for i in range(150000))
        message = _message(b"d", lines[:lines.rindex(b"\n", 0, 1 << 20) + 1])
        count = message.count(b"\n")
        for _ in range(5):
            stream.write(_message(b"Q", f"TRUNCATE {table}\0".encode()))
            rest = _ready_for_query(stream, rest, 1)
            stream.write(_message(b"Q", f"COPY {table} FROM STDIN\0".encode()),
                         *([message] * 64), _message(b"c", b""))
            rest = _ready_for_query(stream, rest, 1)
            stream.write(_message(b"Q", f"SELECT count(*) FROM {table}\0".encode()))
            row, rest = _last_row(stream, rest)
            assert row == [str(count * 64).encode()]


@pytest.mark.faults
@pytest.mark.parametrize("tls", [False, True], ids=["plain", "tls"])
def test_copies_the_session_reads_to_the_end_take_the_next_query(own_tls_server,
                                                                 tls):
    with psycopg.connect(host="127.0.0.1", port=own_tls_server.port,
                         user="postgres", dbname="postgres",
                         autocommit=True) as conn:
        conn.execute("SET GLOBAL sdb_faults='recv_read_ahead_off'")
    _copy_large_messages(own_tls_server, tls, _rest_at_once)


def _copy_large_messages(server, tls, pieces) -> None:
    sock = socket.create_connection(("127.0.0.1", server.port), timeout=30)
    with sock:
        if tls:
            sock.sendall(struct.pack("!II", 8, 80877103))
            assert sock.recv(1) == b"S"
            stream = _Tls(sock)
        else:
            stream = _Plain(sock)
        params = b"user\0postgres\0database\0postgres\0\0"
        stream.write(struct.pack("!II", len(params) + 8, 196608) + params)
        rest = _ready_for_query(stream, b"", 1)
        table = f"large_copy_{'tls' if tls else 'plain'}_{pieces.__name__[1:]}"
        stream.write(_message(b"Q", f"CREATE TABLE {table}(a BIGINT)\0".encode()))
        rest = _ready_for_query(stream, rest, 1)
        lines = b"".join(b"%d\n" % i for i in range(400000))
        messages = []
        at = 0
        while at < len(lines):
            end = min(len(lines), at + (1 << 20))
            if end < len(lines):
                end = lines.rindex(b"\n", at, end) + 1
            messages.append(_message(b"d", lines[at:end]))
            at = end
        stream.write(_message(b"Q", f"COPY {table} FROM STDIN\0".encode()))
        for piece in pieces(messages):
            time.sleep(0.02)
            stream.write(piece)
        rest = _ready_for_query(stream, rest, 1)
        stream.write(_message(b"Q", f"SELECT count(*), sum(a) FROM {table}\0".encode()))
        row, _ = _last_row(stream, rest)
        assert row == [b"400000", b"79999800000"]


@pytest.mark.faults
def test_reads_the_io_thread_leaves_to_the_session_arrive_whole(own_tls_server):
    with psycopg.connect(host="127.0.0.1", port=own_tls_server.port,
                         user="postgres", dbname="postgres", sslmode="require",
                         autocommit=True) as conn:
        conn.execute("SET GLOBAL sdb_faults='tls_decrypt_contended'")
        conn.execute("CREATE TABLE t(a BIGINT, b BIGINT)")
        rows = b"".join(b"%d,%d\n" % (i, i * 2) for i in range(200000))
        with conn.cursor().copy("COPY t FROM STDIN (FORMAT csv)") as copy:
            for at in range(0, len(rows), 65536):
                copy.write(rows[at:at + 65536])
        assert conn.execute("SELECT count(*), sum(a), sum(b) FROM t").fetchone() == (
            200000, 19999900000, 39999800000)
    _pipelined_results_arrive_whole(own_tls_server)
