from __future__ import annotations

import base64
import http.client
import os
import socket
import time
from pathlib import Path

import pytest
from serened import Serened

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)

AUTH = "Basic " + base64.b64encode(b"postgres:").decode()


def serve(tmp_path, *options):
    with Serened(SERENED_BIN, datadir_root=str(tmp_path),
                 log_path=str(tmp_path / "serened.log"), http="api=test",
                 extra_args=options) as server:
        server.start()
        yield server.http_port


@pytest.fixture()
def http_port(tmp_path):
    yield from serve(tmp_path, "--http_body_timeout=1s",
                     "--idle_session_timeout=1s")


@pytest.fixture()
def http_port_idle_for_long(tmp_path):
    yield from serve(tmp_path, "--http_body_timeout=1s",
                     "--idle_session_timeout=10m")


def test_a_response_read_slower_than_the_timeouts_arrives_whole(http_port):
    size = 64 << 20
    conn = http.client.HTTPConnection("127.0.0.1", http_port, timeout=120)
    try:
        conn.request("GET", f"/test/bytes?n={size}",
                     headers={"Authorization": AUTH})
        response = conn.getresponse()
        assert response.status == 200
        time.sleep(3)
        assert len(response.read()) == size
        conn.request("GET", "/test/ping", headers={"Authorization": AUTH})
        response = conn.getresponse()
        assert response.status == 200
        assert response.read() == b"pong"
    finally:
        conn.close()


def echo_head(length):
    return (f"POST /test/echo HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            f"Authorization: {AUTH}\r\nContent-Length: {length}\r\n\r\n").encode()


def test_a_request_whose_body_stalls_past_the_body_timeout_is_cut_off(http_port):
    with socket.create_connection(("127.0.0.1", http_port), timeout=30) as sock:
        sock.sendall(echo_head(100) + b"x" * 10)
        start = time.monotonic()
        received = b""
        while chunk := sock.recv(4096):
            received += chunk
        assert time.monotonic() - start >= 0.9
        assert b" 200 " not in received


def test_the_body_timeout_holds_on_a_connection_that_may_idle_longer(http_port_idle_for_long):
    with socket.create_connection(("127.0.0.1", http_port_idle_for_long), timeout=30) as sock:
        sock.sendall(echo_head(2) + b"ok")
        response = http.client.HTTPResponse(sock)
        response.begin()
        assert response.read() == b"ok"
        time.sleep(0.2)
        sock.sendall(echo_head(100) + b"x" * 10)
        received = b""
        while chunk := sock.recv(4096):
            received += chunk
        assert b" 200 " not in received


def test_a_body_slower_than_the_body_timeout_in_total_arrives_whole(http_port):
    body = b"0123456789"
    with socket.create_connection(("127.0.0.1", http_port), timeout=30) as sock:
        sock.sendall(echo_head(len(body)))
        for byte in body:
            time.sleep(0.3)
            sock.sendall(bytes([byte]))
        response = http.client.HTTPResponse(sock)
        response.begin()
        assert response.status == 200
        assert response.read() == body
