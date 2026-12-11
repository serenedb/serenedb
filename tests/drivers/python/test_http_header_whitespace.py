from __future__ import annotations

import os
import socket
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

TOKEN = "header-whitespace-token"


@pytest.fixture(scope="module")
def http_port(tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp("http_header_whitespace")
    with Serened(SERENED_BIN, datadir_root=str(tmp_path),
                 log_path=str(tmp_path / "serened.log"), http="api=test",
                 extra_args=[f"--auth_bearer_token={TOKEN}"]) as server:
        server.start()
        yield server.http_port


def status_line(port, head):
    with socket.create_connection(("127.0.0.1", port), timeout=30) as sock:
        sock.sendall(head.encode())
        received = b""
        while b"\r\n" not in received:
            chunk = sock.recv(4096)
            if not chunk:
                break
            received += chunk
    return received.split(b"\r\n")[0].decode()


@pytest.mark.parametrize("expect", ["100-continue", "100-continue ",
                                    "100-continue\t", " \t100-continue \t "])
def test_whitespace_around_an_expectation_is_not_part_of_it(http_port, expect):
    head = ("POST /test/echo HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            f"Authorization: Bearer {TOKEN}\r\nContent-Length: 2\r\n"
            f"Expect: {expect}\r\n\r\n")
    assert status_line(http_port, head) == "HTTP/1.1 100 Continue"


@pytest.mark.parametrize("suffix", ["", " ", "\t", " \t "])
def test_whitespace_after_a_bearer_token_is_not_part_of_it(http_port, suffix):
    head = ("GET /test/ping HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            f"Authorization: Bearer {TOKEN}{suffix}\r\n\r\n")
    assert status_line(http_port, head) == "HTTP/1.1 200 OK"
