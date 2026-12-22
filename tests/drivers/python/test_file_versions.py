"""Files a web server replaces under the file cache: what the server sends about a
version (an ETag, only a Last-Modified, nothing) decides what SereneDB can tell
about it and how many requests that takes.
"""

from __future__ import annotations

import time
from collections.abc import Iterator

import psycopg
import pytest
from fake_store import FakeStore, Handler, byte_range, http_date
from test_tablespaces import _Server, pytestmark  # noqa: F401


class _WebHandler(Handler):
    fake: Web

    def do_HEAD(self) -> None:
        self._answer()

    def do_GET(self) -> None:
        self._answer()

    def _answer(self) -> None:
        self.fake.count(self.command)
        with self.fake.lock:
            file = self.fake.files.get(self.path.lstrip("/"))
        if file is None:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body, headers = file
        ranged = self.headers.get("Range")
        part = byte_range(ranged, body) if ranged else None
        self.send_response(206 if part else 200)
        self.send_header("Accept-Ranges", "bytes")
        for name, value in headers.items():
            self.send_header(name, value)
        if part:
            body = part[0]
            self.send_header("Content-Range", part[1])
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self._send_body(body, False, None)


class Web(FakeStore):
    def __init__(self) -> None:
        super().__init__(_WebHandler)
        self.files: dict[str, tuple[bytes, dict[str, str]]] = {}

    def put(self, name: str, body: bytes, modified: float) -> str:
        headers = {"Last-Modified": http_date(modified)}
        with self.lock:
            self.files[name] = (body, headers)
        return f"http://127.0.0.1:{self.server.server_address[1]}/{name}"

    def taken(self) -> dict[str, int]:
        with self.lock:
            requests = dict(self.requests)
            self.requests.clear()
        return requests


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Server]:
    server = _Server(tmp_path_factory.mktemp("serened") / "data")
    try:
        assert server.wait_ready(), server.output()
        yield server
    finally:
        server.stop()


@pytest.fixture
def conn(server: _Server) -> Iterator[psycopg.Connection]:
    with server.connect() as conn:
        yield conn


@pytest.fixture
def web() -> Iterator[Web]:
    with Web() as web:
        yield web


def test_a_file_replaced_in_the_second_it_was_cached_is_read_again(
        web: Web, conn: psycopg.Connection) -> None:
    changed = int(time.time()) - 3
    url = web.put("n.csv", b"n\n1\n", modified=changed)
    query = f"SELECT n FROM read_csv('{url}')"
    assert conn.execute(query).fetchall() == [(1,)]
    assert time.time() < changed + 10
    web.put("n.csv", b"n\n2\n", modified=changed)
    time.sleep(changed + 11 - time.time())
    assert conn.execute(query).fetchall() == [(2,)]
    web.taken()
    assert conn.execute(query).fetchall() == [(2,)]
    assert web.taken() == {"HEAD": 1}
