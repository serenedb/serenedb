"""Files a web server or an object store replaces under the file cache and under an
index: what the server sends about a version (an ETag, only a Last-Modified, nothing)
decides what SereneDB can tell about it and how many requests that takes.
"""

from __future__ import annotations

import contextlib
import hashlib
import itertools
import time
from collections.abc import Iterator

import psycopg
import pytest
from fake_s3 import GCS_HOST, FakeS3
from fake_store import FakeStore, Handler, byte_range, http_date
from test_tablespaces import _Server, pytestmark  # noqa: F401

LONG_AGO = 1_000_000_000
FOX = b"id,body\n1,red fox\n2,blue dog\n"
OWL = b"id,body\n3,red owl\n4,blue fox\n"


class _WebHandler(Handler):
    fake: Web

    def do_HEAD(self) -> None:
        self._answer()

    def do_GET(self) -> None:
        self._answer()

    def _answer(self) -> None:
        self.fake.count(self.command)
        name = self.path.lstrip("/")
        with self.fake.lock:
            file = self.fake.files.get(name)
            if self.command == "HEAD" and name in self.fake.after_head:
                self.fake.files[name] = self.fake.after_head.pop(name)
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
        self.after_head: dict[str, tuple[bytes, dict[str, str]]] = {}

    def put(self, name: str, body: bytes, modified: float | None = None,
            etag: bool = False, after_head: bool = False) -> str:
        headers = {}
        if modified is not None:
            headers["Last-Modified"] = http_date(modified)
        if etag:
            headers["ETag"] = f'"{hashlib.md5(body).hexdigest()}"'
        with self.lock:
            (self.after_head if after_head else self.files)[name] = (body, headers)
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
def conn(server: _Server, _names: Iterator[int] = itertools.count()
         ) -> Iterator[psycopg.Connection]:
    database = f"versions_{next(_names)}"
    with server.connect() as admin:
        admin.execute(f"CREATE DATABASE {database}")
    with server.connect(database) as conn:
        conn.execute("CREATE TEXT SEARCH DICTIONARY words AS "
                     "split_text(case := 'lower') WITH (frequency, position)")
        yield conn


@pytest.fixture
def web() -> Iterator[Web]:
    with Web() as web:
        yield web


@pytest.fixture
def s3(conn: psycopg.Connection) -> Iterator[FakeS3]:
    with FakeS3() as store:
        conn.execute("CREATE OR REPLACE PERSISTENT SECRET versions (TYPE s3, "
                     f"KEY_ID 'k', SECRET 's', ENDPOINT '{store.endpoint}', "
                     "URL_STYLE 'path', USE_SSL false)")
        yield store
        conn.execute("DROP PERSISTENT SECRET versions")


@contextlib.contextmanager
def _globally(conn: psycopg.Connection, setting: str,
              value: str) -> Iterator[None]:
    conn.execute(f"SET GLOBAL {setting} = {value}")
    try:
        yield
    finally:
        conn.execute(f"RESET GLOBAL {setting}")


def _index(conn: psycopg.Connection, source: str) -> None:
    conn.execute(f"CREATE VIEW v AS SELECT * FROM {source}")
    conn.execute("CREATE INDEX vi ON v USING inverted(id, body words)")


def _search(conn: psycopg.Connection, word: str) -> list[tuple[int, str]]:
    return conn.execute(
        f"SELECT id, body FROM vi WHERE body @@ '{word}' ORDER BY id").fetchall()


def _search_fails(conn: psycopg.Connection, word: str, changed: str) -> None:
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState) as error:
        _search(conn, word)
    assert (error.value.diag.message_primary
            == f'index "vi" is out of date: file "{changed}" changed')
    assert error.value.diag.message_hint == 'Run REINDEX INDEX "vi".'


def _reindex(conn: psycopg.Connection) -> str:
    conn.execute("REINDEX INDEX vi")
    return conn.execute(
        "SELECT action FROM sdb_reindex_runs() "
        "WHERE database_name = current_database() "
        "ORDER BY start_time DESC LIMIT 1").fetchone()[0]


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


def test_a_query_fails_when_its_file_is_replaced_after_it_was_opened(
        web: Web, conn: psycopg.Connection) -> None:
    url = web.put("d.csv", FOX, LONG_AGO, True)
    web.put("d.csv", OWL, LONG_AGO, True, after_head=True)
    with pytest.raises(psycopg.errors.SerializationFailure) as error:
        conn.execute(f"SELECT * FROM read_csv('{url}')")
    was, now = (f'"{hashlib.md5(body).hexdigest()}"' for body in (FOX, OWL))
    diag = error.value.diag
    assert diag.message_primary == (
        f'ETag on reading file "{url}" was initially {was} and now it returned '
        f"{now}, this likely means the remote file has changed")
    assert diag.message_hint == (
        "For parquet or similar single table sources, consider retrying the "
        "query, for persistent FileHandles such as databases consider `DETACH` "
        "and re-`ATTACH`. You can disable checking etags via `SET "
        "unsafe_disable_etag_checks = true;`")


@pytest.mark.parametrize("etag", [True, False])
def test_reindex_of_an_unchanged_file_costs_one_request(
        web: Web, conn: psycopg.Connection, etag: bool) -> None:
    _index(conn, f"read_csv('{web.put('d.csv', FOX, LONG_AGO, etag)}')")
    web.taken()
    assert _reindex(conn) == "up_to_date"
    assert web.taken() == {"HEAD": 1}


@pytest.mark.parametrize("modified", [
    pytest.param(lambda: LONG_AGO, id="the size tells"),
    pytest.param(lambda: None, id="nothing tells"),
])
def test_reindex_reads_a_file_again_unless_it_is_known_to_be_the_same(
        web: Web, conn: psycopg.Connection, modified) -> None:
    _index(conn, f"read_csv('{web.put('d.csv', FOX, modified())}')")
    replaced = OWL + b"5,old fox\n" if modified() else OWL
    web.put("d.csv", replaced, modified())
    assert _reindex(conn) == "rebuild"
    assert _search(conn, "owl") == [(3, "red owl")]


def test_reindex_reads_a_file_again_that_was_indexed_right_after_it_changed(
        web: Web, conn: psycopg.Connection) -> None:
    changed = time.time()
    _index(conn, f"read_csv('{web.put('d.csv', FOX, changed)}')")
    web.put("d.csv", OWL, changed)
    assert _reindex(conn) == "rebuild"
    assert _search(conn, "owl") == [(3, "red owl")]


@pytest.mark.parametrize("setting, value", [
    ("enable_http_metadata_cache", "true"),
    ("validate_external_file_cache", "'NO_VALIDATION'"),
])
def test_reindex_asks_the_server_whatever_the_caches_may_answer(
        web: Web, conn: psycopg.Connection, setting: str, value: str) -> None:
    with _globally(conn, setting, value):
        _index(conn, f"read_csv('{web.put('d.csv', FOX, LONG_AGO, True)}')")
        web.put("d.csv", OWL, LONG_AGO, True)
        assert _reindex(conn) == "rebuild"
        assert conn.execute(
            "SELECT count(*) FROM vi WHERE body @@ 'owl'").fetchone() == (1,)


@pytest.mark.parametrize("listed", [False, True])
def test_an_index_remembers_the_version_it_read_from_the_cache(
        web: Web, s3: FakeS3, conn: psycopg.Connection, listed: bool) -> None:
    def put(body: bytes) -> str:
        if listed:
            s3.replace("files", "d.csv", body)
            return "s3://files/*.csv"
        return web.put("d.csv", body, LONG_AGO, True)

    source = f"read_csv('{put(FOX)}')"
    assert conn.execute(f"SELECT count(*) FROM {source}").fetchone() == (2,)
    put(OWL)
    with _globally(conn, "validate_external_file_cache", "'NO_VALIDATION'"):
        _index(conn, source)
        assert _search(conn, "fox") == [(1, "red fox")]
    assert _reindex(conn) == ("delta" if listed else "rebuild")
    assert _search(conn, "owl") == [(3, "red owl")]


@pytest.mark.parametrize("etag", [True, False])
def test_a_search_asks_for_the_version_of_a_file_only_without_an_etag(
        web: Web, conn: psycopg.Connection, etag: bool) -> None:
    _index(conn, f"read_csv('{web.put('d.csv', FOX, LONG_AGO, etag)}')")
    web.taken()
    assert _search(conn, "fox") == [(1, "red fox")]
    assert web.taken() == ({} if etag else {"HEAD": 1})
    with _globally(conn, "enable_external_file_cache", "false"):
        assert _search(conn, "fox") == [(1, "red fox")]
    assert web.taken().get("HEAD", 0) == (0 if etag else 1)


def test_a_search_of_a_replaced_file_with_an_etag_reads_the_cached_version_or_fails(
        web: Web, conn: psycopg.Connection) -> None:
    url = web.put("d.csv", FOX, LONG_AGO, True)
    _index(conn, f"read_csv('{url}')")
    web.put("d.csv", OWL, LONG_AGO, True)
    web.taken()
    assert _search(conn, "fox") == [(1, "red fox")]
    assert web.taken() == {}
    with _globally(conn, "enable_external_file_cache", "false"):
        _search_fails(conn, "fox", url)
    assert _reindex(conn) == "rebuild"
    assert _search(conn, "owl") == [(3, "red owl")]


@pytest.mark.parametrize("before, after, body", [
    pytest.param(LONG_AGO, LONG_AGO + 1, OWL, id="the time tells"),
    pytest.param(LONG_AGO, LONG_AGO, OWL + b"5,old fox\n", id="the size tells"),
    pytest.param(None, None, OWL + b"5,old fox\n", id="only the size is known"),
])
def test_a_search_of_a_replaced_file_without_an_etag_fails(
        web: Web, conn: psycopg.Connection, before: float | None,
        after: float | None, body: bytes) -> None:
    url = web.put("d.csv", FOX, before)
    _index(conn, f"read_csv('{url}')")
    web.put("d.csv", body, after)
    _search_fails(conn, "fox", url)
    assert _reindex(conn) == "rebuild"
    assert _search(conn, "owl") == [(3, "red owl")]


@pytest.mark.parametrize("etag", [True, False])
def test_a_search_fails_when_its_file_is_replaced_after_it_was_opened(
        web: Web, conn: psycopg.Connection, etag: bool) -> None:
    url = web.put("d.csv", FOX, LONG_AGO)
    _index(conn, f"read_csv('{url}')")
    web.put("d.csv", OWL, LONG_AGO + 1, etag, after_head=True)
    with _globally(conn, "enable_external_file_cache", "false"):
        _search_fails(conn, "fox", url)


def test_a_search_asks_again_when_the_metadata_cache_knows_another_version(
        web: Web, conn: psycopg.Connection) -> None:
    url = web.put("d.csv", FOX, LONG_AGO)
    with _globally(conn, "enable_http_metadata_cache", "true"):
        _index(conn, f"read_csv('{url}')")
        web.put("d.csv", OWL + b"5,old fox\n", LONG_AGO + 1)
        assert _reindex(conn) == "rebuild"
        assert _search(conn, "old") == [(5, "old fox")]


def test_a_search_without_validation_leaves_the_cached_blocks_of_another_version(
        web: Web, conn: psycopg.Connection) -> None:
    def cached(body: bytes) -> None:
        web.put("d.csv", body, LONG_AGO, True)
        assert conn.execute(f"SELECT count(*) FROM {source}").fetchone() == (2,)

    url = web.put("d.csv", FOX, LONG_AGO, True)
    source = f"read_csv('{url}')"
    _index(conn, source)
    cached(OWL)
    web.put("d.csv", FOX, LONG_AGO, True)
    with _globally(conn, "validate_external_file_cache", "'NO_VALIDATION'"):
        assert _search(conn, "fox") == [(1, "red fox")]
    cached(OWL)
    with _globally(conn, "validate_external_file_cache", "'NO_VALIDATION'"):
        _search_fails(conn, "fox", url)


@pytest.mark.parametrize("reader", ["csv", "parquet"])
def test_a_search_of_listed_files_reads_the_version_it_indexed_or_fails(
        s3: FakeS3, conn: psycopg.Connection, reader: str) -> None:
    def put(name: str, rows: str) -> None:
        conn.execute(f"COPY (SELECT * FROM (VALUES {rows}) AS t(id, body)) "
                     f"TO 's3://files/{name}.{reader}' ({options})")

    options = "FORMAT csv, HEADER" if reader == "csv" else "FORMAT parquet"
    put("a", "(1, 'red fox'), (2, 'blue dog')")
    put("b", "(3, 'red owl'), (4, 'blue cat')")
    _index(conn, f"read_{reader}('s3://files/*.{reader}')")
    with _globally(conn, "enable_external_file_cache", "false"):
        s3.reset()
        assert _search(conn, "fox") == [(1, "red fox")]
        assert s3.requests["HEAD"] == (1 if reader == "csv" else 0)
        put("a", "(5, 'red elk'), (6, 'blue fox')")
        assert _search(conn, "owl") == [(3, "red owl")]
        _search_fails(conn, "fox", f"s3://files/a.{reader}")
    assert _reindex(conn) == "delta"
    assert _search(conn, "elk") == [(5, "red elk")]


def test_the_metadata_cache_forgets_a_deleted_file_that_a_search_could_not_read(
        s3: FakeS3, conn: psycopg.Connection) -> None:
    s3.replace("files", "a.csv", FOX)
    s3.replace("files", "b.csv", OWL)
    _index(conn, "read_csv('s3://files/*.csv')")
    with (_globally(conn, "enable_http_metadata_cache", "true"),
          _globally(conn, "enable_external_file_cache", "false")):
        assert _search(conn, "owl") == [(3, "red owl")]
        s3.delete("files", "a.csv")
        with pytest.raises(psycopg.Error, match="HTTP 404"):
            _search(conn, "owl")
        assert _search(conn, "owl") == [(3, "red owl")]


@pytest.mark.parametrize("path", ["d.csv", "*.csv"])
def test_a_search_over_google_cloud_storage_reads_the_version_it_indexed_or_fails(
        conn: psycopg.Connection, path: str) -> None:
    with FakeS3() as store:
        conn.execute("CREATE OR REPLACE PERSISTENT SECRET versions_google (TYPE s3, "
                     f"KEY_ID 'k', SECRET 's', ENDPOINT '{GCS_HOST}', "
                     "URL_STYLE 'path', USE_SSL false, "
                     f"HTTP_PROXY '{store.endpoint}', SCOPE 's3://google')")
        store.replace("google", "a.csv", b"id,body\n7,red cat\n")
        store.replace("google", "d.csv", FOX)
        _index(conn, f"read_csv('s3://google/{path}')")
        with _globally(conn, "enable_external_file_cache", "false"):
            assert _search(conn, "fox") == [(1, "red fox")]
            store.replace("google", "d.csv", OWL)
            _search_fails(conn, "fox", "s3://google/d.csv")
