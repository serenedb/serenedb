"""COPY to an object store that fails or is cancelled: what stays in the store, and
when the server stops asking a store that no longer answers.
"""

from __future__ import annotations

import contextlib
import threading
import time
from collections.abc import Iterator

import psycopg
import pytest
from fake_s3 import FakeS3

FILES = 40
SMALL = (f"COPY (SELECT i % {FILES} AS part, i FROM range(4000) t(i)) TO 's3://bucket/out' "
         "(FORMAT csv, PARTITION_BY (part))")
LARGE = (f"COPY (SELECT i % {FILES} AS part, repeat('x', 1000) AS v FROM range(400000) t(i)) "
         "TO 's3://bucket/out' (FORMAT csv, PARTITION_BY (part))")


@pytest.fixture
def conn(own_server) -> Iterator[psycopg.Connection]:
    with psycopg.connect(own_server.dsn(), autocommit=True) as conn:
        yield conn


@pytest.fixture
def store(conn: psycopg.Connection) -> Iterator[FakeS3]:
    with FakeS3() as store:
        conn.execute("CREATE SECRET store (TYPE s3, KEY_ID 'key', SECRET 'secret', "
                     f"ENDPOINT '{store.endpoint}', URL_STYLE 'path', USE_SSL false)")
        yield store


def _fails(conn: psycopg.Connection, sql: str) -> str:
    with pytest.raises(psycopg.Error) as failed:
        conn.execute(sql)
    return str(failed.value)


def _await_held(store: FakeS3) -> None:
    while store.held.is_set():
        time.sleep(0.01)


def test_a_store_that_is_gone_is_not_asked_for_every_file(
        conn: psycopg.Connection, store: FakeS3) -> None:
    store.silence_after("PUT", FILES // 2)
    _fails(conn, SMALL)
    cleanup = store.unanswered.index("POST /bucket/?delete=")
    asked = [request.split()[1] for request in store.unanswered]
    written = set(asked[:cleanup])
    removed = set(asked[cleanup + 1:]) - written
    assert len(written) < FILES // 4, written
    assert len(removed) <= 1, removed


@pytest.mark.parametrize("order", ["PRESERVE_ORDER", "PRESERVE_ORDER false"])
@pytest.mark.parametrize("kind,rows", [("PUT", 10), ("CREATE_UPLOAD", 20000),
                                       ("COMPLETE_UPLOAD", 20000)])
def test_a_cancel_leaves_the_whole_file_or_nothing(
        conn: psycopg.Connection, store: FakeS3, kind: str, rows: int, order: str) -> None:
    store.hold(kind, 1)
    canceller = threading.Thread(target=lambda: store.held.wait(60) and conn.cancel())
    canceller.start()
    written = []
    with contextlib.suppress(psycopg.errors.QueryCanceled):
        conn.execute(f"COPY (SELECT repeat('x', 1000) AS v FROM range({rows})) "
                     f"TO 's3://bucket/one.csv' (FORMAT csv, {order})")
        written = ["one.csv"]
    canceller.join()
    _await_held(store)
    assert not store.uploads
    assert store.keys("bucket") == written


def test_a_file_on_its_way_while_another_one_fails_is_removed(
        conn: psycopg.Connection, store: FakeS3) -> None:
    store.hold("PUT", 1)
    store.refused.add(("PUT", "part=21/"))
    assert "HTTP 403" in _fails(conn, SMALL)
    _await_held(store)
    assert not store.keys("bucket")


def test_a_refusal_of_one_file_does_not_keep_the_others(
        conn: psycopg.Connection, store: FakeS3) -> None:
    kept = "out/part=1/data_0.csv"
    last = f"part={FILES - 1}/"
    store.refused = {("COMPLETE_UPLOAD", last), ("ABORT_UPLOAD", last),
                     ("DELETE_BATCH", ""), ("DELETE", kept)}
    error = _fails(conn, LARGE)
    assert f'Failed to abort the multipart upload of "s3://bucket/out/{last}' in error
    assert store.requests["DELETE"] > 1
    assert len(store.uploads) == 1
    assert set(store.keys("bucket")) <= {kept}
