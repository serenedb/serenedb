"""Record results for clients that stall, cancel or leave, from a table and an attached copy.

test_pgwire_raw.py pages through every shape of record with clients that read
each page to its end. These clients stop reading in the middle of a page, cancel
the query that is sending it, or go away while a page is suspended, and they read
a table, a serenedb_fdw server over another data directory, and its inverted index.
"""

from __future__ import annotations

import os
import socket
import struct
import time
from pathlib import Path

import pytest
from serened import Serened

from test_pgwire_raw import (
    OTHER_RECORD_LISTS,
    RECORD_SHAPES,
    WireConn,
    _data_row,
    _page_through,
    _read_all,
    _soak,
    errors,
    first_field,
    sqlstates,
    statuses,
)

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

SOURCES = {
    "table": "SELECT * FROM shapes WHERE i % 5 <> 2",
    "attached": "SELECT * FROM built.public.shapes WHERE i % 5 <> 2",
    "attached-index": "SELECT * FROM built.public.shapes WHERE body @@ 'word1'",
}
OTHERS = [
    OTHER_RECORD_LISTS,
    "SELECT texts, numbers FROM built.public.shapes WHERE i % 11 = 4",
    "SELECT nested, map, pair FROM shapes WHERE i % 13 <> 1",
]
PAGES = [1000, 777, 2049, 1, 3000, 1500, 999, 2048, 4096, 0]


@pytest.fixture(scope="module")
def shapes(own_server_module, tmp_path_factory):
    tmp_dir = tmp_path_factory.mktemp("built")
    built = Serened(SERENED_BIN, datadir_root=str(tmp_dir),
                    log_path=str(tmp_dir / "serened.log"))
    try:
        built.start()
        with pytest.MonkeyPatch.context() as env:
            env.setenv("SDB_DRV_PORT", str(built.port))
            c = WireConn()
        try:
            c.run_ok("CREATE TABLE shapes AS SELECT *, 'word' || (i % 4) AS body "
                     f"FROM ({RECORD_SHAPES.format(rows=20000)})")
            c.run_ok("CREATE INDEX shapes_body ON shapes USING inverted(body)")
            c.run_ok("CHECKPOINT")
        finally:
            c.close()
    finally:
        built.stop(keep_datadir=True)
    c = WireConn()
    try:
        c.run_ok("CREATE SERVER built FOREIGN DATA WRAPPER serenedb_fdw "
                 f"OPTIONS (path '{built.datadir}', database 'postgres')")
        c.run_ok("CREATE TABLE shapes AS SELECT * FROM built.public.shapes")
        yield {(source, fmt): _read_all(c, query, fmt)
               for source, query in SOURCES.items() for fmt in (0, 1)}
    finally:
        c.close()


@pytest.fixture()
def conn(shapes):
    c = WireConn()
    yield c
    c.close()


def _copies(query, count):
    return f"SELECT t.* FROM ({query}) t, range({count})"


def _start(c, query, result_format, max_rows):
    c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 16)
    c.parse("", query)
    c.bind("", "", result_format=result_format)
    c.execute("", max_rows=max_rows)
    c.send("H")


def _read_rows(c, count=None):
    got = []
    while count is None or len(got) < count:
        t, p = c.read_msg()
        if t == "D":
            got.append(p)
        elif t in ("s", "C", "E"):
            return got, (t, p)
    return got, None


def _assert_rows(got, expected):
    for payload in got:
        key = _data_row(payload)[0]
        assert payload == expected.get(key), key


def _leave(c, how):
    if how == "terminate":
        c.close()
        return
    if how == "half-close":
        c.sock.shutdown(socket.SHUT_WR)
        return
    if how == "reset":
        c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    c.sock.close()


@pytest.mark.parametrize("result_format", [0, 1])
@pytest.mark.parametrize("source", SOURCES)
def test_paged_records_match_an_unpaged_read(conn, shapes, source, result_format):
    expected = shapes[source, result_format]
    other = WireConn()
    try:
        got = _page_through(conn, SOURCES[source], result_format, PAGES,
                            lambda: other.run_ok(OTHER_RECORD_LISTS))
    finally:
        other.close()
    assert len(got) == len(expected) > 4000
    _assert_rows(got, expected)


@pytest.mark.parametrize("max_rows", [0, 12000], ids=["unpaged", "paged"])
@pytest.mark.parametrize("source", SOURCES)
def test_a_reader_that_stalls_gets_every_record(conn, shapes, source, max_rows):
    copies = 30000 // len(shapes[source, 0]) + 1
    other = WireConn()
    try:
        for fmt in (0, 1):
            expected = shapes[source, fmt]
            _start(conn, _copies(SOURCES[source], copies), fmt, max_rows)
            got, end = [], None
            while end is None or end[0] == "s":
                if end:
                    conn.execute("", max_rows=max_rows)
                    conn.send("H")
                for query in OTHERS:
                    other.run_ok(query)
                more, end = _read_rows(conn, 6000)
                got += more
            assert end[0] == "C", errors([end])
            conn.sync()
            assert statuses(conn.drain_to_ready()) == ["I"]
            assert len(got) == copies * len(expected)
            _assert_rows(got, expected)
    finally:
        other.close()


def _cancel_while_sending(c, query, result_format, max_rows):
    _start(c, _copies(query, 1000), result_format, max_rows)
    got, end = _read_rows(c, 100)
    assert end is None, end
    c.cancel()
    more, end = _read_rows(c)
    assert sqlstates([end]) == ["57014"], end
    c.sync()
    assert statuses(c.drain_to_ready()) == ["I"]
    return got + more


@pytest.mark.parametrize("max_rows", [0, 1_000_000], ids=["unpaged", "paged"])
@pytest.mark.parametrize("source", SOURCES)
def test_a_cancel_while_records_are_sent_keeps_the_session(conn, shapes, source, max_rows):
    for fmt in (0, 1):
        expected = shapes[source, fmt]
        _assert_rows(_cancel_while_sending(conn, SOURCES[source], fmt, max_rows), expected)
        got = _page_through(conn, SOURCES[source], fmt, PAGES)
        assert len(got) == len(expected)
        _assert_rows(got, expected)


@pytest.mark.parametrize("leave", ["terminate", "close", "half-close", "reset"])
@pytest.mark.parametrize("source", SOURCES)
def test_a_suspended_page_ends_with_its_client(conn, shapes, source, leave):
    marker = f"-- suspended {source} {leave}"
    probe = ("SELECT count(*) FROM pg_stat_activity "
             f"WHERE query LIKE '%{marker}' AND pid <> pg_backend_pid()")
    victim = WireConn()
    try:
        _start(victim, f"{SOURCES[source]} {marker}", 0, 100)
        got, end = _read_rows(victim)
        assert (len(got), end[0]) == (100, "s"), end
        _assert_rows(got, shapes[source, 0])
        assert first_field(conn.run_ok(probe)) == b"1"
        left = time.monotonic()
        _leave(victim, leave)
        while first_field(conn.run_ok(probe)) != b"0":
            assert time.monotonic() - left < 10, "the page outlived its client"
            time.sleep(0.01)
    finally:
        victim.sock.close()


def _stalling_client(query):
    def client(check):
        def work(c, rounds):
            fmt = rounds % 2
            _start(c, _copies(query, 2), fmt, 0)
            got, end = _read_rows(c, 1000)
            assert end is None, end
            time.sleep(0.5)
            more, end = _read_rows(c)
            assert end[0] == "C", errors([end])
            c.sync()
            c.drain_to_ready()
            return check(fmt, got + more)

        return work

    return client


def _cancelling_client(query):
    def client(check):
        def work(c, rounds):
            fmt = rounds % 2
            max_rows = 1_000_000 * (rounds // 2 % 2)
            return check(fmt, _cancel_while_sending(c, query, fmt, max_rows))

        return work

    return client


def _leaving_client(query):
    def client(check):
        def work(_, rounds):
            fmt = rounds % 2
            victim = WireConn()
            try:
                if rounds % 3:
                    _start(victim, query, fmt, 100)
                    got, _end = _read_rows(victim)
                else:
                    _start(victim, _copies(query, 1000), fmt, 1_000_000)
                    got, _end = _read_rows(victim, 100)
                _leave(victim, ("terminate", "close", "half-close", "reset")[rounds % 4])
            finally:
                victim.sock.close()
            return check(fmt, got)

        return work

    return client


@pytest.mark.parametrize("source", SOURCES)
def test_records_stay_intact_while_clients_stall_cancel_and_leave(conn, source):
    query = SOURCES[source]
    _soak(conn, query, OTHERS, seconds=10, clients=[
        _stalling_client(query), _stalling_client(query),
        _cancelling_client(query), _cancelling_client(query),
        _leaving_client(query), _leaving_client(query),
    ])
