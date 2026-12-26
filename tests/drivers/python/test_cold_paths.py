"""First queries of an index on an object store: a search on a path of a JSON column waits for one round of requests
more than one on a plain column, the lookup of the path, and the blocks of the rows an index finds are asked for
together.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3
from test_cold_reads import ONE_ROUND_LATENCY, _rounds
from test_tablespaces import _create_secret, _Server, _Store, pytestmark  # noqa: F401

SEGMENTS = 8
THREADS = 4


def _table(conn: psycopg.Connection, name: str, segments: int, segment_rows: int,
           block_rows: int = 122880) -> None:
    conn.execute("SET threads = 1")
    conn.execute(
        f"CREATE TABLE {name}_t(id INTEGER, kind TEXT, name TEXT, doc JSON, note TEXT, "
        "price INTEGER, pair STRUCT(a INTEGER, b TEXT), body TEXT) "
        f"WITH (compaction_interval = 0, row_group_size = {block_rows}) TABLESPACE idx")
    conn.execute(
        f"CREATE INDEX {name} ON {name}_t "
        "USING inverted(id, kind kw, name kw, doc kw, body words) INCLUDE (note, price, pair)")
    for segment in range(segments):
        conn.execute(
            f"INSERT INTO {name}_t SELECT i, kind, name, "
            "json_object('kind', kind, 'name', name, 'n', i % 1000, 'note', note), note, i, "
            "{'a': i, 'b': note}, 'red ' || kind || ' fox' "
            "FROM (SELECT i, 'k' || i % 100 AS kind, 'n' || i * 7919 % 100003 AS name, "
            "md5(i::TEXT) || md5((i + 1)::TEXT) AS note "
            f"FROM range({segment * segment_rows}, {(segment + 1) * segment_rows}) t(i))")
        conn.execute(f"VACUUM (FLUSH_TABLE) {name}_t")


class _Cold:
    def __init__(self, fake: FakeS3, data: Path) -> None:
        self._fake = fake
        self._data = data
        self._start()

    def _start(self) -> None:
        self.server = _Server(self._data)
        assert self.server.wait_ready(), self.server.output()
        self.conn = self.server.connect()

    def stop(self) -> None:
        self.conn.close()
        self.server.stop()

    def rounds(self, query: str) -> int:
        """How many rounds of requests [query] waits for when no block of a file is in memory."""
        expected = self.conn.execute(query).fetchall()
        return self.rounds_of_the_first_run(query, expected)

    def rounds_of_the_first_run(self, query: str, expected: list[tuple]) -> int:
        self.conn.execute("SET GLOBAL enable_external_file_cache = false")
        self.conn.execute("SET GLOBAL enable_external_file_cache = true")
        return self._rounds_of(query, expected)

    def rounds_after_a_restart(self, query: str) -> int:
        expected = self.conn.execute(query).fetchall()
        self.stop()
        self._start()
        return self._rounds_of(query, expected)

    def _rounds_of(self, query: str, expected: list[tuple]) -> int:
        self.conn.execute(f"SET threads = {THREADS}")
        self._fake.log = []
        self._fake.latency = ONE_ROUND_LATENCY
        try:
            rows = self.conn.execute(query).fetchall()
        finally:
            self._fake.latency = 0
            log, self._fake.log = self._fake.log, None
        assert rows == expected
        return _rounds(sorted(log, key=lambda entry: entry["began"])) if log else 0


@pytest.fixture(scope="module")
def cold(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Cold]:
    data = tmp_path_factory.mktemp("cold-paths")
    with FakeS3() as fake:
        store = _Cold(fake, data / "data")
        try:
            conn = store.conn
            _create_secret(store.server, _Store(fake.endpoint, "key", "secret", "bucket"),
                           f"s3://bucket/{data.name}")
            conn.execute("CREATE TEXT SEARCH DICTIONARY kw AS keyword()")
            conn.execute("CREATE TEXT SEARCH DICTIONARY words AS split_text() "
                         "WITH (frequency, position)")
            _table(conn, "small", segments=SEGMENTS, segment_rows=10000)
            _table(conn, "large", segments=1, segment_rows=200000)
            _table(conn, "blocks", segments=1, segment_rows=40000, block_rows=2048)
            _table(conn, "tiny", segments=2, segment_rows=1000)
            yield store
        finally:
            store.stop()


@pytest.mark.parametrize("column, path", [
    ("SELECT count(*) FROM small WHERE kind = 'k7'",
     "SELECT count(*) FROM small WHERE doc->>'kind' = 'k7'"),
    ("SELECT count(*) FROM small WHERE kind IN ('k7', 'k8')",
     "SELECT count(*) FROM small WHERE doc->>'kind' IN ('k7', 'k8')"),
    ("SELECT count(*) FROM small WHERE kind = 'k7' AND name = 'n77'",
     "SELECT count(*) FROM small WHERE doc->>'kind' = 'k7' AND doc->>'name' = 'n77'"),
    ("SELECT count(*) FROM small WHERE kind = 'k7'",
     "SELECT count(*) FROM small WHERE doc @@ 'k7'"),
    ("SELECT count(*) FROM small WHERE kind IS NULL",
     "SELECT count(*) FROM small WHERE doc->>'kind' IS NULL"),
    ("SELECT kind, count(*) FROM small GROUP BY 1 ORDER BY 1",
     "SELECT doc->>'kind', count(*) FROM small GROUP BY 1 ORDER BY 1"),
])
def test_a_cold_search_on_a_path_waits_like_one_on_a_column(
        cold: _Cold, column: str, path: str) -> None:
    of_column = cold.rounds(column)
    assert cold.rounds(path) <= of_column + 1, of_column


@pytest.mark.parametrize("key", ["kind", "doc->>'kind'"])
def test_the_first_grouping_after_a_restart_opens_the_segments_together(
        cold: _Cold, key: str) -> None:
    assert cold.rounds_after_a_restart(
        f"SELECT {key}, count(*) FROM small GROUP BY 1 ORDER BY 1") <= SEGMENTS + 2


@pytest.mark.parametrize("query", [
    "SELECT count(*) FROM small WHERE kind = 'k7' AND doc->>'name' LIKE 'n77%'",
    "SELECT doc->>'name', count(*) FROM small WHERE kind = 'k7' GROUP BY 1 ORDER BY 1",
])
def test_the_first_search_after_a_restart_answers_like_a_later_one(
        cold: _Cold, query: str) -> None:
    assert cold.rounds_after_a_restart(query) <= 3 * SEGMENTS


def test_the_first_query_on_new_segments_opens_them_together(cold: _Cold) -> None:
    _table(cold.conn, "fresh", segments=SEGMENTS, segment_rows=1000)
    assert cold.rounds_of_the_first_run(
        "SELECT count(*) FROM fresh WHERE kind = 'k7'", [(SEGMENTS * 10,)]) <= 3


@pytest.mark.parametrize("query", [
    "SELECT count(*) FROM large WHERE kind = 'k7' AND note LIKE '%7%'",
    "SELECT max(note) FROM large WHERE kind = 'k7'",
    "SELECT count(*) FROM large WHERE doc->>'name' LIKE 'n77%'",
    "SELECT count(*) FROM large WHERE (doc->>'n')::INTEGER = 5",
    "SELECT doc->>'name', count(*) FROM large WHERE kind = 'k7' GROUP BY 1 ORDER BY 1",
    "SELECT max(note) FROM large WHERE kind = 'k7' AND note > name",
    "SELECT name, count(*) FROM large WHERE kind = 'k7' AND note LIKE '%7%' GROUP BY 1 ORDER BY 1",
    "SELECT min(kind), min(note) IS NOT NULL FROM large TABLESAMPLE SYSTEM (50 PERCENT) "
    "WHERE kind = 'k7' AND note LIKE '%7%'",
    "SELECT count(*) FROM large WHERE kind = 'k7' AND price >= 100000",
    "SELECT count(*) FROM blocks WHERE kind = 'k7' AND price < 3000",
    "SELECT count(*) FROM blocks WHERE kind = 'k7' AND price NOT BETWEEN 3000 AND 37000",
    "SELECT max(note), max(price) FROM large WHERE kind = 'k7'",
    "SELECT max(note) FROM large WHERE kind = 'k7' AND price >= 100000 AND note LIKE '%7%'",
    "SELECT max(note), max(name) FROM large WHERE kind = 'k7' AND note < name",
    "SELECT max(pair.a), max(pair.b) FROM large WHERE kind = 'k7'",
    "SELECT max(pair.b) FROM large WHERE kind = 'k7' AND pair.a < 3000",
    "SELECT kind, count(*) FROM tiny WHERE name = 'n77' AND price >= 0 GROUP BY 1",
])
def test_the_blocks_of_found_rows_are_asked_for_together(cold: _Cold, query: str) -> None:
    assert cold.rounds(query) <= 5


@pytest.mark.parametrize("query", [
    "SELECT kind, count(*) FROM tiny WHERE note LIKE '%7%' GROUP BY 1 ORDER BY 1",
    "SELECT name, count(*) FROM tiny WHERE kind = 'k7' GROUP BY 1 ORDER BY 1 LIMIT 3",
    "SELECT count(*) FROM tiny WHERE body @@ (ts_phrase('red') ## ts_starts_with('k7'))",
    "SELECT count(*) FROM tiny WHERE name = 'n77' OR kind LIKE '%k7%' "
    "OR body @@ ts_phrase('red k7')",
    "SELECT count(*) > 0 FROM blocks TABLESAMPLE SYSTEM (50 PERCENT)",
    "SELECT l.id, l.note FROM blocks l JOIN (SELECT DISTINCT kind FROM tiny WHERE name < 'n2') k "
    "ON l.kind = k.kind ORDER BY l.price LIMIT 3",
    "SELECT id, note FROM (SELECT id, note, price FROM blocks "
    "UNION ALL SELECT id, note, price FROM tiny) ORDER BY price DESC LIMIT 3",
    "SELECT id FROM blocks WHERE (doc->>'n')::INTEGER = 5 AND price > 30000 "
    "ORDER BY price LIMIT 3",
])
def test_a_cold_query_answers_like_a_warm_one(cold: _Cold, query: str) -> None:
    assert cold.rounds(query) <= 12


def test_rows_in_memory_are_found_beside_cold_ones(cold: _Cold) -> None:
    _table(cold.conn, "written", segments=1, segment_rows=1000)
    cold.conn.execute(
        "INSERT INTO written_t(id, kind, note) SELECT i, 'k7', 'note ' || i FROM range(100) t(i)")
    assert cold.rounds(
        "SELECT count(*) FROM written WHERE kind = 'k7' AND note LIKE '%7%'") <= 5


@pytest.mark.parametrize("query", [
    "SELECT count(*), max(note) FROM points WHERE at <-> [50, 50, 0, 0]::FLOAT[4] < 5",
    "SELECT count(*) FROM points WHERE at <-> [50, 50, 0, 0]::FLOAT[4] < 5 AND note LIKE '%7%'",
    "SELECT max(note) FROM points WHERE at <-> [50, 50, 0, 0]::FLOAT[4] < 5 AND kind = 'k7'",
    "SELECT kind, count(*) FROM points WHERE at <-> [50, 50, 0, 0]::FLOAT[4] < 5 "
    "AND note LIKE '%7%' GROUP BY 1 ORDER BY 1",
    "SELECT max(note), max(price) FROM points WHERE at <-> [50, 50, 0, 0]::FLOAT[4] < 5 "
    "AND (note LIKE '%7%' OR price = 3)",
    "SELECT max(note) FROM points_t WHERE at <-> [50, 50, 0, 0]::FLOAT[4] < 5 "
    "AND (note LIKE '%7%' OR added = 3)",
])
def test_a_cold_vector_search_answers_like_a_warm_one(cold: _Cold, query: str) -> None:
    conn = cold.conn
    if not conn.execute("SELECT 1 FROM pg_class WHERE relname = 'points'").fetchall():
        conn.execute("SET threads = 1")
        conn.execute("CREATE TABLE points_t(kind TEXT, at FLOAT[4], note TEXT, price INTEGER) "
                     "TABLESPACE idx")
        conn.execute("CREATE INDEX points ON points_t "
                     "USING inverted(kind kw, at hnsw (metric = 'l2')) INCLUDE (note, price)")
        conn.execute("INSERT INTO points_t SELECT 'k' || i % 10, "
                     "[i % 100, i * 7919 % 101, 0, 0]::FLOAT[4], "
                     "md5(i::TEXT) || md5((i + 1)::TEXT), i FROM range(40000) t(i)")
        conn.execute("VACUUM (FLUSH_TABLE) points_t")
        conn.execute("ALTER TABLE points_t ADD COLUMN added INTEGER")
    assert cold.rounds(query) <= 8
