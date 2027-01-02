"""What a query downloads of a table on an object store when nothing of it is cached: of a VARIANT or STRUCT column only
the fields it reads, of the columns behind a filter only the row groups that have rows for it, and both in few rounds.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3
from test_cold_reads import (  # noqa: F401
    ONE_ROUND_LATENCY, ROW_GROUP, _col_reads, _rounds, pytestmark)
from test_tablespaces import _create_secret, _Server, _Store

GROUPS = 12
ROWS = GROUPS * ROW_GROUP
VALUES = (
    "CASE WHEN i % 100 = 7 THEN 500 ELSE 200 END AS status, "
    "'svc-' || (hash(i) % 40) AS service, (hash(i, 1) % 100000)::BIGINT AS ms, "
    f"CASE WHEN i // {ROW_GROUP} % 4 = 1 AND i % 5 = 0 THEN 'hit' WHEN i % 3 = 0 THEN 'a' ELSE 'z' END AS mark, "
    "md5(i::TEXT) || md5((-i)::TEXT) AS body")
FIELDS = "{'http': {'status': status, 'ms': ms}, 'service': service, 'mark': mark, 'body': body, 'seq': id%s}"
OTHER = (", 'other': CASE WHEN id % 1000 = 0 THEN 'text'::VARIANT ELSE id::VARIANT END, "
         f"'late': CASE WHEN id = {ROWS - 5} THEN 'five'::VARIANT ELSE id::VARIANT END")

READS = {
    "plain": {"status": "status", "ms": "ms", "service": "service", "mark": "mark", "seq": "id", "whole": "body"},
    "struct": {"status": "(doc).http.status", "ms": "(doc).http.ms", "service": "(doc).service",
               "mark": "(doc).mark", "seq": "(doc).seq", "whole": "doc::TEXT"},
    "variant": {"status": "doc['http']['status']::INT", "ms": "doc['http']['ms']::BIGINT",
                "service": "doc['service']::TEXT", "mark": "doc['mark']::TEXT", "seq": "doc['seq']::BIGINT",
                "whole": "doc::JSON::TEXT"},
}


@dataclass
class _Cold:
    fake: FakeS3
    conn: psycopg.Connection

    def run(self, query: str, latency: float = 0.0, threads: int = 1) -> tuple[list[tuple], int, int]:
        """The rows of [query], the bytes it downloads of the column files and how many rounds of requests it waits
        for."""
        self.conn.execute(f"SET threads = {threads}")
        self.conn.execute("SET GLOBAL enable_external_file_cache = false")
        self.conn.execute("SET GLOBAL enable_external_file_cache = true")
        self.fake.latency = latency
        self.fake.log = []
        try:
            rows = self.conn.execute(query).fetchall()
        finally:
            log, self.fake.log = self.fake.log, None
            self.fake.latency = 0
        reads, fetched = _col_reads(log)
        return rows, fetched, _rounds(reads) if reads else 0

    def whole(self, kind: str) -> int:
        """The bytes of all documents, or of the texts that stand for them in the table without documents."""
        return self.run(f"SELECT bit_xor(hash({READS[kind]['whole']})) FROM {kind}_docs")[1]


@pytest.fixture(scope="module")
def cold(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Cold]:
    tmp_path = tmp_path_factory.mktemp("fields")
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret", "bucket"), "s3://bucket/fields")
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute("SET SESSION preserve_insertion_order = true")
                conn.execute(f"CREATE TEMP TABLE source AS SELECT i AS id, {VALUES} FROM range({ROWS}) t(i)")
                for name, column in (
                        ("plain", "* EXCLUDE (id)"),
                        ("struct", FIELDS % "" + " AS doc"),
                        ("variant", FIELDS % OTHER + "::VARIANT AS doc")):
                    conn.execute(f"CREATE TABLE {name}_docs WITH (compaction_interval = 0) TABLESPACE idx AS "
                                 f"SELECT id, {column} FROM source ORDER BY id")
                    conn.execute(f"VACUUM (FLUSH_TABLE) {name}_docs")
                yield _Cold(fake, conn)
        finally:
            server.stop()


@pytest.mark.parametrize("query", [
    "SELECT sum({ms} % 7) FROM {table}",
    "SELECT {service}, count(*) FROM {table} GROUP BY ALL ORDER BY ALL",
    "SELECT count(*) FROM {table} WHERE {status} = 500",
    "SELECT min({service}), max({ms}) FROM {table} WHERE {status} = 500",
    "SELECT sum({ms} % 7) FROM {table} WHERE {seq} >= " + str(ROWS - 1000),
])
@pytest.mark.parametrize("kind", ["struct", "variant"])
def test_a_field_downloads_as_much_as_a_column(cold: _Cold, kind: str, query: str) -> None:
    expected, column, _ = cold.run(query.format(table="plain_docs", **READS["plain"]))
    rows, field, _ = cold.run(query.format(table=f"{kind}_docs", **READS[kind]))
    assert rows == expected
    assert 0 < field * 4 < column * 5 + (4 << 20), (field, column)


@pytest.mark.parametrize("kind", ["struct", "variant"])
def test_whole_documents_download_only_the_row_groups_they_are_in(cold: _Cold, kind: str) -> None:
    reads = READS[kind]
    whole = cold.whole(kind)
    rows, one, _ = cold.run(f"SELECT {reads['seq']}, length({reads['whole']}) > 100 FROM {kind}_docs "
                            f"WHERE {reads['seq']} = {ROWS - 7}")
    assert rows == [(ROWS - 7, True)]
    assert 0 < one * GROUPS < whole * 2, (one, whole)


def test_a_field_of_other_types_downloads_what_did_not_fit_its_type(cold: _Cold) -> None:
    whole = cold.whole("variant")
    rows, mixed, _ = cold.run("SELECT min(doc['other']::TEXT), max(doc['other']::TEXT) FROM variant_docs")
    assert rows == [("1", "text")]
    assert 0 < mixed * 3 < whole, (mixed, whole)
    rows, absent, _ = cold.run("SELECT count(doc['none']) FROM variant_docs")
    assert rows == [(0,)]
    assert absent * 20 < whole, (absent, whole)


@pytest.mark.parametrize("kind", ["plain", "struct", "variant"])
def test_a_filtered_scan_waits_once_for_all_that_it_returns(cold: _Cold, kind: str) -> None:
    reads = READS[kind]
    rows, _, rounds = cold.run(
        f"SELECT count(*), count(DISTINCT {reads['service']}) FROM {kind}_docs WHERE {reads['status']} = 500",
        latency=ONE_ROUND_LATENCY)
    assert rows == [(len(range(7, ROWS, 100)), 40)]
    assert rounds <= 3, rounds


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("kind", ["plain", "struct", "variant"])
def test_row_groups_without_a_match_are_not_downloaded(cold: _Cold, kind: str, threads: int) -> None:
    reads = READS[kind]
    whole = cold.whole(kind)
    rows, matches, rounds = cold.run(
        f"SELECT count(*), min(length({reads['whole']})) > 60 FROM {kind}_docs WHERE {reads['mark']} = 'hit'",
        latency=ONE_ROUND_LATENCY, threads=threads)
    assert rows == [(GROUPS // 4 * len(range(0, ROW_GROUP, 5)), True)]
    assert 0 < matches * 5 < whole * 2, (matches, whole)
    assert rounds <= 4, rounds


@pytest.mark.parametrize("kind", ["plain", "variant"])
def test_a_limit_keeps_a_filtered_scan_from_asking_far_ahead(cold: _Cold, kind: str) -> None:
    reads = READS[kind]
    whole = cold.whole(kind)
    rows, some, _ = cold.run(
        f"SELECT {reads['status']}, length({reads['whole']}) > 60 FROM {kind}_docs "
        f"WHERE {reads['status']} = 500 LIMIT 3", latency=ONE_ROUND_LATENCY)
    assert rows == [(500, True)] * 3
    assert 0 < some * GROUPS < whole * 3, (some, whole)


def test_a_value_that_fails_is_reported_only_for_rows_that_are_there(cold: _Cold) -> None:
    query = "SELECT count(doc['service']::TEXT) FROM variant_docs WHERE doc['late']::BIGINT % 1000 = 7"
    with pytest.raises(psycopg.errors.InvalidParameterValue, match="five"):
        cold.run(query, latency=ONE_ROUND_LATENCY)
    cold.conn.execute(f"DELETE FROM variant_docs WHERE id = {ROWS - 5}")
    rows, _, rounds = cold.run(query, latency=ONE_ROUND_LATENCY)
    assert rows == [(len(range(7, ROWS, 1000)),)]
    assert rounds <= 3, rounds
