"""Reads of files nothing has cached yet: how many requests a query of index files
on an object store asks for and how many rounds of requests it waits for, and how
a local file reaches the disk.
"""

from __future__ import annotations

import collections
import hashlib
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fake_s3 import FakeS3
from test_tablespaces import _create_secret, _Server, _Store, pytestmark  # noqa: F401

ONE_ROUND_LATENCY = 0.5


def _one_round(log: list[dict], extension: str) -> list[dict]:
    reads = [entry for entry in log if entry["key"].endswith(extension)]
    assert reads, log
    assert max(entry["began"] for entry in reads) < min(
        entry["ended"] for entry in reads), reads
    return reads


def _rounds(reads: list[dict]) -> int:
    """How many requests in a row a query waited for: a request is one round later than the latest of the requests
    that had ended when it began."""
    rounds: list[int] = []
    for i, entry in enumerate(reads):
        rounds.append(1 + max((rounds[j] for j in range(i)
                               if reads[j]["ended"] <= entry["began"]), default=0))
    return max(rounds)


def test_cold_top_k_reads_postings_and_columns_in_one_round(
        tmp_path: Path) -> None:
    location = f"s3://bucket/rounds-{tmp_path.name}"
    segments = 4
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute(
                    "CREATE TEXT SEARCH DICTIONARY words AS "
                    "split_by_non_alpha(case := 'lower') "
                    "WITH (frequency, position, norm)")
                conn.execute("CREATE TABLE docs(id INTEGER, body TEXT) "
                             "WITH (compaction_interval = 0) TABLESPACE idx")
                conn.execute(
                    "CREATE INDEX docs_body ON docs USING inverted(id, body words)")
                for segment in range(segments):
                    conn.execute(
                        "INSERT INTO docs SELECT i, CASE i % 10 WHEN 0 THEN 'alpha' "
                        "WHEN 1 THEN 'beta' ELSE 'gamma' END "
                        f"FROM range({segment * 1000}, {(segment + 1) * 1000}) t(i)")
                    conn.execute("VACUUM (FLUSH_TABLE) docs")
                conn.execute("SET GLOBAL threads = 2")
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.latency = ONE_ROUND_LATENCY
                fake.log = []
                rows = conn.execute(
                    "SELECT id FROM docs_body WHERE body @@ to_tsquery('alpha beta') "
                    "ORDER BY BM25(docs_body.tableoid) DESC LIMIT 1000").fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
    assert sorted(row[0] for row in rows) == [
        i for i in range(segments * 1000) if i % 10 < 2]
    assert len(_one_round(log, ".doc")) <= segments
    assert len(_one_round(log, ".col")) == segments


def test_cold_late_materialization_reads_columns_in_one_round(
        tmp_path: Path) -> None:
    location = f"s3://bucket/lookup-{tmp_path.name}"
    query = ("SELECT * FROM wide WHERE a LIKE '%ab%' "
             "ORDER BY b LIMIT 5")
    segments, segment_rows = 8, 25000
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute(
                    "CREATE TABLE wide(id BIGINT, a TEXT, b TEXT, c TEXT, d TEXT, e TEXT, "
                    "f TEXT) WITH (compaction_interval = 0) TABLESPACE idx")
                for segment in range(segments):
                    first = f"i % {segment_rows} = 0"
                    conn.execute(
                        f"INSERT INTO wide SELECT i, CASE WHEN {first} THEN 'ab' ELSE '' END "
                        f"|| md5(i::TEXT), CASE WHEN {first} THEN ' ' || i::TEXT "
                        "ELSE md5((-i)::TEXT) END, "
                        + ", ".join(f"md5((i + {k})::TEXT) || md5((i * {k})::TEXT)"
                                    for k in (2, 3, 4, 5))
                        + f" FROM range({segment * segment_rows}, "
                        f"{(segment + 1) * segment_rows}) t(i)")
                    conn.execute("VACUUM (FLUSH_TABLE) wide")
                plan = "\n".join(row[-1] for row in conn.execute(
                    "EXPLAIN " + query).fetchall())
                expected = conn.execute(query).fetchall()
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                conn.execute("SELECT a, b FROM wide").fetchall()
                fake.latency = ONE_ROUND_LATENCY
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
    assert "LOOKUP_JOIN" in plan, plan
    assert rows == expected
    assert len(_one_round(log, ".col")) >= 4, log


@pytest.mark.parametrize("query", [
    "SELECT count(*) FROM narrow WHERE v <> 0",
    "SELECT v % 7, count(*) FROM narrow WHERE v <> 0 GROUP BY ALL ORDER BY ALL",
    "SELECT sum(v % 7) FROM narrow",
])
def test_cold_column_scan_reads_its_columns_in_one_round(
        tmp_path: Path, query: str) -> None:
    location = f"s3://bucket/scan-{tmp_path.name}"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute(
                    "CREATE TABLE narrow WITH (compaction_interval = 0) TABLESPACE idx AS "
                    "SELECT i AS id, hash(i) AS v FROM range(2000000) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) narrow")
                expected = conn.execute(query).fetchall()
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.latency = ONE_ROUND_LATENCY
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
    assert rows == expected
    _one_round(log, ".col")


def test_a_cold_column_scan_keeps_reading_ahead_of_its_workers(tmp_path: Path) -> None:
    location = f"s3://bucket/ahead-{tmp_path.name}"
    query = "SELECT sum(v % 7) FROM wide"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute(
                    "CREATE TABLE wide WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT hash(i) AS v FROM range(12000000) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) wide")
                conn.execute("SET threads = 2")
                expected = conn.execute(query).fetchall()
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.latency = 0.05
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
                with fake.lock:
                    segments = {key for (_, key) in fake.objects
                                if key.startswith(f"ahead-{tmp_path.name}/")
                                and key.endswith(".col")}
        finally:
            server.stop()
    assert rows == expected
    reads = sorted((entry for entry in log if entry["key"].endswith(".col")),
                   key=lambda entry: entry["began"])
    assert len(segments) >= 8, segments
    assert {entry["key"] for entry in reads} == segments, reads
    assert _rounds(reads) <= 10, _rounds(reads)


def test_copied_texts_outlive_the_blocks_they_came_from(tmp_path: Path) -> None:
    """One vector of hits holds texts of a dictionary block and of a short one without a dictionary, and another session
    makes both blocks leave memory before the new table is written."""
    location = f"s3://bucket/outlive-{tmp_path.name}"
    group, rows, segments = 40960, 40965, 4
    text = "CASE WHEN i % {rows} < {group} THEN 'string number ' || i % 500 || ' of many' ELSE md5(i::TEXT) END"
    text = text.format(rows=rows, group=group)
    stop = threading.Event()

    def evict() -> None:
        with server.connect() as conn:
            conn.execute("SET threads = 1")
            while not stop.is_set():
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                conn.execute("SELECT count(*), sum(hash(s)), sum(hash(body)) FROM docs WHERE id % 3 = 1").fetchall()

    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        evictor = threading.Thread(target=evict)
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute("CREATE TEXT SEARCH DICTIONARY words AS "
                             "split_by_non_alpha(case := 'lower')")
                conn.execute("CREATE TABLE docs(id BIGINT, s TEXT, cut TEXT, b BYTEA, body TEXT) "
                             f"WITH (compaction_interval = 0, row_group_size = {group}) TABLESPACE idx")
                conn.execute("CREATE INDEX docs_body ON docs USING inverted(id, body words)")
                for first in range(0, segments * rows, rows):
                    conn.execute(
                        "INSERT INTO docs SELECT id, s, s, s::BYTEA, body FROM (SELECT i AS id, "
                        f"{text} AS s, CASE WHEN i % 40 = 7 OR i % {rows} >= {group} THEN 'rare' ELSE 'common' END "
                        f"AS body FROM range({first}, {first + rows}) t(i)) r")
                    conn.execute("VACUUM (FLUSH_TABLE) docs")
                blocks = conn.execute(
                    "SELECT DISTINCT column_name, segment_info NOT LIKE '%dict%', count "
                    "FROM pragma_storage_info('docs', include_segment_info := true) "
                    "WHERE column_name IN ('s', 'cut', 'b') "
                    "AND segment_type <> 'VALIDITY' ORDER BY ALL").fetchall()
                evictor.start()
                wrong = []
                for _ in range(4):
                    conn.execute("CREATE OR REPLACE TABLE copy WITH (compaction_interval = 0) AS "
                                 "SELECT id, s, left(cut, 21) AS cut, b, "
                                 f"CASE WHEN id = {segments * rows - 1} THEN length(pg_sleep(0.5)::TEXT) END AS slept "
                                 "FROM docs_body WHERE body @@ 'rare'")
                    wrong += conn.execute(
                        "SELECT c.id, c.b FROM copy c JOIN docs d USING (id) WHERE c.s IS DISTINCT FROM d.s "
                        "OR c.cut IS DISTINCT FROM left(d.cut, 21) OR c.b IS DISTINCT FROM d.b LIMIT 3").fetchall()
        finally:
            stop.set()
            if evictor.ident is not None:
                evictor.join()
            server.stop()
    assert blocks == [(column, short, rows - group if short else group)
                      for column in ("b", "cut", "s") for short in (False, True)], blocks
    assert not wrong, wrong


def _fetched_and_stored(fake: FakeS3, log: list[dict]) -> tuple[int, int]:
    with fake.lock:
        stored = [len(obj.data) for (_, key), obj in fake.objects.items()
                  if key.endswith(".col")]
    assert len(stored) == 1, stored
    fetched = 0
    for entry in log:
        if entry["key"].endswith(".col"):
            first, _, last = entry["range"].removeprefix("bytes=").partition("-")
            fetched += int(last) - int(first) + 1
    return fetched, stored[0]


def test_a_cold_column_scan_skips_the_row_groups_a_filter_over_two_columns_rules_out(
        tmp_path: Path) -> None:
    location = f"s3://bucket/pruned-pairs-{tmp_path.name}"
    query = "SELECT sum(a % 7) FROM pairs WHERE b > a"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TABLE pairs WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT a, CASE WHEN a < 153722867280912930 "
                    "THEN 4611686018427387903 ELSE 0 END AS b "
                    "FROM (SELECT hash(i) // 4 AS a FROM range(6000000) t(i)) ORDER BY a")
                conn.execute("VACUUM (FLUSH_TABLE) pairs")
                expected = conn.execute(query).fetchall()
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
        fetched, stored = _fetched_and_stored(fake, log)
    assert rows == expected
    assert 0 < fetched * 4 < stored, (fetched, stored)


def test_a_cold_column_scan_skips_the_row_groups_its_filter_rules_out(tmp_path: Path) -> None:
    location = f"s3://bucket/pruned-{tmp_path.name}"
    query = "SELECT sum(k % 7) FROM sorted WHERE k < 184467440737095516"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TABLE sorted WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT hash(i) AS k FROM range(6000000) t(i) ORDER BY k")
                conn.execute("VACUUM (FLUSH_TABLE) sorted")
                conn.execute("RESET threads")
                expected = conn.execute(query).fetchall()
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
        fetched, stored = _fetched_and_stored(fake, log)
    assert rows == expected
    assert 0 < fetched * 4 < stored, (fetched, stored)


def test_a_cold_scan_of_runs_leaves_the_other_columns_when_its_filter_passes_no_run(
        tmp_path: Path) -> None:
    location = f"s3://bucket/runs-{tmp_path.name}"
    query = "SELECT DISTINCT * FROM runs WHERE k % 1000003 = 5"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TABLE runs WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT (hash(i // 4) % 2000000000)::INTEGER AS k, "
                    "hash(i // 4 + 1) AS a, hash(i // 4 + 2) AS b, hash(i // 4 + 3) AS c "
                    "FROM range(1500000) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) runs")
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
        fetched, stored = _fetched_and_stored(fake, log)
    assert rows == []
    assert 0 < fetched * 3 < stored, (fetched, stored)


def test_cold_lengths_of_texts_leave_the_texts(tmp_path: Path) -> None:
    location = f"s3://bucket/lengths-{tmp_path.name}"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TABLE notes WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT i, CASE WHEN i % 7 = 0 THEN '' "
                    "ELSE md5(i::TEXT) || md5((-i)::TEXT) || repeat('.', (i % 5)::INTEGER) "
                    "END AS note FROM range(400000) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) notes")
                for query in ("SELECT count(DISTINCT octet_length(note)) FROM notes",
                              "SELECT avg(strlen(note)) FROM notes WHERE note <> ''",
                              "SELECT count(*) FROM notes WHERE note = ''"):
                    expected = conn.execute(
                        query.replace("octet_length(note)", "length(note || '')")
                        .replace("strlen(note)", "length(note || '')")).fetchall()
                    conn.execute("SET GLOBAL enable_external_file_cache = false")
                    conn.execute("SET GLOBAL enable_external_file_cache = true")
                    fake.log = []
                    rows = conn.execute(query).fetchall()
                    log, fake.log = fake.log, None
                    fetched, stored = _fetched_and_stored(fake, log)
                    assert rows == expected, query
                    assert 0 < fetched * 5 < stored, (query, fetched, stored)
        finally:
            server.stop()


def _describe_reads(reads: list[dict], others: list[dict]) -> str:
    def first_byte(entry: dict) -> int:
        return int(entry["range"].removeprefix("bytes=").partition("-")[0])

    start = min((entry["began"] for entry in reads), default=0)
    begins = {first_byte(entry) for entry in others}
    return "\n".join(
        f"{entry['range']} from {entry['began'] - start:.4f} to {entry['ended'] - start:.4f} s"
        + ("" if first_byte(entry) in begins else ", only here")
        for entry in sorted(reads, key=first_byte))


def test_a_cold_filtered_scan_asks_for_the_projected_columns_of_a_row_group_together(
        tmp_path: Path) -> None:
    location = f"s3://bucket/projected-{tmp_path.name}"
    queries = ["SELECT sum(a % 7) FROM cols WHERE k > 9223372036854775807",
               "SELECT sum(a % 7), sum(b % 7), sum(c % 7), sum(d % 7) FROM cols "
               "WHERE k > 9223372036854775807"]
    rows = []
    logs = []
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TABLE cols WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT hash(i) AS k, hash(i + 1) AS a, hash(i + 2) AS b, "
                    "hash(i + 3) AS c, hash(i + 4) AS d FROM range(1500000) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) cols")
                conn.execute("SET threads = 2")
                expected = [conn.execute(query).fetchall() for query in queries]
                for query in queries:
                    conn.execute("SET GLOBAL enable_external_file_cache = false")
                    conn.execute("SET GLOBAL enable_external_file_cache = true")
                    fake.latency = 0.05
                    fake.log = []
                    rows.append(conn.execute(query).fetchall())
                    logs.append(fake.log)
                    fake.log = None
        finally:
            server.stop()
    assert rows == expected
    one, four = ([entry for entry in log if entry["key"].endswith(".col")]
                 for log in logs)
    assert len({entry["key"] for entry in four}) == 1, four
    assert 0 < len(one) == len(four), (
        f"one column:\n{_describe_reads(one, four)}\nfour columns:\n{_describe_reads(four, one)}")


def test_sessions_that_run_a_cold_filtered_scan_at_once_send_its_requests_once(
        tmp_path: Path) -> None:
    location = f"s3://bucket/sessions-{tmp_path.name}"
    query = ("SELECT sum(a % 7), sum(b % 7), sum(c % 7), sum(d % 7) FROM cols "
             "WHERE k > 9223372036854775807")
    logs = []
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")

        def run(start: threading.Barrier) -> list[tuple]:
            with server.connect() as session:
                session.execute("SET threads = 2")
                start.wait()
                return session.execute(query).fetchall()

        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TABLE cols WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT hash(i) AS k, hash(i + 1) AS a, hash(i + 2) AS b, "
                    "hash(i + 3) AS c, hash(i + 4) AS d FROM range(1500000) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) cols")
                expected = conn.execute(query).fetchall()
                fake.latency = 0.02
                for sessions in [1] + [4] * 10:
                    conn.execute("SET GLOBAL enable_external_file_cache = false")
                    conn.execute("SET GLOBAL enable_external_file_cache = true")
                    fake.log = []
                    start = threading.Barrier(sessions, timeout=60)
                    with ThreadPoolExecutor(sessions) as pool:
                        rows = list(pool.map(run, [start] * sessions))
                    log, fake.log = fake.log, None
                    assert rows == [expected] * sessions
                    logs.append([entry for entry in log if entry["key"].endswith(".col")])
        finally:
            server.stop()
    alone, *together = logs
    assert alone
    for reads in together:
        assert sorted(entry["range"] for entry in reads) == sorted(
            entry["range"] for entry in alone), (
                f"one session:\n{_describe_reads(alone, reads)}\n"
                f"four sessions:\n{_describe_reads(reads, alone)}")


def test_a_cold_filtered_scan_asks_ahead_only_for_the_rows_its_filter_leaves(
        tmp_path: Path) -> None:
    location = f"s3://bucket/ahead-pruned-{tmp_path.name}"
    query = "SELECT sum(v % 7) FROM sorted WHERE k < 8301034833169298227"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TABLE sorted WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT hash(i) AS k, hash(i + 1) AS v "
                    "FROM range(1500000) t(i) ORDER BY k")
                conn.execute("VACUUM (FLUSH_TABLE) sorted")
                expected = conn.execute(query).fetchall()
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.latency = 0.05
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
        with fake.lock:
            stored = [len(obj.data) for (_, key), obj in fake.objects.items()
                      if key.endswith(".col")]
    assert rows == expected
    assert len(stored) == 1, stored
    reads = sorted((entry for entry in log if entry["key"].endswith(".col")),
                   key=lambda entry: entry["began"])
    fetched = 0
    for entry in reads:
        first, _, last = entry["range"].removeprefix("bytes=").partition("-")
        fetched += int(last) - int(first) + 1
    assert stored[0] * 4 < fetched * 10 < stored[0] * 6, (fetched, stored)
    assert _rounds(reads) <= 4, _rounds(reads)


ROW_GROUP = 122880


def _col_reads(log: list[dict]) -> tuple[list[dict], int]:
    reads = sorted((entry for entry in log if entry["key"].endswith(".col")),
                   key=lambda entry: entry["began"])
    fetched = 0
    for entry in reads:
        first, _, last = entry["range"].removeprefix("bytes=").partition("-")
        fetched += int(last) - int(first) + 1
    return reads, fetched


def _cold_search(tmp_path: Path, name: str, body: str, groups: int,
                 query: str) -> tuple[list[dict], int, int]:
    """The .col requests of [query] over a one-segment table of [groups] row groups whose body is [body], the bytes
    they fetched and the bytes of the file."""
    location = f"s3://bucket/{name}-{tmp_path.name}"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                conn.execute(
                    "CREATE TEXT SEARCH DICTIONARY words AS "
                    "split_by_non_alpha(case := 'lower')")
                conn.execute(
                    "CREATE TABLE logs(body TEXT, v UBIGINT) "
                    "WITH (compaction_interval = 0) TABLESPACE idx")
                conn.execute(
                    "CREATE INDEX logs_body ON logs USING inverted(body words)")
                conn.execute(
                    f"INSERT INTO logs SELECT {body}, hash(i) "
                    f"FROM range({groups * ROW_GROUP}) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) logs")
                expected = conn.execute(query).fetchall()
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.latency = 0.05
                fake.log = []
                rows = conn.execute(query).fetchall()
                log, fake.log = fake.log, None
        finally:
            server.stop()
        with fake.lock:
            stored = [len(obj.data) for (_, key), obj in fake.objects.items()
                      if key.endswith(".col")]
    assert rows == expected
    assert len(stored) == 1, stored
    reads, fetched = _col_reads(log)
    return reads, fetched, stored[0]


def test_a_cold_search_that_matches_every_row_group_reads_its_columns_ahead(
        tmp_path: Path) -> None:
    groups = 48
    reads, fetched, stored = _cold_search(
        tmp_path, "search-ahead", "'alpha'", groups,
        "SELECT v % 7, count(*) FROM logs WHERE body @@ 'alpha' "
        "GROUP BY ALL ORDER BY ALL")
    assert fetched * 10 >= stored * 9, (fetched, stored)
    assert len(reads) * 3 <= groups * 2, len(reads)
    assert _rounds(reads) <= 12, _rounds(reads)


def test_a_cold_search_that_matches_few_row_groups_reads_little_past_them(
        tmp_path: Path) -> None:
    groups = 48
    reads, fetched, stored = _cold_search(
        tmp_path, "search-sparse",
        f"CASE WHEN (i // {ROW_GROUP}) % 8 = 0 THEN 'alpha' ELSE 'beta' END",
        groups,
        "SELECT v % 7, count(*) FROM logs WHERE body @@ 'alpha' "
        "GROUP BY ALL ORDER BY ALL")
    assert 0 < fetched * 3 < stored, (fetched, stored)


@pytest.mark.parametrize("query", [
    "SELECT count(*) FROM logs WHERE body @@ ts_regexp('c.che')",
    "SELECT id FROM logs WHERE body @@ 'cache' "
    "ORDER BY BM25(logs.tableoid) DESC, id LIMIT 10",
    "SELECT body, count(*) FROM logs WHERE body @@ 'cache' GROUP BY ALL",
])
def test_a_repeated_query_reads_nothing_from_the_store(
        tmp_path: Path, query: str) -> None:
    location = f"s3://bucket/repeat-{tmp_path.name}"
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret", "bucket"),
                           location)
            with server.connect() as conn:
                conn.execute(
                    "CREATE TEXT SEARCH DICTIONARY words AS "
                    "split_by_non_alpha(case := 'lower') "
                    "WITH (frequency, position, norm)")
                conn.execute(
                    "CREATE TABLE logs WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT 0 AS id, '' AS body WHERE false")
                conn.execute("CREATE INDEX logs_body ON logs USING inverted(body words)")
                conn.execute("SET threads = 1")
                for segment in range(4):
                    conn.execute(
                        "INSERT INTO logs SELECT i, concat_ws(' ', "
                        "'svc' || (hash(i) % 50), "
                        "CASE WHEN hash(i * 5) % 100 < 6 THEN 'cache' END, "
                        "'w' || (hash(i * 3) % 3000)) "
                        f"FROM range({segment * 2000000}, {(segment + 1) * 2000000}) t(i)")
                    conn.execute("VACUUM (FLUSH_TABLE) logs")
                conn.execute("RESET threads")
                conn.execute("SET GLOBAL threads = 8")
                conn.execute("SET GLOBAL enable_external_file_cache = false")
                conn.execute("SET GLOBAL enable_external_file_cache = true")
                fake.latency = 0.02
                first = sorted(conn.execute(query).fetchall())
                fake.log = []
                repeated = time.monotonic()
                repeats = [sorted(conn.execute(query).fetchall()) for _ in range(12)]
                reads = [entry["key"] for entry in fake.log
                         if entry["began"] >= repeated]
                fake.log = None
        finally:
            server.stop()
    assert repeats == [first] * 12
    assert reads == []


def test_cold_count_reads_its_postings_in_one_round(tmp_path: Path) -> None:
    location = f"s3://bucket/counts-{tmp_path.name}"
    segments = 4
    with FakeS3() as fake:
        server = _Server(tmp_path / "data")
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret",
                                          "bucket"), location)
            with server.connect() as conn:
                conn.execute(
                    "CREATE TEXT SEARCH DICTIONARY words AS "
                    "split_by_non_alpha(case := 'lower') "
                    "WITH (frequency, position, norm)")
                conn.execute("CREATE TABLE docs(id INTEGER, body TEXT) "
                             "WITH (compaction_interval = 0) TABLESPACE idx")
                conn.execute(
                    "CREATE INDEX docs_body ON docs USING inverted(id, body words)")
                for segment in range(segments):
                    conn.execute(
                        "INSERT INTO docs SELECT i, CASE i % 10 WHEN 0 THEN 'alpha beta' "
                        "WHEN 1 THEN 'beta alpha' ELSE 'gamma' END "
                        f"FROM range({segment * 1000}, {(segment + 1) * 1000}) t(i)")
                    conn.execute("VACUUM (FLUSH_TABLE) docs")
                conn.execute("SET GLOBAL threads = 2")
                fake.latency = ONE_ROUND_LATENCY

                def cold_count(query: str) -> tuple[int, list[dict]]:
                    conn.execute("SET GLOBAL enable_external_file_cache = false")
                    conn.execute("SET GLOBAL enable_external_file_cache = true")
                    fake.log = []
                    count = conn.execute(
                        "SELECT count(*) FROM docs_body WHERE body @@ to_tsquery(%s)",
                        (query,)).fetchone()[0]
                    log, fake.log = fake.log, None
                    return count, log

                term, term_log = cold_count("alpha")
                phrase, phrase_log = cold_count('"alpha beta"')
        finally:
            server.stop()
    assert term == segments * 200
    assert not [entry for entry in term_log
                if entry["key"].endswith((".doc", ".pos"))], term_log
    assert phrase == segments * 100
    by_segment = collections.defaultdict(list)
    for entry in phrase_log:
        name = entry["key"].rsplit("/", 1)[-1]
        if name.endswith((".doc", ".pos")):
            by_segment[name.split(".")[0]].append(entry)
    assert len(by_segment) == segments, phrase_log
    for reads in by_segment.values():
        assert {entry["key"].rsplit(".", 1)[-1] for entry in reads} == {"doc", "pos"}, reads
        assert max(entry["began"] for entry in reads) < min(
            entry["ended"] for entry in reads), reads


def test_after_a_restart_only_a_ranked_query_reads_norms(tmp_path: Path) -> None:
    location = f"s3://bucket/restart-{tmp_path.name}"
    datadir = tmp_path / "data"
    with FakeS3() as fake:
        server = _Server(datadir)
        try:
            assert server.wait_ready(), server.output()
            _create_secret(server, _Store(fake.endpoint, "key", "secret", "bucket"),
                           location)
            with server.connect() as conn:
                conn.execute(
                    "CREATE TEXT SEARCH DICTIONARY words AS "
                    "split_by_non_alpha(case := 'lower') "
                    "WITH (frequency, position, norm)")
                conn.execute(
                    "CREATE TABLE logs WITH (compaction_interval = 0) "
                    "TABLESPACE idx AS SELECT 0 AS id, '' AS body WHERE false")
                conn.execute("CREATE INDEX logs_body ON logs USING inverted(body words)")
                conn.execute(
                    "INSERT INTO logs SELECT i, concat_ws(' ', 'w' || (hash(i) % 300000), "
                    "CASE WHEN i % 100 = 0 THEN 'cache' END) FROM range(1000000) t(i)")
                conn.execute("VACUUM (FLUSH_TABLE) logs")
        finally:
            server.stop()
        server = _Server(datadir)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn:
                fake.log = []
                count = conn.execute(
                    "SELECT count(*) FROM logs WHERE body @@ 'cache'").fetchone()[0]
                counted, fake.log = fake.log, []
                ranked = conn.execute(
                    "SELECT id FROM logs WHERE body @@ 'cache' "
                    "ORDER BY BM25(logs.tableoid) DESC, id LIMIT 10").fetchall()
                scored, fake.log = fake.log, None
        finally:
            server.stop()
    assert count == 10000
    assert len(ranked) == 10
    assert not [entry for entry in counted if entry["key"].endswith(".nrm")], counted
    assert [entry for entry in scored if entry["key"].endswith(".nrm")], scored


PAGE = 4096


def _faults_and_reads(pid: int) -> tuple[int, int]:
    """The major page faults of process [pid] and the bytes it has read from storage."""
    faults = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[9])
    io = dict(line.split(": ") for line in Path(f"/proc/{pid}/io").read_text().splitlines())
    return faults, int(io["read_bytes"])


def _zstd_frame(content: bytes) -> bytes:
    """A zstd frame that stores [content] in uncompressed blocks."""
    size = 1 << 17
    parts = [b"\x28\xb5\x2f\xfd\xa0", len(content).to_bytes(4, "little")]
    for at in range(0, len(content), size):
        block = content[at:at + size]
        is_last = at + size >= len(content)
        parts += [(len(block) << 3 | is_last).to_bytes(3, "little"), block]
    return b"".join(parts)


def _write_parquet(conn, path: Path, rows: int) -> str:
    conn.execute(
        "COPY (SELECT md5(i::TEXT) || md5((-i)::TEXT) AS v "
        f"FROM range({rows}) t(i)) TO '{path}' "
        "(FORMAT parquet, COMPRESSION uncompressed)")
    return f"read_parquet('{path}')"


def _write_two_zstd_frames(conn, path: Path, rows: int) -> str:
    lines = [hashlib.sha256(b"%d" % row).hexdigest() + "\n" for row in range(rows)]
    path.write_bytes(b"".join(
        _zstd_frame("".join(half).encode())
        for half in (lines[:rows // 2], lines[rows // 2:])))
    return (f"read_csv('{path}', compression = 'zstd', header = false, "
            "columns = {'v': 'VARCHAR'})")


@pytest.mark.parametrize("write", [_write_parquet, _write_two_zstd_frames])
def test_a_local_file_not_in_the_page_cache_is_read_in_large_requests(
        tmp_path: Path, write) -> None:
    path = tmp_path / "cold"
    rows = 500000
    server = _Server(tmp_path / "data")
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            source = write(conn, path, rows)
            fd = os.open(path, os.O_RDONLY)
            try:
                os.fsync(fd)
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            finally:
                os.close(fd)
            faults, read = _faults_and_reads(server.proc.pid)
            result = conn.execute(f"SELECT count(*), sum(length(v)) FROM {source}").fetchone()
            after = _faults_and_reads(server.proc.pid)
    finally:
        server.stop()
    faults, read = after[0] - faults, after[1] - read
    size = path.stat().st_size
    assert result == (rows, rows * 64)
    assert read * 10 >= size * 9, (read, size)
    assert faults * PAGE * 4 < size, (faults, size // PAGE)


def test_a_cold_distinct_reads_the_values_and_not_which_row_has_which(tmp_path: Path) -> None:
    datadir = tmp_path / "data"

    def cold(query: str) -> tuple[list, int]:
        server = _Server(datadir)
        try:
            assert server.wait_ready(), server.output()
            for path in (datadir / "segments").iterdir():
                fd = os.open(path, os.O_RDONLY)
                try:
                    os.fsync(fd)
                    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
                finally:
                    os.close(fd)
            with server.connect() as conn:
                conn.execute("SET threads = 1")
                _, before = _faults_and_reads(server.proc.pid)
                rows = conn.execute(query).fetchall()
                return rows, _faults_and_reads(server.proc.pid)[1] - before
        finally:
            server.stop()

    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            conn.execute(
                "CREATE TABLE visits WITH (compaction_interval = 0) AS "
                "SELECT hash(i) AS visitor, 'country ' || hash(i, 1) % 200 AS country "
                "FROM range(4000000) t(i)")
            conn.execute("VACUUM (FLUSH_TABLE) visits")
    finally:
        server.stop()
    counted, whole = cold("SELECT country, count(*) FROM visits GROUP BY country")
    countries, needed = cold("SELECT DISTINCT country FROM visits")
    assert sorted(row[0] for row in counted) == sorted(row[0] for row in countries)
    assert len(countries) == 200
    assert 0 < needed * 3 < whole, (needed, whole)
