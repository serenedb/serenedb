"""pg-wire COPY ... FROM STDIN / TO STDOUT against SereneDB."""

from __future__ import annotations

import gzip
import io
import json
import os
import shutil
import struct
import subprocess
import threading
import time
import uuid
from pathlib import Path

import psycopg
import pytest
from spec_loader import conn_kwargs


@pytest.fixture()
def conn() -> psycopg.Connection:
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    yield c
    c.close()


@pytest.fixture()
def table_name() -> str:
    return f"copy_probe_{uuid.uuid4().hex[:12]}"


@pytest.fixture()
def shared_path(tmp_path: Path) -> Path:
    shared = os.environ.get("SDB_DRV_SHARED_DIR")
    if not shared:
        yield tmp_path
        return
    path = Path(shared) / f"{tmp_path.name}-{uuid.uuid4().hex[:8]}"
    path.mkdir(parents=True)
    yield path
    shutil.rmtree(path, ignore_errors=True)


def _create_int_varchar(conn: psycopg.Connection, table: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table}"(x INT, label VARCHAR)')


def _drop(conn: psycopg.Connection, table: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS public."{table}"')


@pytest.mark.parametrize("options, payload, expected", [
    ("FORMAT csv", gzip.compress(b'1,"one\ntwo"\n'), [(1, "one\ntwo")]),
    ("FORMAT csv, FILE_COMPRESSION gzip", gzip.compress(b"1,ok\n"), [(1, "ok")]),
    ("FORMAT csv, SAMPLE_SIZE 1000, COMPRESSION gzip", gzip.compress(b"1,ok\n"), [(1, "ok")]),
    ("FORMAT csv, SAMPLE_SIZE 1000, FILE_COMPRESSION gzip", gzip.compress(b"1,ok\n"), [(1, "ok")]),
    ("FORMAT csv, SAMPLE_SIZE 1000, COMPRESSION gzip, FILE_COMPRESSION gzip", gzip.compress(b"1,ok\n"), [(1, "ok")]),
    ("FORMAT csv, AUTO_DETECT true, COMPRESSION gzip", gzip.compress(b"1,ok\n"), [(1, "ok")]),
    ("FORMAT csv, FILE_COMPRESSION none", b"2,raw\n", [(2, "raw")]),
    ("FORMAT json, COMPRESSION gzip", gzip.compress(b'{"x":3,"label":"alias"}\n'), [(3, "alias")]),
    ("FORMAT ndjson, COMPRESSION gzip", gzip.compress(b'{"x":3,"label":"alias"}\n'), [(3, "alias")]),
    ("FORMAT jsonl, COMPRESSION gzip", gzip.compress(b'{"x":3,"label":"alias"}\n'), [(3, "alias")]),
    ("FORMAT json", gzip.compress(b'{"x":3,"label":"fragmented"}\n'), [(3, "fragmented")]),
    ("FORMAT text", gzip.compress(b"1\tone\n\\.\n2\ttwo\n"), [(1, "one")]),
    ("FORMAT csv", gzip.compress(b"1,a\n") + gzip.compress(b"2,b\n"), [(1, "a"), (2, "b")]),
    ("FORMAT csv", b"", []),
])
def test_copy_stdin_file_compression(conn, table_name, options, payload, expected):
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN ({options})') as cp:
                for byte in payload:
                    cp.write(bytes([byte]))
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == expected
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize("options, key", [
    ("COMPRESSION lz4", "compression"),
    ("FILE_COMPRESSION lz4", "file_compression"),
    ("COMPRESSION gzip, FILE_COMPRESSION none", "compression"),
    ("FILE_COMPRESSION none, COMPRESSION gzip", "compression"),
])
@pytest.mark.parametrize("reader_options", ["", "SAMPLE_SIZE 1000, "])
def test_copy_invalid_codec(conn, options, key, reader_options):
    conn.execute("CREATE TEMP TABLE bad_codec(id int)")
    with pytest.raises(psycopg.errors.InvalidParameterValue, match=key):
        with conn.cursor().copy(f"COPY bad_codec FROM STDIN (FORMAT csv, {reader_options}{options})"):
            pytest.fail("invalid codec accepted before CopyInResponse")


@pytest.mark.parametrize("codec", ["gzip", "zstd"])
def test_copy_stdin_empty_explicit_codec(conn, codec):
    conn.execute("CREATE TEMP TABLE empty_codec(id int)")
    with pytest.raises(psycopg.Error, match=f"Input is not a {codec.upper()} stream"):
        with conn.cursor().copy(f"COPY empty_codec FROM STDIN (FILE_COMPRESSION {codec})"):
            pass


def test_copy_stdin_incomplete_signature(conn):
    conn.execute("CREATE TEMP TABLE short_prefix(label text)")
    with conn.cursor().copy("COPY short_prefix FROM STDIN") as cp:
        cp.write(b"P*")
    assert conn.execute("SELECT label FROM short_prefix").fetchall() == [("P*",)]


def test_copy_stdin_truncated_gzip_rolls_back(conn, table_name):
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.Error):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN (FORMAT csv)') as cp:
                    cp.write(gzip.compress(b"1,one\n2,two\n")[:-4])
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)


def test_copy_stdin_compressed_copy_fail(conn):
    conn.execute("CREATE TEMP TABLE interrupted(id int)")
    with pytest.raises(RuntimeError, match="stop upload"):
        with conn.cursor().copy("COPY interrupted FROM STDIN (FORMAT csv)") as cp:
            cp.write(gzip.compress(b"1\n" * 32768)[:-4])
            raise RuntimeError("stop upload")
    assert conn.execute("SELECT count(*) FROM interrupted").fetchone() == (0,)


def test_copy_stdin_cancel_compressed_upload(conn):
    conn.execute("CREATE TEMP TABLE interrupted(id int)")
    with pytest.raises(psycopg.errors.QueryCanceled):
        with conn.cursor().copy("COPY interrupted FROM STDIN (FORMAT csv)") as cp:
            cp.write(gzip.compress(b"1\n" * 32768))
            conn.cancel()
    assert conn.execute("SELECT count(*) FROM interrupted").fetchone() == (0,)


@pytest.mark.parametrize("fmt, payload", [("csv", b"42\n"), ("text", b"42\n\\.\n")])
def test_copy_stdin_rejects_bad_gzip_checksum(conn, fmt, payload):
    conn.execute("CREATE TEMP TABLE damaged(id int)")
    packed = bytearray(gzip.compress(payload))
    packed[-8] ^= 1
    with pytest.raises(psycopg.errors.BadCopyFileFormat, match="Failed to decode GZIP"):
        with conn.cursor().copy(f"COPY damaged FROM STDIN (FORMAT {fmt})") as cp:
            cp.write(bytes(packed[:-8]))
            cp.write(bytes(packed[-8:]))
    assert conn.execute("SELECT count(*) FROM damaged").fetchone() == (0,)


def test_copy_stdin_zstd_fragmented(conn, table_name):
    payload = b"1,ok\n"
    frame = bytes.fromhex("502a4d180000000028b52ffd20") + bytes([len(payload)])
    frame += ((len(payload) << 3) | 1).to_bytes(3, "little") + payload
    _create_int_varchar(conn, table_name)
    try:
        for mode in ("auto", "zstd"):
            with conn.cursor().copy(f'COPY public."{table_name}" FROM STDIN '
                                    f"(FORMAT csv, FILE_COMPRESSION {mode})") as cp:
                for byte in frame:
                    cp.write(bytes([byte]))
        assert conn.execute(f'SELECT count(*) FROM public."{table_name}"').fetchone() == (2,)
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize("options, layers", [
    ("FORMAT csv", 2),
    ("FORMAT csv, SAMPLE_SIZE 1000, COMPRESSION gzip", 2),
    ("FORMAT csv, SAMPLE_SIZE 1000, COMPRESSION none", 1),
])
def test_copy_stdin_decodes_one_layer(conn, table_name, options, layers):
    payload = b"1,ok\n"
    for _ in range(layers):
        payload = gzip.compress(payload)
    _create_int_varchar(conn, table_name)
    try:
        with pytest.raises(psycopg.Error):
            with conn.cursor().copy(f'COPY public."{table_name}" FROM STDIN ({options})') as cp:
                cp.write(payload)
        assert conn.execute(f'SELECT count(*) FROM public."{table_name}"').fetchone() == (0,)
    finally:
        _drop(conn, table_name)


def test_psql_copy_from_gzip_program(conn, tmp_path):
    path = tmp_path / "rows.csv.gz"
    path.write_bytes(gzip.compress(b"1,alpha\n2,beta\n"))
    result = subprocess.run(
        ["psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", conn.info.host,
         "-p", str(conn.info.port), "-U", conn.info.user, "-d", conn.info.dbname,
         "-c", "CREATE TEMP TABLE imported(id int, label text)",
         "-c", "\\copy imported FROM PROGRAM 'gzip -dc rows.csv.gz' WITH (FORMAT csv)",
         "-c", "SELECT id, label FROM imported ORDER BY id"],
        cwd=tmp_path, text=True, capture_output=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines()[-2:] == ["1|alpha", "2|beta"]


@pytest.mark.parametrize(
    "fmt,payload",
    [
        ("TEXT", b"1\tone\n2\ttwo\n3\tthree\n"),
        ("CSV",  b"1,one\n2,two\n3,three\n"),
    ],
    ids=["text", "csv"],
)
def test_copy_from_stdin(conn: psycopg.Connection, table_name: str,
                          fmt: str, payload: bytes) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(
                f'COPY public."{table_name}" FROM STDIN (FORMAT {fmt})'
            ) as cp:
                cp.write(payload)
            cur.execute(
                f'SELECT count(*), sum(x) FROM public."{table_name}"')
            n, s = cur.fetchone()
            assert n == 3
            assert s == 6
    finally:
        _drop(conn, table_name)


_STREAM_ROWS = 400_000


def _stream_payload(fmt: str, bad_line: int | None = None) -> bytes:
    rows = []
    for i in range(_STREAM_ROWS):
        label = f"row {i} " + "x" * (i % 37)
        if i + 1 == bad_line:
            rows.append('{"x": oops}')
        elif fmt == "csv":
            rows.append(f'{i},"{label}"')
        else:
            rows.append(json.dumps({"x": i, "label": label}))
    if fmt == "json_array":
        return ("[\n" + ",\n".join(rows) + "\n]\n").encode()
    return ("\n".join(rows) + "\n").encode()


@pytest.mark.parametrize(
    "fmt,options",
    [
        ("json", "FORMAT json"),
        ("json_array", "FORMAT json"),
        ("csv", "FORMAT csv, SAMPLE_SIZE 1000"),
    ],
    ids=["json_lines", "json_array", "csv_duckdb_option"],
)
def test_copy_from_stdin_reads_the_stream_in_ranges(conn: psycopg.Connection,
                                                    table_name: str, fmt: str,
                                                    options: str) -> None:
    _create_int_varchar(conn, table_name)
    payload = _stream_payload(fmt)
    try:
        with conn.cursor() as cur:
            with cur.copy(
                f'COPY public."{table_name}" FROM STDIN ({options})'
            ) as cp:
                for begin in range(0, len(payload), 1 << 20):
                    cp.write(payload[begin:begin + (1 << 20)])
            cur.execute(f'SELECT count(*), sum(x), sum(length(label)) '
                        f'FROM public."{table_name}"')
            assert cur.fetchone() == (
                _STREAM_ROWS, _STREAM_ROWS * (_STREAM_ROWS - 1) // 2,
                sum(len(f"row {i} ") + i % 37 for i in range(_STREAM_ROWS)))
    finally:
        _drop(conn, table_name)


@pytest.mark.usefixtures("own_server")
@pytest.mark.parametrize("fmt", ["text", "csv", "json", "binary"])
def test_copy_from_stdin_takes_rows_longer_than_its_window_of_batches(
        conn: psycopg.Connection, table_name: str, fmt: str) -> None:
    conn.execute("SET threads = 1")
    _create_int_varchar(conn, table_name)
    size = 5 << 20
    labels = [chr(ord("a") + i) * size for i in range(3)]
    rows = []
    for i, label in enumerate(labels):
        if fmt == "json":
            rows.append(json.dumps({"x": i, "label": label}))
        elif fmt == "csv":
            rows.append(f'{i},"{label}"')
        else:
            rows.append(f"{i}\t{label}")
    payload = ("\n".join(rows) + "\n").encode()
    if fmt == "binary":
        payload = _bytea_payload("BINARY",
                                 [label.encode() for label in labels])
    try:
        with conn.cursor() as cur:
            with cur.copy(
                f'COPY public."{table_name}" FROM STDIN (FORMAT {fmt})'
            ) as cp:
                for begin in range(0, len(payload), 1 << 20):
                    cp.write(payload[begin:begin + (1 << 20)])
            cur.execute(f'SELECT count(*), sum(x), sum(length(label)) '
                        f'FROM public."{table_name}"')
            assert cur.fetchone() == (3, 3, 3 * size)
    finally:
        _drop(conn, table_name)


def test_copy_from_stdin_json_error_names_its_line(conn: psycopg.Connection,
                                                   table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.errors.Error, match="line 300001"):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              "(FORMAT json)") as cp:
                    cp.write(_stream_payload("json", bad_line=300_001))
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize(
    "compression", ["none", "uncompressed", "auto", "auto_detect", "gzip"])
def test_copy_from_stdin_json_compression(conn: psycopg.Connection,
                                          table_name: str,
                                          compression: str) -> None:
    payload = b'{"x": 1, "label": "one"}\n{"x": 2, "label": "two"}\n'
    if compression == "gzip":
        payload = gzip.compress(payload)
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"(FORMAT json, COMPRESSION {compression})") as cp:
                cp.write(payload)
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == [(1, "one"), (2, "two")]
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize(
    "fmt, payload, expected",
    [
        ("text", b"1\tone\r2\ttw\\\ro\r\\.\r",
         [(1, "one"), (2, "tw\ro")]),
        ("text", b"1\tone\r\n2\ttwo\r\n\\.\r\n", [(1, "one"), (2, "two")]),
        ("csv", b'1,"o\rne"\r2,"tw\no"\r3,\r',
         [(1, "o\rne"), (2, "tw\no"), (3, None)]),
    ],
)
def test_copy_from_stdin_reads_carriage_return_lines(
        conn: psycopg.Connection, table_name: str, fmt: str, payload: bytes,
        expected: list) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"(FORMAT {fmt})") as cp:
                for piece in range(0, len(payload), 3):
                    cp.write(payload[piece:piece + 3])
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == expected
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize("encoding,codec", [("utf-8", "utf-8"),
                                            ("latin-1", "latin-1")])
def test_copy_from_stdin_csv_reader_option_and_encoding(
        conn: psycopg.Connection, table_name: str, encoding: str,
        codec: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"(FORMAT csv, HEADER, SAMPLE_SIZE 10, "
                          f"ENCODING '{encoding}')") as cp:
                cp.write("x,label\n1,café\n".encode(codec))
            cur.execute(f'SELECT x, label FROM public."{table_name}"')
            assert cur.fetchall() == [(1, "café")]
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize(
    "fmt,head,row",
    [
        ("csv", 'Title, "quoted\nx||label\n', '{0}||"a|b {0}"\n'),
        ("text", "Title\\\\\nx||label\n", "{0}||a\\|b {0}\n"),
    ],
    ids=["csv", "text"],
)
def test_copy_from_stdin_takes_the_options_of_read_csv(
        conn: psycopg.Connection, table_name: str, fmt: str, head: str,
        row: str) -> None:
    _create_int_varchar(conn, table_name)
    conn.execute("SET threads = 8")
    rows = 200_000
    try:
        payload = head + "".join(
            row.format(i) + ('# it is "odd\n' if i % 7 == 0 else "")
            for i in range(rows))
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"(FORMAT {fmt}, SKIP 1, HEADER MATCH, COMMENT '#', "
                          "DELIMITER '||')") as cp:
                for at in range(0, len(payload), 50_000):
                    cp.write(payload[at:at + 50_000].encode())
            cur.execute("SELECT count(*), sum(x), "
                        "count(*) FILTER (WHERE label = 'a|b ' || x) "
                        f'FROM public."{table_name}"')
            assert cur.fetchone() == (rows, rows * (rows - 1) // 2, rows)
            with pytest.raises(psycopg.Error, match="column name mismatch"):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              f"(FORMAT {fmt}, SKIP 2, HEADER MATCH, "
                              "COMMENT '#', DELIMITER '||')") as cp:
                    cp.write(payload[:100].encode())
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize("fmt,separator", [("csv", b","), ("text", b"\t")])
def test_copy_to_stdout_takes_every_option_of_the_format(
        conn: psycopg.Connection, fmt: str, separator: bytes) -> None:
    query = "SELECT 1 AS a, DATE '2024-01-02' AS b"
    with conn.cursor() as cur:
        with cur.copy(f"COPY ({query}) TO STDOUT (FORMAT {fmt}, PREFIX '<', "
                      "SUFFIX '>', DATE_FORMAT '%d.%m.%Y')") as cp:
            assert b"".join(bytes(chunk) for chunk in cp) == (
                b"<1" + separator + b"02.01.2024>")
        with cur.copy(f"COPY ({query}) TO STDOUT "
                      f"(FORMAT {fmt}, NEW_LINE '\\r\\n')") as cp:
            assert b"".join(bytes(chunk) for chunk in cp) == (
                b"1" + separator + b"2024-01-02\r\n")
        with cur.copy(f"COPY ({query}) TO STDOUT "
                      f"(FORMAT {fmt}, COMPRESSION gzip)") as cp:
            written = b"".join(bytes(chunk) for chunk in cp)
    assert gzip.decompress(written) == b"1" + separator + b"2024-01-02\n"


def test_copy_from_stdin_format_without_a_reader(conn: psycopg.Connection,
                                                 table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.Error,
                               match='COPY FROM is not supported for FORMAT "blob"'):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              "(FORMAT blob)") as cp:
                    cp.write(b"1\tone\n")
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)


def test_copy_from_stdin_csv_record_across_messages(conn: psycopg.Connection,
                                                    table_name: str) -> None:
    label = "y" * 200
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          "(FORMAT csv)") as cp:
                cp.write(f'0,"zero"\n1,"{label[:10]}'.encode())
                cp.write(f'{label[10:]}"\n2,"two"\n'.encode())
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == [(0, "zero"), (1, label), (2, "two")]
    finally:
        _drop(conn, table_name)


_SPLIT_LABELS = ["plain", 'with "quotes"', "comma, inside", "multi\nline",
                 "tab\there", "back\\slash", "crlf\r\nlabel", "ünïcødé €",
                 "", "trailing \\"]
_SPLIT_ROWS = {1: 300, 13: 40_000, 8191: 120_000, 65539: 120_000}


def _split_rows(count: int) -> list[tuple[int, str]]:
    return [(i, _SPLIT_LABELS[i % len(_SPLIT_LABELS)] + " " + "z" * (i % 53))
            for i in range(count)]


def _split_payload(fmt: str, rows: list[tuple[int, str]], crlf: bool) -> bytes:
    if fmt == "csv":
        lines = [f'{x},"' + label.replace('"', '""') + '"' for x, label in rows]
    elif fmt == "csv_escape":
        lines = [f'{x},"' + label.replace("\\", "\\\\").replace('"', '\\"') + '"'
                 for x, label in rows]
    elif fmt == "text":
        lines = [f"{x}\t" + label.replace("\\", "\\\\").replace("\t", "\\t")
                 .replace("\n", "\\n").replace("\r", "\\r") for x, label in rows]
    else:
        lines = [json.dumps({"x": x, "label": label}) for x, label in rows]
    end = "\r\n" if crlf else "\n"
    return (end.join(lines) + end).encode()


_SPLIT_OPTIONS = {"csv": "FORMAT csv", "csv_escape": "FORMAT csv, ESCAPE '\\'",
                  "text": "FORMAT text", "json": "FORMAT json"}


@pytest.mark.parametrize("chunk", list(_SPLIT_ROWS))
@pytest.mark.parametrize("crlf", [False, True], ids=["lf", "crlf"])
@pytest.mark.parametrize("fmt", list(_SPLIT_OPTIONS))
def test_copy_from_stdin_reads_rows_split_across_messages(
        conn: psycopg.Connection, table_name: str, fmt: str, crlf: bool,
        chunk: int) -> None:
    rows = _split_rows(_SPLIT_ROWS[chunk])
    payload = _split_payload(fmt, rows, crlf)
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"({_SPLIT_OPTIONS[fmt]})") as cp:
                for start in range(0, len(payload), chunk):
                    cp.write(payload[start:start + chunk])
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == rows
    finally:
        _drop(conn, table_name)


@pytest.mark.usefixtures("own_server")
@pytest.mark.parametrize("fmt", ["csv", "json"])
def test_copy_from_stdin_fails_while_readers_wait_for_small_messages(
        conn: psycopg.Connection, table_name: str, fmt: str) -> None:
    conn.execute("SET threads = 2")
    rows = _split_rows(30_000)
    head = _split_payload(fmt, rows[:2000], False)
    bad = b'oops,"x"\n' if fmt == "csv" else b'{"x": "oops"}\n'
    tail = _split_payload(fmt, rows[2000:], False)
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.Error, match="oops"):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              f"({_SPLIT_OPTIONS[fmt]})") as cp:
                    cp.write(head + bad)
                    for start in range(0, len(tail), 7):
                        cp.write(tail[start:start + 7])
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize("fmt", ["csv", "text", "json", "binary"])
def test_copy_from_stdin_resumes_after_the_client_stalls(
        own_server, conn: psycopg.Connection, table_name: str,
        fmt: str) -> None:
    conn.execute("SET threads = 8")
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            if fmt == "binary":
                payload = _binary_rows(cur, 1_000_000)
                options = "FORMAT BINARY"
            else:
                payload = _split_payload(fmt, _split_rows(1_000_000), False)
                options = _SPLIT_OPTIONS[fmt]
            half = len(payload) // 2
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"({options})") as cp:
                cp.write(payload[:half])
                time.sleep(1)
                cp.write(payload[half:])
            cur.execute(f'SELECT count(*), sum(x) FROM public."{table_name}"')
            assert cur.fetchone() == (1_000_000, 1_000_000 * 999_999 // 2)
    finally:
        _drop(conn, table_name)


def _await_parked(control: psycopg.Connection, point: str) -> None:
    deadline = time.time() + 30
    while True:
        try:
            control.execute(f"SET GLOBAL sdb_faults = '-{point}:parked'")
            return
        except psycopg.Error:
            assert time.time() < deadline, f"{point} was never reached"
            time.sleep(0.05)


@pytest.mark.parametrize("chunk", [1, 7, 100, 700, 1 << 20])
@pytest.mark.parametrize("fmt", ["csv", "csv_escape"])
def test_copy_from_stdin_reports_an_open_quote(
        conn: psycopg.Connection, table_name: str, fmt: str,
        chunk: int) -> None:
    payload = _split_payload(fmt, _split_rows(200), True) + b'200,"open\r\n201,x'
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.errors.BadCopyFileFormat,
                               match="unterminated CSV quoted field"):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              f"({_SPLIT_OPTIONS[fmt]})") as cp:
                    for start in range(0, len(payload), chunk):
                        cp.write(payload[start:start + chunk])
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)


@pytest.mark.faults
@pytest.mark.parametrize("fmt", ["csv", "text", "json"])
def test_copy_from_stdin_keeps_rows_that_arrive_with_the_end(
        own_server, conn: psycopg.Connection, table_name: str,
        fmt: str) -> None:
    rows = _split_rows(3)
    _create_int_varchar(conn, table_name)
    failures = []
    parked = threading.Event()

    def load() -> None:
        try:
            with conn.cursor() as cur:
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              f"({_SPLIT_OPTIONS[fmt]})") as cp:
                    cp.write(_split_payload(fmt, rows[:1], False))
                    conn.pgconn.flush()
                    assert parked.wait(timeout=60)
                    cp.write(_split_payload(fmt, rows[1:], False))
        except Exception as e:
            failures.append(e)

    control = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        control.execute("SET GLOBAL sdb_faults = 'pause_copy_take_empty'")
        loader = threading.Thread(target=load, daemon=True)
        loader.start()
        _await_parked(control, "pause_copy_take_empty")
        parked.set()
        time.sleep(0.5)
        control.execute("SET GLOBAL sdb_faults = 'pause_copy_take_empty:release'")
        loader.join(timeout=60)
        assert not loader.is_alive() and not failures, failures
        assert conn.execute(f'SELECT count(*) FROM public."{table_name}"'
                            ).fetchone() == (len(rows),)
    finally:
        control.execute("RESET GLOBAL sdb_faults")
        control.close()
        _drop(conn, table_name)


_CUT_ROWS = {"csv": 100_000, "json": 70_000, "avro": 400_000, "binary": 200_000}


@pytest.mark.faults
@pytest.mark.parametrize("fmt", list(_CUT_ROWS))
def test_copy_from_stdin_range_waiting_for_its_cut_parks_its_task(
        own_server, conn: psycopg.Connection, table_name: str,
        fmt: str) -> None:
    rows = _CUT_ROWS[fmt]
    _create_int_varchar(conn, table_name)
    with conn.cursor() as cur:
        if fmt == "binary":
            payload = _binary_rows(cur, rows)
        elif fmt == "avro":
            payload = _avro_header() + b"".join(
                _avro_block(list(range(i, min(i + 10_000, rows))))
                for i in range(0, rows, 10_000))
        else:
            payload = _split_payload(fmt, _split_rows(rows), False)
    options = {"binary": "FORMAT BINARY", "avro": "FORMAT avro"}.get(fmt) or _SPLIT_OPTIONS[fmt]
    failures = []

    def load() -> None:
        try:
            with conn.cursor() as cur:
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              f"({options})") as cp:
                    cp.write(payload)
        except Exception as e:
            failures.append(e)

    control = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        control.execute("SET GLOBAL sdb_faults = 'hold_intake_cut'")
        control.execute("SET GLOBAL sdb_faults = 'intake_cut_parked'")
        loader = threading.Thread(target=load, daemon=True)
        loader.start()
        _await_parked(control, "hold_intake_cut")
        _await_parked(control, "intake_cut_parked")
        control.execute("SET GLOBAL sdb_faults = 'intake_cut_parked:release'")
        control.execute("SET GLOBAL sdb_faults = 'hold_intake_cut:release'")
        loader.join(timeout=60)
        assert not loader.is_alive() and not failures, failures
        assert conn.execute(f'SELECT count(*), sum(x) FROM public."{table_name}"'
                            ).fetchone() == (rows, rows * (rows - 1) // 2)
    finally:
        control.execute("RESET GLOBAL sdb_faults")
        control.close()
        _drop(conn, table_name)


@pytest.mark.parametrize("chunk", [13, 8191, 65539])
def test_copy_avro_from_stdin_reads_blocks_split_across_messages(
        conn: psycopg.Connection, table_name: str, chunk: int) -> None:
    rows = _split_rows(3000 if chunk == 13 else 120_000)
    dest = f"{table_name}_dst"
    _create_int_varchar(conn, table_name)
    _create_int_varchar(conn, dest)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN') as cp:
                for x, label in rows:
                    cp.write_row((x, label))
            with cur.copy(f'COPY public."{table_name}" TO STDOUT '
                          "(FORMAT avro)") as cp:
                blob = b"".join(bytes(part) for part in cp)
            with cur.copy(f'COPY public."{dest}" FROM STDIN (FORMAT avro)') as cp:
                for start in range(0, len(blob), chunk):
                    cp.write(blob[start:start + chunk])
            cur.execute(f'SELECT x, label FROM public."{dest}" ORDER BY x')
            assert cur.fetchall() == rows
    finally:
        _drop(conn, table_name)
        _drop(conn, dest)


def test_copy_from_stdin_end_marker_inside_a_field(conn: psycopg.Connection,
                                                   table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.errors.BadCopyFileFormat,
                               match="end-of-copy marker is not alone on its line"):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN') as cp:
                    cp.write(b"1\tsi\\.x\n")
    finally:
        _drop(conn, table_name)


_ENCODED_LABELS = {
    "LATIN1": ("latin-1", ["café", "ÿ a\\b"]),
    "UTF16LE": ("utf-16-le", ["é€😀", "a\\b 😀z"]),
    "UTF16BE": ("utf-16-be", ["é€😀", "a\\b 😀z"]),
    "UTF32LE": ("utf-32-le", ["é€😀", "a\\b 😀z"]),
    "UTF32BE": ("utf-32-be", ["é€😀", "a\\b 😀z"]),
}


@pytest.mark.parametrize("chunk", [1, 3, 64 * 1024])
@pytest.mark.parametrize("fmt", ["text", "csv"])
@pytest.mark.parametrize("encoding", list(_ENCODED_LABELS))
def test_copy_from_stdin_decodes_its_encoding(conn: psycopg.Connection,
                                              table_name: str, encoding: str,
                                              fmt: str, chunk: int) -> None:
    codec, labels = _ENCODED_LABELS[encoding]
    if fmt == "text":
        lines = [f"{i}\t{label.replace(chr(92), chr(92) * 2)}\n"
                 for i, label in enumerate(labels)] + [f"{len(labels)}\t\\N\n"]
    else:
        lines = [f'{i},"{label}"\n' for i, label in enumerate(labels)]
        lines.append(f"{len(labels)},\n")
    payload = "".join(lines).encode(codec)
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"(FORMAT {fmt}, ENCODING '{encoding}')") as cp:
                for start in range(0, len(payload), chunk):
                    cp.write(payload[start:start + chunk])
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == [*enumerate(labels), (len(labels), None)]
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize(
    "encoding,payload,message",
    [
        ("UTF16LE", "1\tone\n".encode("utf-16-le") + b"\x32",
         'invalid byte sequence for encoding "UTF16LE": incomplete character '
         "at the end of the input"),
        ("UTF16BE", "1\tone\n".encode("utf-16-be") + b"\xdc\x00\x00\x0a",
         'invalid byte sequence for encoding "UTF16BE": invalid UTF-16 code unit'),
        ("UTF32LE", "1\tone\n".encode("utf-32-le") + b"\x00\x00\x11\x00",
         'invalid byte sequence for encoding "UTF32LE": invalid UTF-32 code point'),
    ],
    ids=["incomplete", "lone_low_surrogate", "beyond_unicode"])
def test_copy_from_stdin_refuses_bytes_outside_its_encoding(
        conn: psycopg.Connection, table_name: str, encoding: str,
        payload: bytes, message: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with pytest.raises(psycopg.Error) as info:
            with conn.cursor() as cur:
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              f"(FORMAT text, ENCODING '{encoding}')") as cp:
                    cp.write(payload)
        assert info.value.diag.message_primary == message
        with conn.cursor() as cur:
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize(
    "fmt,encoding,codec,text",
    [("text", "UTF16BE", "utf-16-be", "é€😀"), ("csv", "LATIN1", "latin-1", "café"),
     ("text", "UTF32LE", "utf-32-le", "a\tb")],
    ids=["text_utf16be", "csv_latin1", "text_utf32le"])
def test_copy_to_stdout_encodes_its_encoding(conn: psycopg.Connection, fmt: str,
                                             encoding: str, codec: str,
                                             text: str) -> None:
    with conn.cursor() as cur:
        with cur.copy(f"COPY (SELECT %s::text AS t, 1 AS n) TO STDOUT "
                      f"(FORMAT {fmt}, ENCODING '{encoding}')", (text,)) as cp:
            data = b"".join(bytes(chunk) for chunk in cp)
    field = text.replace("\t", "\\t") if fmt == "text" else text
    delim = "\t" if fmt == "text" else ","
    assert data == f"{field}{delim}1\n".encode(codec)


def test_copy_stdio_force_column_lists(conn: psycopg.Connection,
                                       table_name: str) -> None:
    with conn.cursor() as cur:
        with cur.copy("COPY (SELECT 1 AS a, 'x' AS b, NULL::text AS c) TO STDOUT "
                      "(FORMAT csv, FORCE_QUOTE (b, c))") as cp:
            assert b"".join(bytes(chunk) for chunk in cp) == b'1,"x",\n'
        with cur.copy("COPY (SELECT 1 AS a, 'x' AS b) TO STDOUT "
                      "(FORMAT csv, FORCE_QUOTE *)") as cp:
            assert b"".join(bytes(chunk) for chunk in cp) == b'"1","x"\n'
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          "(FORMAT csv, FORCE_NOT_NULL (label), FORCE_NULL (x))") as cp:
                cp.write(b'1,\n"",two\n')
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY label')
            assert cur.fetchall() == [(1, ""), (None, "two")]
    finally:
        _drop(conn, table_name)


def test_copy_to_stdout_takes_an_expression_option(conn: psycopg.Connection,
                                                   shared_path: Path) -> None:
    path = shared_path / "delimited.csv"
    with conn.cursor() as cur:
        cur.execute(f"COPY (SELECT 1 AS a, 2 AS b) TO '{path}' "
                    "(FORMAT csv, DELIMITER chr(124))")
        assert path.read_bytes() == b"1|2\n"
        with cur.copy("COPY (SELECT 1 AS a, 2 AS b) TO STDOUT "
                      "(FORMAT csv, DELIMITER chr(124))") as cp:
            assert b"".join(bytes(chunk) for chunk in cp) == b"1|2\n"


@pytest.mark.parametrize(
    "fmt,duckdb,postgres",
    [
        ("text", b"1\t[1, 2]\ttrue\n", b"1\t{1,2}\tt\n"),
        ("csv", b'1,"[1, 2]",true\n', b'1,"{1,2}",t\n'),
    ],
    ids=["text", "csv"],
)
def test_copy_stdio_rendering(conn: psycopg.Connection, table_name: str,
                              fmt: str, duckdb: bytes, postgres: bytes) -> None:
    query = "SELECT 1 AS id, ARRAY[1, 2] AS l, true AS b"
    with conn.cursor() as cur:
        with cur.copy(f"COPY ({query}) TO STDOUT "
                      f"(FORMAT {fmt}, RENDERING duckdb)") as cp:
            assert b"".join(bytes(chunk) for chunk in cp) == duckdb
        with cur.copy(f"COPY ({query}) TO STDOUT (FORMAT {fmt})") as cp:
            assert b"".join(bytes(chunk) for chunk in cp) == postgres
        cur.execute(f'CREATE TABLE public."{table_name}"'
                    "(id INT, l INT[], b BOOLEAN)")
        try:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"(FORMAT {fmt}, RENDERING duckdb)") as cp:
                cp.write(duckdb)
            cur.execute(f'SELECT id, l, b FROM public."{table_name}"')
            assert cur.fetchall() == [(1, [1, 2], True)]
            with pytest.raises(psycopg.errors.DataError):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                              f"(FORMAT {fmt})") as cp:
                    cp.write(duckdb)
        finally:
            _drop(conn, table_name)


def test_copy_from_stdin_crlf_end_marker(conn: psycopg.Connection,
                                         table_name: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(label VARCHAR)')
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN') as cp:
                cp.write(b"\\\\.\r\ntwo\r\n\\.\r\n")
            cur.execute(f'SELECT label FROM public."{table_name}" ORDER BY label')
            assert cur.fetchall() == [("\\.",), ("two",)]
    finally:
        _drop(conn, table_name)


def test_copy_from_stdin_ignores_data_after_end_marker_in_parallel(
        conn: psycopg.Connection, table_name: str) -> None:
    conn.execute("SET threads = 8")
    rows = _split_rows(200_000)
    head = _split_payload("text", rows, False)
    tail = _split_payload("text", _split_rows(200_000), False)
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN') as cp:
                cp.write(head + b"\\.\n" + tail + b"not\tan int\n")
            cur.execute(f'SELECT count(*), sum(x) FROM public."{table_name}"')
            assert cur.fetchone() == (200_000, 200_000 * 199_999 // 2)
    finally:
        _drop(conn, table_name)


def test_copy_from_stdin_bare_keyword(conn: psycopg.Connection,
                                       table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN') as cp:
                cp.write(b"7\tseven\n8\teight\n")
            cur.execute(f'SELECT count(*), sum(x) FROM public."{table_name}"')
            n, s = cur.fetchone()
            assert n == 2
            assert s == 15
    finally:
        _drop(conn, table_name)


def test_copy_from_stdin_reg_names(conn: psycopg.Connection,
                                   table_name: str) -> None:
    rows = 100000
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(r regclass, t regtype)')
    try:
        with conn.cursor() as cur:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN') as cp:
                cp.write(b"pg_class\tinteger\n" * rows)
            cur.execute(
                f'SELECT count(*), min(r::text), max(t::text) '
                f'FROM public."{table_name}"')
            assert cur.fetchone() == (rows, "pg_class", "integer")
    finally:
        _drop(conn, table_name)


def test_copy_binary_round_trip(conn: psycopg.Connection,
                                table_name: str) -> None:
    # COPY ... TO STDOUT (FORMAT BINARY) produces the PostgreSQL binary (PGCOPY)
    # stream, and COPY ... FROM STDIN (FORMAT BINARY) loads it back unchanged --
    # including NULLs. Also exercises the unquoted (FORMAT BINARY) spelling.
    dest = f"{table_name}_dst"
    _create_int_varchar(conn, table_name)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{dest}"(x INT, label VARCHAR)')
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES '
                f"(1,'one'),(2,NULL),(3,'three')")
            chunks: list[bytes] = []
            with cur.copy(
                f'COPY public."{table_name}" TO STDOUT (FORMAT BINARY)'
            ) as cp:
                for chunk in cp:
                    chunks.append(bytes(chunk))
            blob = b"".join(chunks)
            assert blob.startswith(b"PGCOPY\n\xff\r\n\x00"), \
                f"expected PGCOPY signature, got {blob[:11]!r}"
            assert blob.endswith(b"\xff\xff"), "expected PGCOPY -1 trailer"

            with cur.copy(
                f'COPY public."{dest}" FROM STDIN (FORMAT BINARY)'
            ) as cp:
                cp.write(blob)
            cur.execute(
                f'SELECT count(*), sum(x), count(label) FROM public."{dest}"')
            n, s, labels = cur.fetchone()
            assert n == 3
            assert s == 6
            assert labels == 2  # the NULL label is preserved
    finally:
        _drop(conn, table_name)
        _drop(conn, dest)


@pytest.mark.parametrize("fmt", ["TEXT", "BINARY"])
def test_copy_to_stdout_rows(conn: psycopg.Connection, table_name: str,
                             fmt: str) -> None:
    width = 600_000
    with conn.cursor() as cur:
        with cur.copy(
            f"COPY (SELECT i, repeat(chr((97 + i)::INTEGER), {width}) AS s "
            f"FROM range(8) t(i) ORDER BY i) TO STDOUT (FORMAT {fmt})"
        ) as cp:
            cp.set_types(["int8", "text"])
            assert list(cp.rows()) == [(i, chr(97 + i) * width)
                                       for i in range(8)]
        with cur.copy(
            f"COPY (SELECT 1::BIGINT AS i WHERE false) TO STDOUT (FORMAT {fmt})"
        ) as cp:
            cp.set_types(["int8"])
            assert list(cp.rows()) == []
        cur.execute("SET SESSION preserve_insertion_order = true")
        cur.execute(f'CREATE TABLE public."{table_name}" AS '
                    f"SELECT i::BIGINT AS i FROM range(500000) t(i)")
        try:
            for preserve in (True, False):
                cur.execute(
                    f"SET SESSION preserve_insertion_order = {preserve}")
                with cur.copy(
                    f'COPY public."{table_name}" TO STDOUT (FORMAT {fmt})'
                ) as cp:
                    cp.set_types(["int8"])
                    rows = [row[0] for row in cp.rows()]
                assert (rows if preserve else sorted(rows)) == list(
                    range(500000))
        finally:
            _drop(conn, table_name)


@pytest.mark.parametrize("fmt", ["TEXT", "CSV", "BINARY", "JSON"])
def test_copy_from_stdin_in_order(conn: psycopg.Connection, table_name: str,
                                  fmt: str) -> None:
    count = 500_000
    line = {"TEXT": "{0}\tvalue {0}\n", "CSV": "{0},value {0}\n",
            "JSON": '{{"i": {0}, "v": "value {0}"}}\n'}.get(fmt)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}" (i BIGINT, v TEXT)')
        try:
            cur.execute("SET SESSION preserve_insertion_order = true")
            with cur.copy(
                f'COPY public."{table_name}" FROM STDIN (FORMAT {fmt})'
            ) as cp:
                if line is None:
                    cp.set_types(["int8", "text"])
                    for i in range(count):
                        cp.write_row((i, f"value {i}"))
                else:
                    for begin in range(0, count, 10_000):
                        cp.write("".join(
                            line.format(i) for i in range(begin,
                                                          begin + 10_000)))
            cur.execute(
                "SELECT count(*), count(*) FILTER (WHERE prev >= i), "
                "count(*) FILTER (WHERE v <> 'value ' || i) FROM ("
                "SELECT i, v, lag(i) OVER (ORDER BY rowid) AS prev "
                f'FROM public."{table_name}")')
            assert cur.fetchone() == (count, 0, 0)
        finally:
            cur.execute("SET SESSION preserve_insertion_order = false")
            _drop(conn, table_name)


# Matches PostgreSQL (verified vs PG 16): text never emits a header; csv emits
# one only with the HEADER option (PG defaults csv HEADER off).
@pytest.mark.parametrize(
    "fmt,header_row,data_rows",
    [
        ("TEXT", None,
         [b"1\tone", b"2\ttwo", b"3\tthree"]),
        ("CSV", None,
         [b"1,one", b"2,two", b"3,three"]),
        ("CSV, HEADER", b"x,label",
         [b"1,one", b"2,two", b"3,three"]),
    ],
    ids=["text", "csv", "csv_header"],
)
def test_copy_to_stdout(conn: psycopg.Connection, table_name: str,
                        fmt: str, header_row: bytes | None,
                        data_rows: list[bytes]) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES '
                f"(1,'one'),(2,'two'),(3,'three')")
            chunks: list[bytes] = []
            with cur.copy(
                f'COPY public."{table_name}" TO STDOUT (FORMAT {fmt})'
            ) as cp:
                for chunk in cp:
                    chunks.append(bytes(chunk))
        rows = [r for r in b"".join(chunks).splitlines() if r]
        if header_row is None:
            assert sorted(rows) == sorted(data_rows), \
                f"text format should have no header: {rows!r}"
        else:
            assert rows[0] == header_row, \
                f"expected header {header_row!r}, got {rows[0]!r}"
            assert sorted(rows[1:]) == sorted(data_rows)
    finally:
        _drop(conn, table_name)


_RETURNED = [
    ("INSERT INTO {t} VALUES (4, 'four'), (5, NULL) RETURNING x, label, x",
     "x,label,x", ["4,four,4", "5,,5"],
     ["1,one", "2,two", "3,three", "4,four", "5,"]),
    ("UPDATE {t} SET x = x * 10 WHERE x > 1 RETURNING label AS was, x",
     "was,x", ["three,30", "two,20"], ["1,one", "20,two", "30,three"]),
    ("DELETE FROM {t} WHERE x = 2 RETURNING *", "x,label", ["2,two"],
     ["1,one", "3,three"]),
    ("MERGE INTO {t} t USING (VALUES (1), (9)) v(x) ON t.x = v.x "
     "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (v.x, 'new') "
     "RETURNING t.label, t.x", "label,x",
     ["new,9", "one,1"], ["2,two", "3,three", "9,new"]),
    ("WITH gone AS (DELETE FROM {t} WHERE x < 3 RETURNING x) "
     "INSERT INTO {t} SELECT x + 5, 'moved' FROM gone RETURNING x", "x",
     ["6", "7"], ["3,three", "6,moved", "7,moved"]),
    ("INSERT INTO {t} SELECT 1, 'none' WHERE false RETURNING x", "x", [],
     ["1,one", "2,two", "3,three"]),
]


@pytest.mark.parametrize("change,header,returned,left", _RETURNED,
                         ids=["insert", "update", "delete", "merge", "with",
                              "nothing"])
def test_copy_to_stdout_rows_of_a_change(
        conn: psycopg.Connection, table_name: str, change: str, header: str,
        returned: list[str], left: list[str]) -> None:
    table = f'public."{table_name}"'
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(f"INSERT INTO {table} VALUES "
                        "(1, 'one'), (2, 'two'), (3, 'three')")

            def copied(query: str) -> list[str]:
                with cur.copy(f"COPY ({query}) TO STDOUT "
                              "(FORMAT csv, HEADER)") as cp:
                    return b"".join(bytes(c) for c in cp).decode().splitlines()

            lines = copied(change.format(t=table))
            assert lines[0] == header
            assert sorted(lines[1:]) == returned
            assert cur.rowcount == len(returned)
            assert sorted(copied(f"SELECT * FROM {table}")[1:]) == left
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize("change,message", [
    ("INSERT INTO {t} VALUES (4, 'four')", "must have a RETURNING clause"),
    ("DELETE FROM {t}", "must have a RETURNING clause"),
    ("CREATE TABLE never (a int)", "syntax error|COPY takes a SELECT"),
], ids=["insert", "delete", "create"])
def test_copy_to_stdout_takes_only_queries(conn: psycopg.Connection,
                                           table_name: str, change: str,
                                           message: str) -> None:
    table = f'public."{table_name}"'
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur, pytest.raises(psycopg.Error, match=message):
            with cur.copy(f"COPY ({change.format(t=table)}) TO STDOUT") as cp:
                list(cp)
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize(
    "delim,expected",
    [
        (":", rb'12\:30\:45:{"a b","c\\"d"}:-5:x\:y,"z":\N' + b"\n"),
        ('"', rb'12:30:45"{\"a b\",\"c\\\"d\"}"-5"x:y,\"z\""\N' + b"\n"),
        (",", rb'12:30:45,{"a b"\,"c\\"d"},-5,x:y\,"z",\N' + b"\n"),
    ],
    ids=["colon", "quote", "comma"],
)
def test_copy_to_stdout_text_delimiter(conn: psycopg.Connection,
                                       table_name: str, delim: str,
                                       expected: bytes) -> None:
    with conn.cursor() as cur:
        with cur.copy(
            "COPY (SELECT TIME '12:30:45' AS t, ARRAY['a b', 'c\"d'] AS a, "
            "-5 AS i, 'x:y,\"z\"' AS s, NULL::INT AS n) "
            f"TO STDOUT (FORMAT text, DELIMITER '{delim}')"
        ) as cp:
            data = b"".join(bytes(chunk) for chunk in cp)
        assert data == expected
        cur.execute(f'CREATE TABLE public."{table_name}"'
                    "(t TIME, a TEXT[], i INT, s TEXT, n INT)")
        try:
            with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                          f"(FORMAT text, DELIMITER '{delim}')") as cp:
                cp.write(data)
            cur.execute(f'SELECT t::TEXT, a, i, s, n FROM public."{table_name}"')
            assert cur.fetchall() == [("12:30:45", ["a b", 'c"d'], -5,
                                       'x:y,"z"', None)]
        finally:
            _drop(conn, table_name)


def test_copy_to_stdout_parquet_is_binary_blob(conn: psycopg.Connection,
                                                 table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES (1,\'one\'),(2,\'two\')')
            buf = io.BytesIO()
            with cur.copy(
                f'COPY public."{table_name}" TO STDOUT (FORMAT PARQUET)'
            ) as cp:
                for chunk in cp:
                    buf.write(chunk)
        data = buf.getvalue()
        assert data.startswith(b"PAR1"), \
            f"expected Parquet magic, got first 8 bytes={data[:8]!r}"
        assert data.endswith(b"PAR1"), \
            f"expected Parquet magic at EOF, got last 8 bytes={data[-8:]!r}"
    finally:
        _drop(conn, table_name)


def test_copy_arrows_round_trip(conn: psycopg.Connection,
                                table_name: str) -> None:
    dest = f"{table_name}_dst"
    _create_int_varchar(conn, table_name)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{dest}"(x INT, label VARCHAR)')
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" SELECT i, CASE WHEN i % 7 = 0 '
                f"THEN NULL ELSE 'label ' || i END FROM generate_series(1, 5000) i")
            blob = b""
            with cur.copy(
                f'COPY public."{table_name}" TO STDOUT (FORMAT arrows)'
            ) as cp:
                for chunk in cp:
                    blob += bytes(chunk)
            assert blob.startswith(b"\xff\xff\xff\xff"), blob[:8]
            with cur.copy(
                f'COPY public."{dest}" FROM STDIN (FORMAT arrows)'
            ) as cp:
                for i in range(0, len(blob), 4096):
                    cp.write(blob[i:i + 4096])
            cur.execute(
                f'SELECT count(*) FROM (SELECT * FROM public."{table_name}" '
                f'EXCEPT ALL SELECT * FROM public."{dest}")')
            assert cur.fetchone() == (0,)
            cur.execute(f'SELECT count(*), count(label) FROM public."{dest}"')
            assert cur.fetchone() == (5000, 5000 - 5000 // 7)
    finally:
        _drop(conn, table_name)
        _drop(conn, dest)


def _arrows_load(cur, table: str, blob: bytes) -> None:
    with cur.copy(f'COPY public."{table}" FROM STDIN (FORMAT arrows)') as cp:
        for i in range(0, len(blob), 64 * 1024):
            cp.write(blob[i:i + 64 * 1024])


@pytest.mark.usefixtures("own_server")
@pytest.mark.parametrize("compression", ["none", "lz4", "zstd"])
def test_copy_arrows_from_stdin_decodes_batches_on_every_thread(
        conn: psycopg.Connection, table_name: str, compression: str) -> None:
    conn.execute("SET threads = 8")
    dest = f"{table_name}_dst"
    _create_int_varchar(conn, table_name)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{dest}"(x INT, label VARCHAR)')
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" SELECT i, CASE WHEN i % 7 = 0 '
                f"THEN NULL ELSE repeat('v', i % 50) || i END "
                f"FROM generate_series(1, 400000) i")
            with cur.copy(f'COPY public."{table_name}" TO STDOUT (FORMAT arrows, '
                          f"COMPRESSION '{compression}', ROW_GROUP_SIZE 20000)") as cp:
                blob = b"".join(bytes(chunk) for chunk in cp)
            _arrows_load(cur, dest, blob)
            for left, right in ((table_name, dest), (dest, table_name)):
                cur.execute(f'SELECT count(*) FROM (SELECT * FROM public."{left}" '
                            f'EXCEPT ALL SELECT * FROM public."{right}")')
                assert cur.fetchone() == (0,)
            cur.execute(f'TRUNCATE public."{dest}"')
            at = blob.index(b"\xff\xff\xff\xff", len(blob) // 2)
            with pytest.raises(psycopg.Error, match="truncated"):
                _arrows_load(cur, dest, blob[:at + 100])
            cur.execute(f'SELECT count(*) FROM public."{dest}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)
        _drop(conn, dest)


@pytest.mark.parametrize("codec", ["null", "deflate", "zstandard"])
def test_copy_avro_round_trip(conn: psycopg.Connection, table_name: str,
                              codec: str) -> None:
    dest = f"{table_name}_dst"
    _create_int_varchar(conn, table_name)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{dest}"(x INT, label VARCHAR)')
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" SELECT i, CASE WHEN i % 7 = 0 '
                f"THEN NULL ELSE 'label ' || i END FROM generate_series(1, 20000) i")
            blob = b""
            with cur.copy(
                f'COPY public."{table_name}" TO STDOUT '
                f"(FORMAT avro, CODEC '{codec}')"
            ) as cp:
                assert cur.pgresult.binary_tuples == psycopg.pq.Format.BINARY
                for chunk in cp:
                    blob += bytes(chunk)
            assert blob.startswith(b"Obj\x01"), blob[:8]
            with cur.copy(
                f'COPY public."{dest}" FROM STDIN (FORMAT avro)'
            ) as cp:
                assert cur.pgresult.binary_tuples == psycopg.pq.Format.BINARY
                for i in range(0, len(blob), 4096):
                    cp.write(blob[i:i + 4096])
            cur.execute(
                f'SELECT count(*) FROM (SELECT * FROM public."{table_name}" '
                f'EXCEPT ALL SELECT * FROM public."{dest}")')
            assert cur.fetchone() == (0,)
            cur.execute(f'SELECT count(*), count(label) FROM public."{dest}"')
            assert cur.fetchone() == (20000, 20000 - 20000 // 7)
    finally:
        _drop(conn, table_name)
        _drop(conn, dest)


def _avro_load(cur, table: str, blob: bytes) -> None:
    with cur.copy(f'COPY public."{table}" FROM STDIN (FORMAT avro)') as cp:
        for i in range(0, len(blob), 64 * 1024):
            cp.write(blob[i:i + 64 * 1024])


@pytest.mark.usefixtures("own_server")
def test_copy_avro_from_stdin_takes_blocks_on_every_thread(
        conn: psycopg.Connection, table_name: str) -> None:
    conn.execute("SET threads = 8")
    dest = f"{table_name}_dst"
    _create_int_varchar(conn, table_name)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{dest}"(x INT, label VARCHAR)')
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" SELECT i, '
                f"repeat('v', i % 50) || i FROM generate_series(1, 300000) i")
            cur.execute(f'INSERT INTO public."{table_name}" VALUES '
                        f"(0, repeat('w', 9 << 20))")
            with cur.copy(f'COPY public."{table_name}" TO STDOUT '
                          f"(FORMAT avro)") as cp:
                blob = b"".join(bytes(chunk) for chunk in cp)
            assert len(blob) > 16 << 20
            _avro_load(cur, dest, blob)
            for left, right in ((table_name, dest), (dest, table_name)):
                cur.execute(f'SELECT count(*) FROM (SELECT * FROM public."{left}" '
                            f'EXCEPT ALL SELECT * FROM public."{right}")')
                assert cur.fetchone() == (0,)
            cur.execute(f'TRUNCATE public."{dest}"')
            sync = blob[-16:]
            at = blob.index(sync, len(blob) // 2)
            with pytest.raises(psycopg.Error, match="truncated"):
                _avro_load(cur, dest, blob[:at - 100])
            damaged = blob[:at] + bytes([blob[at] ^ 0xFF]) + blob[at + 1:]
            with pytest.raises(psycopg.Error, match="sync marker"):
                _avro_load(cur, dest, damaged)
            negative = blob[:at + 16] + b"\x01" + blob[at + 17:]
            with pytest.raises(psycopg.Error, match="corrupt"):
                _avro_load(cur, dest, negative)
            cur.execute(f'SELECT count(*) FROM public."{dest}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)
        _drop(conn, dest)


_AVRO_TURN = 2 << 20
_AVRO_SYNC = bytes(range(16))


def _avro_long(value: int) -> bytes:
    zigzag = ((value << 1) ^ (value >> 63)) & ((1 << 64) - 1)
    out = bytearray()
    while zigzag >= 0x80:
        out.append((zigzag & 0x7F) | 0x80)
        zigzag >>= 7
    out.append(zigzag)
    return bytes(out)


def _avro_header() -> bytes:
    schema = json.dumps({"type": "record", "name": "r", "fields": [
        {"name": "x", "type": "int"}, {"name": "label", "type": "string"}]}).encode()
    meta = (_avro_long(2) + _avro_long(11) + b"avro.schema" +
            _avro_long(len(schema)) + schema + _avro_long(10) + b"avro.codec" +
            _avro_long(4) + b"null" + _avro_long(0))
    return b"Obj\x01" + meta + _AVRO_SYNC


def _avro_block(xs: list[int], size: int | None = None) -> bytes:
    data = b"".join(_avro_long(x) + _avro_long(len(b"v%d" % x)) + b"v%d" % x
                    for x in xs)
    return (_avro_long(len(xs)) + _avro_long(len(data) if size is None else size) +
            data + _AVRO_SYNC)


def _avro_filler(total: int) -> bytes:
    for length in range(total, 0, -1):
        data = _avro_long(0) + _avro_long(length) + b"f" * length
        block = _avro_long(1) + _avro_long(len(data)) + data + _AVRO_SYNC
        if len(block) == total:
            return block
    raise ValueError(total)


def _avro_before_turn_end(before: int, tail: bytes) -> bytes:
    return _avro_header() + _avro_filler(_AVRO_TURN - before) + tail


_AVRO_FIVE = _avro_block(list(range(1, 6)))
_AVRO_LAST = _avro_block([1000, 1001, 1002])


@pytest.mark.usefixtures("own_server")
def test_copy_avro_from_stdin_cuts_turns_inside_block_headers_and_syncs(
        conn: psycopg.Connection, table_name: str) -> None:
    streams = [
        (_avro_before_turn_end(1, _avro_block(list(range(1, 101))) + _AVRO_LAST),
         (104, 8053)),
        (_avro_before_turn_end(1, _AVRO_FIVE + _AVRO_LAST), (9, 3018)),
        (_avro_before_turn_end(len(_AVRO_FIVE) - 8, _AVRO_FIVE + _AVRO_LAST),
         (9, 3018)),
    ]
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            for threads in (8, 1):
                cur.execute(f"SET threads = {threads}")
                for blob, loaded in streams:
                    cur.execute(f'TRUNCATE public."{table_name}"')
                    _avro_load(cur, table_name, blob)
                    cur.execute(f'SELECT count(*), sum(x) FROM public."{table_name}"')
                    assert cur.fetchone() == loaded
    finally:
        _drop(conn, table_name)


class _ClientStop(Exception):
    pass


@pytest.mark.usefixtures("own_server")
def test_copy_avro_from_stdin_refuses_damaged_block_headers_and_stops_with_its_client(
        conn: psycopg.Connection, table_name: str) -> None:
    conn.execute("SET threads = 8")
    damaged = [
        _avro_before_turn_end(1, _avro_block([1], size=-5)),
        _avro_before_turn_end(1, b"\xff" * 11 + _AVRO_FIVE),
        _avro_before_turn_end(1, b"\x02" + b"\xff" * 11 + _AVRO_FIVE),
    ]
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            for blob in damaged:
                with pytest.raises(psycopg.Error, match="corrupt"):
                    _avro_load(cur, table_name, blob)
            whole = _avro_header() + b"".join(_avro_filler(1 << 20) for _ in range(4))
            with pytest.raises(_ClientStop):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN (FORMAT avro)') as cp:
                    cp.write(whole[:3 << 20])
                    raise _ClientStop()
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone() == (0,)
    finally:
        _drop(conn, table_name)


def test_copy_to_stdout_arrow_file_is_binary_blob(conn: psycopg.Connection,
                                                   shared_path: Path) -> None:
    with conn.cursor() as cur:
        blob = b""
        with cur.copy(
            "COPY (SELECT i AS x, 'v' || i AS label FROM generate_series(1, 100) i) "
            "TO STDOUT (FORMAT arrow)"
        ) as cp:
            for chunk in cp:
                blob += bytes(chunk)
        assert blob.startswith(b"ARROW1"), blob[:8]
        assert blob.endswith(b"ARROW1"), blob[-8:]
        path = shared_path / "stdout.arrow"
        path.write_bytes(blob)
        cur.execute(f"SELECT count(*), sum(x) FROM read_arrow('{path}')")
        assert cur.fetchone() == (100, 5050)


def test_copy_from_stdin_arrow_file_is_refused(conn: psycopg.Connection,
                                               table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with pytest.raises(psycopg.errors.FeatureNotSupported,
                           match="use FORMAT arrows"):
            with conn.cursor() as cur:
                with cur.copy(
                    f'COPY public."{table_name}" FROM STDIN (FORMAT arrow)'
                ) as cp:
                    cp.write(b"ARROW1")
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)
    finally:
        _drop(conn, table_name)


def test_copy_to_stdout_json_lines(conn: psycopg.Connection,
                                   table_name: str) -> None:
    # COPY ... TO STDOUT (FORMAT JSON) emits one JSON object per row (newline
    # delimited); NULL becomes JSON null.
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES (1,\'one\'),(2,NULL)')
            out = b""
            with cur.copy(
                f'COPY public."{table_name}" TO STDOUT (FORMAT JSON)'
            ) as cp:
                for chunk in cp:
                    out += bytes(chunk)
        rows = [json.loads(r) for r in out.splitlines() if r]
        assert rows == [{"x": 1, "label": "one"}, {"x": 2, "label": None}], rows
    finally:
        _drop(conn, table_name)


def test_copy_json_round_trip(conn: psycopg.Connection,
                              table_name: str) -> None:
    # JSON TO STDOUT -> FROM STDIN preserves rows incl. NULL and a value with a
    # double-quote (JSON string-escaped).
    dest = f"{table_name}_dst"
    _create_int_varchar(conn, table_name)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{dest}"(x INT, label VARCHAR)')
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES '
                f"(1,'one'),(2,NULL),(3,'a\"b')")
            blob = b""
            with cur.copy(
                f'COPY public."{table_name}" TO STDOUT (FORMAT JSON)'
            ) as cp:
                for chunk in cp:
                    blob += bytes(chunk)
            with cur.copy(
                f'COPY public."{dest}" FROM STDIN (FORMAT JSON)'
            ) as cp:
                cp.write(blob)
            cur.execute(f'SELECT count(*), count(label) FROM public."{dest}"')
            n, labels = cur.fetchone()
            assert n == 3 and labels == 2  # NULL preserved
    finally:
        _drop(conn, table_name)
        _drop(conn, dest)


@pytest.mark.parametrize("header_opt,expect_header", [
    ("HEADER true",  True),
    ("HEADER false", False),
])
def test_copy_to_stdout_csv_header_flag(conn: psycopg.Connection,
                                          table_name: str,
                                          header_opt: str,
                                          expect_header: bool) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES '
                f"(1,'one'),(2,'two')")
            out = b""
            with cur.copy(
                f'COPY public."{table_name}" '
                f'TO STDOUT (FORMAT CSV, {header_opt})'
            ) as cp:
                for chunk in cp:
                    out += bytes(chunk)
        rows = [r for r in out.splitlines() if r]
        data_rows = sorted([b"1,one", b"2,two"])
        if expect_header:
            assert rows[0] == b"x,label", \
                f"expected header row, got {rows[0]!r}"
            assert sorted(rows[1:]) == data_rows
        else:
            assert sorted(rows) == data_rows, \
                f"unexpected rows: {rows!r}"
    finally:
        _drop(conn, table_name)


def test_copy_to_stdout_csv_quotes_special_fields(conn: psycopg.Connection,
                                                   table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES '
                "(1, 'a,b'), (2, 'x\"y'), (3, E'line\\nbreak'), (4, ''), "
                "(5, NULL), (6, 'plain')")
            out = b""
            with cur.copy(
                f'COPY (SELECT * FROM public."{table_name}" ORDER BY x) '
                'TO STDOUT (FORMAT CSV)'
            ) as cp:
                for chunk in cp:
                    out += bytes(chunk)
        assert out == (b'1,"a,b"\n2,"x""y"\n3,"line\nbreak"\n4,""\n5,\n'
                       b'6,plain\n'), f"unexpected output: {out!r}"
    finally:
        _drop(conn, table_name)


@pytest.mark.parametrize("header_opt", ["HEADER true", "HEADER false"])
def test_copy_from_stdin_csv_header_flag(conn: psycopg.Connection,
                                           table_name: str,
                                           header_opt: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            payload = b"x,label\n1,one\n2,two\n" if "true" in header_opt \
                else b"1,one\n2,two\n"
            with cur.copy(
                f'COPY public."{table_name}" '
                f'FROM STDIN (FORMAT CSV, {header_opt})'
            ) as cp:
                cp.write(payload)
            cur.execute(
                f'SELECT count(*), sum(x) FROM public."{table_name}"')
            n, s = cur.fetchone()
            assert n == 2 and s == 3, \
                f"expected 2 rows sum 3, got n={n} s={s}"
    finally:
        _drop(conn, table_name)


def test_copy_to_stdout_bare_keyword(conn: psycopg.Connection,
                                      table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO public."{table_name}" VALUES (10,\'ten\')')
            out = b""
            with cur.copy(f'COPY public."{table_name}" TO STDOUT') as cp:
                for chunk in cp:
                    out += bytes(chunk)
        rows = [r for r in out.splitlines() if r]
        # default format is PG text: one tab-delimited row, no header
        assert rows == [b"10\tten"], f"expected text row, got {out!r}"
    finally:
        _drop(conn, table_name)


def test_copy_to_stdout_of_more_columns_than_libpq_reads_fails_first(
        conn: psycopg.Connection) -> None:
    wide = "PIVOT (SELECT i FROM range({}) t(i)) ON i USING count(*)"
    with conn.cursor() as cur:
        with pytest.raises(psycopg.errors.ProgramLimitExceeded,
                           match=r"maximum allowed number of columns \(14996\)"):
            with cur.copy(f"COPY ({wide.format(14997)}) TO STDOUT") as cp:
                for _ in cp:
                    pass
        out = b""
        with cur.copy(f"COPY ({wide.format(14996)}) TO STDOUT") as cp:
            for chunk in cp:
                out += bytes(chunk)
        assert out == b"\t".join([b"1"] * 14996) + b"\n"


@pytest.mark.usefixtures("own_server")
def test_copy_from_stdin_of_more_columns_than_libpq_reads_fails_first(
        conn: psycopg.Connection, table_name: str) -> None:
    columns = [f"c{i}" for i in range(14997)]
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"'
                    f'({", ".join(f"{c} INT" for c in columns)})')
    try:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.errors.ProgramLimitExceeded,
                               match=r"maximum allowed number of columns \(14996\)"):
                with cur.copy(f'COPY public."{table_name}" FROM STDIN'):
                    pass
            time.sleep(0.5)
            cur.execute("SELECT 42")
            assert cur.fetchone() == (42,)
            with cur.copy(f'COPY public."{table_name}" '
                          f'({", ".join(columns[:14996])}) FROM STDIN') as cp:
                cp.write(b"\t".join([b"1"] * 14996) + b"\n")
            cur.execute(f'SELECT c0, c14995, c14996 FROM public."{table_name}"')
            assert cur.fetchall() == [(1, 1, None)]
    finally:
        _drop(conn, table_name)


def test_copy_does_not_corrupt_session(conn: psycopg.Connection,
                                        table_name: str) -> None:
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            with cur.copy(
                f'COPY public."{table_name}" FROM STDIN (FORMAT CSV)'
            ) as cp:
                cp.write(b"42,answer\n")
            # Issue a regular query right after; the protocol state
            # must be back to ReadyForQuery.
            cur.execute(f'SELECT label FROM public."{table_name}"')
            assert cur.fetchone() == ("answer",)
            cur.execute("SELECT 1+1")
            assert cur.fetchone() == (2,)
    finally:
        _drop(conn, table_name)


def test_copy_from_stdin_parquet_does_not_crash(conn: psycopg.Connection,
                                                table_name: str) -> None:
    # COPY FROM STDIN (FORMAT parquet) cannot work (parquet needs a seekable
    # file, not a pipe). It must error cleanly, NOT crash the server.
    _create_int_varchar(conn, table_name)
    try:
        with conn.cursor() as cur:
            blob = b""
            with cur.copy("COPY (SELECT 1 x, 'a' label) TO STDOUT (FORMAT parquet)") as cp:
                for chunk in cp:
                    blob += bytes(chunk)
        with pytest.raises(psycopg.Error):
            with conn.cursor() as cur:
                with cur.copy(
                    f'COPY public."{table_name}" FROM STDIN (FORMAT parquet)'
                ) as cp:
                    cp.write(blob)
        # the server must still be serving (fresh connection)
        with psycopg.connect(**conn_kwargs(), autocommit=True) as c2:
            with c2.cursor() as cur:
                cur.execute("SELECT 1")
                assert cur.fetchone() == (1,)
    finally:
        _drop(conn, table_name)


_ROWS = 300_000
_STORAGES = [""]
_SOURCES = ["stdin", "file"]


def _text_rows(count: int, first: int = 0) -> bytes:
    return b"".join(
        b"%d\tname\\t%d\n" % (i, i) for i in range(first, first + count))


def _copy_from(cur, table: str, payload: bytes, options: str, source: str,
               shared_path: Path) -> None:
    if source == "file":
        path = shared_path / "copy.dat"
        path.write_bytes(payload)
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' ({options})")
        return
    with cur.copy(f'COPY public."{table}" FROM STDIN ({options})') as cp:
        for start in range(0, len(payload), 64 * 1024):
            cp.write(payload[start:start + 64 * 1024])


def _count(cur, table: str, storage: str, where: str = "") -> int:
    cur.execute(f'SELECT count(*) FROM public."{table}" {where}')
    return cur.fetchone()[0]


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_large_text_copy_keeps_every_row(conn: psycopg.Connection,
                                         table_name: str, storage: str,
                                         source: str, shared_path: Path) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            _copy_from(cur, table_name, _text_rows(_ROWS), "FORMAT TEXT",
                       source, shared_path)
            assert _count(cur, table_name, storage) == _ROWS
            cur.execute(f'SELECT sum(x), count(DISTINCT x) FROM '
                        f'public."{table_name}"')
            assert cur.fetchone() == (_ROWS * (_ROWS - 1) // 2, _ROWS)
            assert _count(cur, table_name, storage,
                          "WHERE label = 'name' || chr(9) || x::VARCHAR"
                          ) == _ROWS
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_large_text_copy_header_and_last_row_without_newline(
        conn: psycopg.Connection, table_name: str, storage: str, source: str,
        shared_path: Path) -> None:
    payload = b"x\tlabel\n" + _text_rows(_ROWS) + b"%d\tlast" % _ROWS
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            _copy_from(cur, table_name, payload, "FORMAT TEXT, HEADER", source,
                       shared_path)
            assert _count(cur, table_name, storage) == _ROWS + 1
            cur.execute(f'SELECT label FROM public."{table_name}" '
                        f"WHERE x = {_ROWS}")
            assert cur.fetchone()[0] == "last"
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
def test_text_copy_crlf_line_endings(conn: psycopg.Connection,
                                     table_name: str, source: str,
                                     shared_path: Path) -> None:
    payload = b"x\tlabel\r\n0\tzero\r\n1\tone\\r\r\n2\ttwo\\\\\r\n3\tthree"
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            _copy_from(cur, table_name, payload, "FORMAT TEXT, HEADER", source,
                       shared_path)
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == [(0, "zero"), (1, "one\r"), (2, "two\\"),
                                      (3, "three")]
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
def test_text_copy_escaped_newlines(conn: psycopg.Connection,
                                    table_name: str, source: str,
                                    shared_path: Path) -> None:
    payload = b"0\tline\\\nbreak\n1\tslash\\\\\n2\t\\\\\\\nx\n3\tlast"
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            _copy_from(cur, table_name, payload, "FORMAT TEXT", source,
                       shared_path)
            cur.execute(f'SELECT x, label FROM public."{table_name}" ORDER BY x')
            assert cur.fetchall() == [(0, "line\nbreak"), (1, "slash\\"),
                                      (2, "\\\nx"), (3, "last")]
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


def _escaped_boundary_payload() -> tuple[bytes, list[str]]:
    rows = [b"0\t" + b"y" * (_RANGE - 4) + b"\\\ntail\n",
            b"1\t" + b"y" * (_RANGE - 10) + b"\\\\\n",
            b"2\t" + b"y" * (_RANGE - 6) + b"\\\\\\\nz\n"]
    labels = ["y" * (_RANGE - 4) + "\ntail", "y" * (_RANGE - 10) + "\\",
              "y" * (_RANGE - 6) + "\\\nz"]
    for x in range(3, 8):
        rows.append(b"%d\tz\n" % x)
        labels.append("z")
    return b"".join(rows), labels


@pytest.mark.parametrize("source", _SOURCES)
def test_text_copy_escaped_newlines_on_range_boundaries(
        conn: psycopg.Connection, table_name: str, source: str,
        shared_path: Path) -> None:
    payload, labels = _escaped_boundary_payload()
    assert payload[_RANGE - 2:_RANGE] == b"\\\n"
    assert payload[2 * _RANGE - 3:2 * _RANGE] == b"\\\\\n"
    assert payload[3 * _RANGE - 4:3 * _RANGE] == b"\\\\\\\n"
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            _copy_from(cur, table_name, payload, "FORMAT TEXT", source,
                       shared_path)
            cur.execute(f'SELECT x, length(label), right(label, 6) FROM '
                        f'public."{table_name}" ORDER BY x')
            assert cur.fetchall() == [(x, len(label), label[-6:])
                                      for x, label in enumerate(labels)]
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


def _label_length(i: int) -> int:
    if i == 1:
        return 17_000_000
    if i == 1_500:
        return 9_000_000
    return 100_000 if i % 7 == 0 else i % 50


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_large_text_copy_rows_longer_than_a_read(conn: psycopg.Connection,
                                                 table_name: str,
                                                 storage: str, source: str,
                                                 shared_path: Path) -> None:
    rows = 3_000
    payload = b"".join(
        b"%d\t%s\n" % (i, b"y" * _label_length(i)) for i in range(rows))
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            _copy_from(cur, table_name, payload, "FORMAT TEXT", source,
                       shared_path)
            assert _count(cur, table_name, storage) == rows
            cur.execute(f'SELECT sum(x), sum(length(label)) FROM '
                        f'public."{table_name}"')
            assert cur.fetchone() == (rows * (rows - 1) // 2,
                                      sum(map(_label_length, range(rows))))
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_large_text_copy_bad_row_inserts_nothing(conn: psycopg.Connection,
                                                 table_name: str, storage: str,
                                                 source: str,
                                                 shared_path: Path) -> None:
    payload = (_text_rows(200_000) + b"oops\n" +
               _text_rows(_ROWS - 200_000, 200_000))
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            with pytest.raises(psycopg.Error):
                _copy_from(cur, table_name, payload, "FORMAT TEXT", source,
                           shared_path)
            assert _count(cur, table_name, storage) == 0
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


def _binary_rows(cur, count: int) -> bytes:
    with cur.copy(f"COPY (SELECT i::INT AS x, 'name' || i::VARCHAR AS label "
                  f"FROM range({count}) t(i)) TO STDOUT (FORMAT BINARY)") as cp:
        return b"".join(bytes(part) for part in cp)


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_large_binary_copy_keeps_every_row(conn: psycopg.Connection,
                                           table_name: str, storage: str,
                                           source: str,
                                           shared_path: Path) -> None:
    with conn.cursor() as cur:
        payload = _binary_rows(cur, _ROWS)
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            _copy_from(cur, table_name, payload, "FORMAT BINARY", source,
                       shared_path)
            assert _count(cur, table_name, storage) == _ROWS
            cur.execute(f'SELECT sum(x), count(DISTINCT label) FROM '
                        f'public."{table_name}"')
            assert cur.fetchone() == (_ROWS * (_ROWS - 1) // 2, _ROWS)
            assert _count(cur, table_name, storage,
                          "WHERE label = 'name' || x::VARCHAR") == _ROWS
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.usefixtures("own_server")
def test_binary_copy_from_file_on_one_thread_reads_ahead_within_its_limit(
        conn: psycopg.Connection, table_name: str, shared_path: Path) -> None:
    conn.execute("SET threads = 1")
    with conn.cursor() as cur:
        payload = _binary_rows(cur, 400_000)
        assert len(payload) > 8 << 20
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            _copy_from(cur, table_name, payload, "FORMAT BINARY", "file",
                       shared_path)
            cur.execute(f'SELECT count(*), sum(x), count(DISTINCT label) FROM '
                        f'public."{table_name}"')
            assert cur.fetchone() == (400_000, 400_000 * 399_999 // 2, 400_000)
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


def _bytea_value(i: int) -> bytes:
    length = i % 100 + 1
    if i % 3 == 1:
        return bytes(97 + (i + k) % 26 for k in range(length))
    return bytes((i + k) % 256 for k in range(length))


def _bytea_text_field(i: int, value: bytes) -> bytes:
    if i % 3 == 0:
        return b"\\\\x" + value.hex().encode()
    if i % 3 == 1:
        return value
    return b"".join(b"\\\\%03o" % byte for byte in value)


def _bytea_payload(fmt: str, values: list[bytes]) -> bytes:
    if fmt == "TEXT":
        return b"".join(b"%d\t%s\n" % (i, _bytea_text_field(i, value))
                        for i, value in enumerate(values))
    rows = b"".join(struct.pack("!hiii", 2, 4, i, len(value)) + value
                    for i, value in enumerate(values))
    return (b"PGCOPY\n\xff\r\n\x00" + struct.pack("!ii", 0, 0) + rows +
            struct.pack("!h", -1))


@pytest.mark.parametrize("fmt", ["TEXT", "BINARY"])
@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_large_bytea_copy_keeps_every_value(conn: psycopg.Connection,
                                            table_name: str, storage: str,
                                            source: str, fmt: str,
                                            shared_path: Path) -> None:
    values = [_bytea_value(i) for i in range(100_000)]
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, b BYTEA)'
                    f" {storage}")
        try:
            _copy_from(cur, table_name, _bytea_payload(fmt, values),
                       f"FORMAT {fmt}", source, shared_path)
            assert _count(cur, table_name, storage) == len(values)
            cur.execute(f'SELECT x, b FROM public."{table_name}" ORDER BY x')
            wrong = [x for x, b in cur if b != values[x]]
            assert not wrong, wrong[:5]
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("fmt", ["TEXT", "BINARY"])
@pytest.mark.parametrize("source", _SOURCES)
def test_bytea_copy_values_longer_than_a_batch(conn: psycopg.Connection,
                                              table_name: str, source: str,
                                              fmt: str,
                                              shared_path: Path) -> None:
    values = [bytes(range(256)) * 1024, b"y" * 200_000,
              bytes(range(256)) * 512]
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, b BYTEA)')
        try:
            _copy_from(cur, table_name, _bytea_payload(fmt, values),
                       f"FORMAT {fmt}", source, shared_path)
            cur.execute(f'SELECT x, b FROM public."{table_name}" ORDER BY x')
            assert [(x, len(b), b == values[x]) for x, b in cur] == [
                (x, len(value), True) for x, value in enumerate(values)]
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


def _row_at(payload: bytes, at: int) -> int:
    pos = 19
    while True:
        end = pos + 2
        for _ in range(struct.unpack_from("!h", payload, pos)[0]):
            length = struct.unpack_from("!i", payload, end)[0]
            end += 4 + max(length, 0)
        if end > at:
            return pos
        pos = end


def _damaged(payload: bytes, damage: str) -> bytes:
    if damage == "after_trailer":
        return payload + b"\x00\x01"
    if damage == "truncated":
        return payload[:_row_at(payload, len(payload) * 2 // 3) + 1]
    row = _row_at(payload, len(payload) // 3)
    return payload[:row] + struct.pack("!h", -2) + payload[row + 2:]


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
@pytest.mark.parametrize("damage, message", [
    ("after_trailer", "received copy data after EOF marker"),
    ("truncated", "unexpected EOF in COPY data"),
    ("negative_count", "row field count is -2, expected 2"),
], ids=["after_trailer", "truncated", "negative_count"])
def test_large_binary_copy_damaged_stream_inserts_nothing(
        conn: psycopg.Connection, table_name: str, storage: str,
        damage: str, message: str, source: str, shared_path: Path) -> None:
    with conn.cursor() as cur:
        payload = _damaged(_binary_rows(cur, _ROWS), damage)
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            with pytest.raises(psycopg.errors.BadCopyFileFormat,
                               match=f"^{message}"):
                _copy_from(cur, table_name, payload, "FORMAT BINARY", source,
                           shared_path)
            assert _count(cur, table_name, storage) == 0
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
def test_large_binary_copy_without_a_trailer_keeps_every_row(
        conn: psycopg.Connection, table_name: str, source: str,
        shared_path: Path) -> None:
    with conn.cursor() as cur:
        payload = _binary_rows(cur, _ROWS)
        assert payload.endswith(b"\xff\xff")
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            _copy_from(cur, table_name, payload[:-2], "FORMAT BINARY", source,
                       shared_path)
            cur.execute(f'SELECT count(*), sum(x) FROM public."{table_name}"')
            assert cur.fetchone() == (_ROWS, _ROWS * (_ROWS - 1) // 2)
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
def test_binary_copy_reports_its_first_bad_row_before_a_truncated_end(
        conn: psycopg.Connection, table_name: str, source: str,
        shared_path: Path) -> None:
    with conn.cursor() as cur:
        payload = _binary_rows(cur, 1000)
        bad_row = (struct.pack("!hii", 3, 4, 1) + struct.pack("!i", 1) + b"A" +
                   struct.pack("!i", 1) + b"B")
        payload = payload[:19] + bad_row + payload[19:len(payload) - 9]
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            with pytest.raises(psycopg.Error,
                               match="row field count is 3, expected 2"):
                _copy_from(cur, table_name, payload, "FORMAT BINARY", source,
                           shared_path)
            assert _count(cur, table_name, "") == 0
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


_PGCOPY_HEADER = b"PGCOPY\n\xff\r\n\x00" + struct.pack("!ii", 0, 0)
_PGCOPY_ROW = struct.pack("!hii", 1, 4, 7)
_PGCOPY_NULL_ROW = struct.pack("!hi", 1, -1)
_PGCOPY_EXTENDED = (b"PGCOPY\n\xff\r\n\x00" + struct.pack("!ii", 0, 8) +
                    b"abcdefgh" + _PGCOPY_ROW + b"\xff\xff")


@pytest.mark.parametrize("chunks, loaded", [
    ([_PGCOPY_HEADER], 0),
    ([_PGCOPY_HEADER, b"\xff\xff"], 0),
    ([_PGCOPY_HEADER, _PGCOPY_ROW, b"\xff\xff"], 1),
    ([bytes([byte]) for byte in _PGCOPY_EXTENDED], 1),
    ([bytes([byte]) for byte in _PGCOPY_HEADER + _PGCOPY_NULL_ROW +
      _PGCOPY_ROW + b"\xff\xff"], 2),
    ([_PGCOPY_HEADER + _PGCOPY_ROW[:5],
      _PGCOPY_ROW[5:] + _PGCOPY_NULL_ROW + b"\xff\xff"], 2),
], ids=["header_only", "header_and_trailer", "rows_apart",
        "extension_byte_by_byte", "null_byte_by_byte",
        "row_ends_with_the_next_row"])
def test_binary_copy_from_stdin_takes_any_split_of_the_stream(
        conn: psycopg.Connection, table_name: str, chunks: list[bytes],
        loaded: int) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(a INT)')
        try:
            with cur.copy(
                    f'COPY public."{table_name}" FROM STDIN (FORMAT BINARY)'
            ) as cp:
                for chunk in chunks:
                    cp.write(chunk)
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone()[0] == loaded
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


def test_binary_copy_from_stdin_refuses_data_after_its_trailer(
        conn: psycopg.Connection, table_name: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(a INT)')
        try:
            with pytest.raises(psycopg.errors.BadCopyFileFormat,
                               match="received copy data after EOF marker"):
                with cur.copy(
                        f'COPY public."{table_name}" FROM STDIN (FORMAT BINARY)'
                ) as cp:
                    cp.write(_PGCOPY_HEADER + _PGCOPY_ROW + b"\xff\xff")
                    cp.write(_PGCOPY_ROW)
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone()[0] == 0
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


_PGCOPY_SIGNATURE = b"PGCOPY\n\xff\r\n\x00"


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("payload, message", [
    (b"PGCOPX\n\xff\r\n\x00" + struct.pack("!ii", 0, 0),
     "COPY file signature not recognized"),
    (_PGCOPY_SIGNATURE + b"\x00\x00", r"invalid COPY file header \(missing flags\)"),
    (_PGCOPY_SIGNATURE + struct.pack("!ii", 1 << 16, 0) + b"\xff\xff",
     r"invalid COPY file header \(WITH OIDS\)"),
    (_PGCOPY_SIGNATURE + struct.pack("!ii", 1 << 17, 0) + b"\xff\xff",
     "unrecognized critical flags in COPY file header"),
    (_PGCOPY_SIGNATURE + struct.pack("!i", 0) + b"\x00",
     r"invalid COPY file header \(missing length\)"),
    (_PGCOPY_SIGNATURE + struct.pack("!ii", 0, 100) + b"abc",
     r"invalid COPY file header \(wrong length\)"),
    (_PGCOPY_HEADER + struct.pack("!h", -2), "row field count is -2, expected 2"),
    (_PGCOPY_HEADER + struct.pack("!hi", 2, -2) + b"\xff\xff", "invalid field size"),
    (_PGCOPY_HEADER + struct.pack("!hi", 2, 4) + b"\x00\x00",
     "unexpected EOF in COPY data"),
    (_PGCOPY_HEADER + struct.pack("!h", 2) + b"\x00\x00",
     "unexpected EOF in COPY data"),
    (_PGCOPY_HEADER + struct.pack("!hi", 2, -1) + b"\x00",
     "unexpected EOF in COPY data"),
    (_PGCOPY_HEADER + struct.pack("!hi", 3, -1),
     "row field count is 3, expected 2"),
], ids=["signature", "flags_cut", "with_oids", "critical_flag", "length_cut",
        "extension_cut", "negative_count", "negative_size", "row_cut",
        "field_length_cut", "cut_after_null", "cut_row_of_wrong_width"])
def test_binary_copy_framing_errors_are_postgresqls(
        conn: psycopg.Connection, table_name: str, payload: bytes, message: str,
        source: str, shared_path: Path) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(a INT, b INT)')
        try:
            with pytest.raises(psycopg.errors.BadCopyFileFormat,
                               match=f"^{message}"):
                _copy_from(cur, table_name, payload, "FORMAT BINARY", source,
                           shared_path)
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
def test_binary_copy_refuses_a_byte_after_its_last_row(
        conn: psycopg.Connection, table_name: str, source: str,
        shared_path: Path) -> None:
    payload = _PGCOPY_HEADER + struct.pack("!hiiii", 2, 4, 7, 4, 8) + b"\x00"
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(a INT, b INT)')
        try:
            with pytest.raises(psycopg.errors.BadCopyFileFormat,
                               match="^unexpected EOF in COPY data"):
                _copy_from(cur, table_name, payload, "FORMAT BINARY", source,
                           shared_path)
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("payload", [b"", _PGCOPY_HEADER[:5]],
                         ids=["no_bytes", "cut_signature"])
def test_binary_copy_without_a_whole_signature_is_an_error(
        conn: psycopg.Connection, table_name: str, payload: bytes,
        source: str, shared_path: Path) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(a INT)')
        try:
            with pytest.raises(psycopg.errors.BadCopyFileFormat):
                if source == "file":
                    path = shared_path / "copy.dat"
                    path.write_bytes(payload)
                    cur.execute(f"COPY public.\"{table_name}\" FROM '{path}' "
                                f"(FORMAT BINARY)")
                else:
                    with cur.copy(f'COPY public."{table_name}" FROM STDIN '
                                  f'(FORMAT BINARY)') as cp:
                        cp.write(payload)
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("source", _SOURCES)
@pytest.mark.parametrize("payload", [b"1\t\xc3\\\xa9\n", b"1\xc3\\\xa9\tx\n"],
                         ids=["text_column", "integer_column"])
def test_text_copy_refuses_bytes_unescaping_would_join_into_utf8(
        conn: psycopg.Connection, table_name: str, payload: bytes,
        source: str, shared_path: Path) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(a INT, b TEXT)')
        try:
            with pytest.raises(psycopg.errors.CharacterNotInRepertoire,
                               match="0xc3 0x5c"):
                _copy_from(cur, table_name, payload, "FORMAT TEXT", source,
                           shared_path)
            cur.execute(f'SELECT count(*) FROM public."{table_name}"')
            assert cur.fetchone()[0] == 0
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


_RANGE = 8 << 20


def _boundary_payload(header: bool) -> tuple[bytes, list[int]]:
    head = b"x\tlabel\n" if header else b""
    rows = []
    lengths = []
    pos = len(head)
    for x, row_sep in enumerate((_RANGE - 1, 2 * _RANGE, 3 * _RANGE + 1)):
        prefix = b"%d\t" % x
        length = row_sep - pos - len(prefix)
        rows.append(prefix + b"y" * length + b"\n")
        lengths.append(length)
        pos = row_sep + 1
    for x in range(3, 8):
        rows.append(b"%d\tz\n" % x)
        lengths.append(1)
    return head + b"".join(rows), lengths


def _assert_lengths(cur, table: str, storage: str,
                    lengths: list[int]) -> None:
    assert _count(cur, table, storage) == len(lengths)
    cur.execute(f'SELECT x, length(label) FROM public."{table}" ORDER BY x')
    assert cur.fetchall() == list(enumerate(lengths))


@pytest.mark.parametrize("header", [False, True], ids=["plain", "header"])
@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_text_file_rows_on_range_boundaries(conn: psycopg.Connection,
                                            table_name: str, storage: str,
                                            header: bool,
                                            shared_path: Path) -> None:
    payload, lengths = _boundary_payload(header)
    options = "FORMAT TEXT, HEADER" if header else "FORMAT TEXT"
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            _copy_from(cur, table_name, payload, options, "file", shared_path)
            _assert_lengths(cur, table_name, storage, lengths)
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("storage", _STORAGES, ids=["table"])
def test_text_copy_from_named_pipe(conn: psycopg.Connection, table_name: str,
                                   storage: str, shared_path: Path) -> None:
    pipe = shared_path / "rows.pipe"
    os.mkfifo(pipe)
    writer = threading.Thread(target=pipe.write_bytes,
                              args=(b"x\tlabel\n" + _text_rows(_ROWS),),
                              daemon=True)
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)'
                    f" {storage}")
        try:
            writer.start()
            cur.execute(f"COPY public.\"{table_name}\" FROM '{pipe}' "
                        "(FORMAT TEXT, HEADER)")
            writer.join(timeout=60)
            assert _count(cur, table_name, storage) == _ROWS
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize("setting", ["async_threads", "read_ahead_depth"])
@pytest.mark.parametrize("fmt", ["text", "binary"])
def test_file_copy_without_read_ahead(conn: psycopg.Connection,
                                      table_name: str, setting: str, fmt: str,
                                      shared_path: Path) -> None:
    with conn.cursor() as cur:
        cur.execute(f"SET {setting} = 0")
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            if fmt == "text":
                payload, lengths = _boundary_payload(False)
                _copy_from(cur, table_name, payload, "FORMAT TEXT", "file",
                           shared_path)
                _assert_lengths(cur, table_name, "", lengths)
            else:
                _copy_from(cur, table_name, _binary_rows(cur, _ROWS),
                           "FORMAT BINARY", "file", shared_path)
                assert _count(cur, table_name, "") == _ROWS
        finally:
            cur.execute(f"RESET {setting}")
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')


@pytest.mark.parametrize(
    "payload,options",
    [(b"", "FORMAT TEXT"), (b"x\tlabel\n", "FORMAT TEXT, HEADER"),
     (b"x\tlabel", "FORMAT TEXT, HEADER")],
    ids=["empty", "header_only", "header_without_newline"])
def test_text_file_copy_without_rows(conn: psycopg.Connection,
                                     table_name: str, payload: bytes,
                                     options: str, shared_path: Path) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table_name}"(x INT, label VARCHAR)')
        try:
            _copy_from(cur, table_name, payload, options, "file", shared_path)
            assert _count(cur, table_name, "") == 0
        finally:
            cur.execute(f'DROP TABLE IF EXISTS public."{table_name}"')
