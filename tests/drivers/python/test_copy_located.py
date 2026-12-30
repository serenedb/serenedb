"""COPY FROM in the PostgreSQL text formats: CSV over STDIN in any chunking,
errors that name their line, column and value, and ON_ERROR's notices."""

from __future__ import annotations

import os
import shutil
import uuid
from pathlib import Path

import psycopg
import pytest
from spec_loader import conn_kwargs

_UNIT_BYTES = 1 << 20


@pytest.fixture()
def conn() -> psycopg.Connection:
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    c.notices = []
    c.add_notice_handler(lambda d: c.notices.append(d.message_primary))
    yield c
    c.close()


@pytest.fixture()
def table(conn: psycopg.Connection) -> str:
    name = f"copy_located_{uuid.uuid4().hex[:12]}"
    yield name
    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS public."{name}"')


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


def _create(conn: psycopg.Connection, table: str, columns: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table}"({columns})')


def _copy_in(conn: psycopg.Connection, sql: str, data: bytes,
             chunk: int = _UNIT_BYTES) -> None:
    with conn.cursor() as cur:
        with cur.copy(sql) as cp:
            for off in range(0, len(data), chunk):
                cp.write(data[off:off + chunk])


def _copy_error(conn: psycopg.Connection, sql: str, data: bytes,
                chunk: int = _UNIT_BYTES) -> psycopg.Error:
    with pytest.raises(psycopg.Error) as info:
        _copy_in(conn, sql, data, chunk)
    return info.value


def _copy_file(conn: psycopg.Connection, table: str, shared_path: Path,
               data: bytes, options: str) -> int:
    path = shared_path / f"{uuid.uuid4().hex}.dat"
    path.write_bytes(data)
    return conn.execute(f"""COPY public."{table}" FROM '{path}' ({options})""").rowcount


@pytest.mark.parametrize("columns, data, options, rows", [
    ("a INT DEFAULT 7, b VARCHAR", b"D\tx\n5\ty\n12\tz\n",
     "FORMAT text, DEFAULT 'D', RENDERING duckdb", [(7, "x"), (5, "y"), (12, "z")]),
    ("a VARCHAR, b VARCHAR", b"a,b\n1,2\n",
     "FORMAT csv, HEADER MATCH, DEFAULT 'a'", [("1", "2")]),
    ("a VARCHAR", b"a\\b\n", r"FORMAT csv, ESCAPE '\'", [("a\\b",)]),
])
def test_file_copy_command_tag_and_rows(conn, table, shared_path, columns, data, options, rows):
    _create(conn, table, columns)
    assert _copy_file(conn, table, shared_path, data, options) == len(rows)
    assert conn.execute(f'SELECT * FROM public."{table}" ORDER BY ALL').fetchall() == sorted(rows)


@pytest.mark.parametrize("columns, data, options, message, context", [
    ("a VARCHAR, b VARCHAR", b"", "FORMAT csv, HEADER MATCH",
     "wrong number of fields in header line: got 1, expected 2", 'line 1: ""'),
    ("a VARCHAR", b'"abc', "FORMAT csv",
     "unterminated CSV quoted field", 'line 1: ""abc"'),
    ("a VARCHAR, b VARCHAR", b"1\t2\n\n3\t4\n", "FORMAT text",
     'missing data for column "b"', 'line 2: ""'),
    ("a VARCHAR, b VARCHAR", b"1\t2\n\\.\tx\n", "FORMAT text",
     "end-of-copy marker is not alone on its line", r'line 2, column a: "\."'),
])
def test_file_copy_error_fields(conn, table, shared_path, columns, data, options, message, context):
    _create(conn, table, columns)
    with pytest.raises(psycopg.errors.BadCopyFileFormat) as info:
        _copy_file(conn, table, shared_path, data, options)
    assert info.value.sqlstate == "22P04"
    assert info.value.diag.message_primary == message
    assert info.value.diag.context == f"COPY {table}, {context}"


def test_file_copy_first_end_marker_wins(conn, table, shared_path):
    _create(conn, table, "a VARCHAR")
    conn.execute("SET threads = 1")
    rows = 400_000
    data = b"a\n" * rows + b"\\.\n" + b"\n" * rows + b"\\.\n"
    assert _copy_file(conn, table, shared_path, data, "FORMAT text") == rows
    assert conn.execute(f'SELECT count(*) FROM public."{table}"').fetchone() == (rows,)


def test_file_copy_notices_only_for_skipped_rows(conn, table, shared_path):
    _create(conn, table, "a INT")
    options = "FORMAT text, ON_ERROR IGNORE, RENDERING duckdb"
    assert _copy_file(conn, table, shared_path, b"1\n2\n", options) == 2
    assert conn.notices == []
    assert _copy_file(conn, table, shared_path, b"3\nx\n4\n", options) == 2
    assert conn.notices == ["1 row was skipped due to data type incompatibility"]
    assert conn.execute(f'SELECT sum(a), count(*) FROM public."{table}"').fetchall() == [(10, 4)]


def test_file_copy_validates_utf8_before_unescaping(conn, table, shared_path):
    _create(conn, table, "a INT, b VARCHAR")
    options = "FORMAT text, RENDERING duckdb"
    for data in (b"1\t\xc3\\\xa9\n", b"1\xc3\\\xa9\tx\n"):
        with pytest.raises(psycopg.errors.CharacterNotInRepertoire) as info:
            _copy_file(conn, table, shared_path, data, options)
        assert info.value.sqlstate == "22021"
        assert info.value.diag.message_primary == 'invalid byte sequence for encoding "UTF8": 0xc3 0x5c'
    assert _copy_file(conn, table, shared_path, b"2\t\\xc3\\xa9\n", options) == 1
    assert conn.execute(f'SELECT b FROM public."{table}"').fetchall() == [("é",)]


def _good_rows(count: int, start: int = 0) -> bytes:
    return b"".join(b'%d,"q, %d"\n' % (i, i) for i in range(start, start + count))


def _quoted_rows(count: int) -> tuple[bytes, list[tuple[int, str]]]:
    rows = []
    out = []
    for i in range(count):
        value = f'line "{i}",\nnext\r\n{"x" * (i % 17)}'
        rows.append((i, value))
        out.append(f'{i},"{value.replace(chr(34), chr(34) * 2)}"\n')
    return "".join(out).encode(), rows


@pytest.mark.parametrize("chunk", [5, 4096, _UNIT_BYTES])
def test_csv_stdin_quoted_newlines_in_any_chunking(conn: psycopg.Connection,
                                                   table: str,
                                                   chunk: int) -> None:
    _create(conn, table, "a INT, b TEXT")
    data, rows = _quoted_rows(20000 if chunk > 5 else 2000)
    _copy_in(conn, f'COPY public."{table}" FROM STDIN (FORMAT csv)', data,
             chunk)
    with conn.cursor() as cur:
        cur.execute(f'SELECT a, b FROM public."{table}" ORDER BY a')
        assert cur.fetchall() == rows


@pytest.mark.parametrize("chunk", [3, _UNIT_BYTES])
def test_csv_stdin_escape_differs_from_quote(conn: psycopg.Connection,
                                             table: str, chunk: int) -> None:
    _create(conn, table, "a INT, b TEXT")
    data = b"".join(b"%d;'it\\'s %d\\\\;\nend'\n" % (i, i) for i in range(3000))
    _copy_in(conn,
             f"COPY public.\"{table}\" FROM STDIN "
             f"(FORMAT csv, DELIMITER ';', QUOTE '''', ESCAPE '\\')",
             data, chunk)
    with conn.cursor() as cur:
        cur.execute(f'SELECT count(*), min(b), max(a) FROM public."{table}"')
        count, first, last = cur.fetchone()
    assert (count, last) == (3000, 2999)
    assert first == "it's 0\\;\nend"


@pytest.mark.parametrize("fmt", ["text", "csv", "binary"])
def test_generated_columns_are_left_out(conn: psycopg.Connection, table: str,
                                        fmt: str) -> None:
    _create(conn, table,
            "a INT, b INT GENERATED ALWAYS AS (a * 2) STORED, "
            "v INT GENERATED ALWAYS AS (a + 1) VIRTUAL, c INT")
    with conn.cursor() as cur:
        cur.execute(f'INSERT INTO public."{table}" (a, c) VALUES (1, 10)')
        with cur.copy(f'COPY public."{table}" TO STDOUT (FORMAT {fmt})') as cp:
            data = b"".join(cp)
    if fmt == "text":
        assert data == b"1\t10\n"
    _copy_in(conn, f'COPY public."{table}" FROM STDIN (FORMAT {fmt})', data)
    with conn.cursor() as cur:
        cur.execute(f'SELECT a, b, v, c FROM public."{table}"')
        assert cur.fetchall() == [(1, 2, 2, 10), (1, 2, 2, 10)]


def test_value_error_names_line_column_and_value(conn: psycopg.Connection,
                                                 table: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    rows = 200000
    data = _good_rows(rows) + b'zz,"bad"\n' + _good_rows(10, rows)
    error = _copy_error(conn, f'COPY public."{table}" FROM STDIN (FORMAT csv)',
                        data)
    assert len(data) > 3 * _UNIT_BYTES
    assert error.diag.sqlstate == "22P02"
    assert error.diag.message_primary == 'invalid input syntax for type integer: "zz"'
    assert error.diag.context == f'COPY {table}, line {rows + 1}, column a: "zz"'


def test_first_error_in_file_order_wins(conn: psycopg.Connection,
                                        table: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    data = (_good_rows(50000) + b"x1,y\n" + _good_rows(250000, 50000) +
            b"x2,y\n" + _good_rows(10))
    for _ in range(3):
        error = _copy_error(conn,
                            f'COPY public."{table}" FROM STDIN (FORMAT csv)',
                            data)
        assert error.diag.context == f'COPY {table}, line 50001, column a: "x1"'


def test_line_counts_newlines_inside_quotes(conn: psycopg.Connection,
                                            table: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    data = b'1,"two\nlines"\n2,"three\nmore\nlines"\nbad,x\n'
    error = _copy_error(conn, f'COPY public."{table}" FROM STDIN (FORMAT csv)',
                        data)
    assert error.diag.context == f'COPY {table}, line 6, column a: "bad"'
    error = _copy_error(conn, f'COPY public."{table}" FROM STDIN (FORMAT csv)',
                        b'1,"a\nb"\n2,"open\n')
    assert error.diag.message_primary == "unterminated CSV quoted field"
    assert error.diag.context == f'COPY {table}, line 4: "2,"open\n"'


def _quoted_breaks(count: int) -> tuple[bytes, int]:
    out = []
    breaks = 0
    for i in range(count):
        if i % 997 == 500:
            out.append(b'%d,"split\nat %d"\n' % (i, i))
            breaks += 1
        elif i % 3 == 0:
            out.append(b'%d,"q, ""%d"""\n' % (i, i))
        else:
            out.append(b'%d,"q, %d"\n' % (i, i))
    return b"".join(out), breaks


@pytest.mark.parametrize("source", ["stdin", "file"])
def test_line_counts_quoted_breaks_among_quoted_rows(
        conn: psycopg.Connection, table: str, shared_path: Path,
        source: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    rows = 400000
    data, breaks = _quoted_breaks(rows)
    data += b'bad,"x"\n'
    expected = f'COPY {table}, line {rows + breaks + 1}, column a: "bad"'
    if source == "stdin":
        error = _copy_error(
            conn, f'COPY public."{table}" FROM STDIN (FORMAT csv)', data)
        assert error.diag.context == expected
        return
    path = shared_path / "quoted_breaks.csv"
    path.write_bytes(data)
    with pytest.raises(psycopg.Error) as info, conn.cursor() as cur:
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' (FORMAT csv)")
    assert info.value.diag.context == expected
    path.write_bytes(data[:-len(b'bad,"x"\n')])
    with conn.cursor() as cur:
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' (FORMAT csv)")
        cur.execute(f"SELECT count(*), count(*) FILTER (WHERE b LIKE 'split%'), "
                    f"max(b) FILTER (WHERE a = 6), max(b) FILTER (WHERE a = 7) "
                    f'FROM public."{table}"')
        assert cur.fetchone() == (rows, breaks, 'q, "6"', "q, 7")


def test_value_error_shows_at_most_100_bytes(conn: psycopg.Connection,
                                             table: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    value = "x" * 99 + "é" + "y" * 50
    shown = "x" * 99 + "..."
    error = _copy_error(conn, f'COPY public."{table}" FROM STDIN (FORMAT csv)',
                        f"{value},b\n".encode())
    assert error.diag.message_primary == (
        f'invalid input syntax for type integer: "{value}"')
    assert error.diag.context == f'COPY {table}, line 1, column a: "{shown}"'
    conn.notices.clear()
    _copy_in(conn, f'COPY public."{table}" FROM STDIN '
             "(FORMAT csv, ON_ERROR ignore, LOG_VERBOSITY verbose)",
             f"{value},b\n1,a\n".encode())
    assert conn.notices == [
        f'skipping row due to data type incompatibility at line 1 for column "a": "{shown}"',
        "1 row was skipped due to data type incompatibility",
    ]


@pytest.mark.parametrize("fmt,data,line,text", [
    ("csv", b"1,a\n2\n", 2, "2"),
    ("csv", b"1,a\n2,b,c\n", 2, "2,b,c"),
    ("text", b"1\ta\n2\n", 2, "2"),
    ("text", b"1\ta\n2\tb\tc\n", 2, "2\tb\tc"),
    ("csv", b"1,a\r\n2,b,c\r\n", 2, "2,b,c"),
    ("text", b"1\ta\r\n2\tb\tc\r\n", 2, "2\tb\tc"),
    ("csv", b"1,a\n2,b,c", 2, "2,b,c"),
], ids=["csv-missing", "csv-extra", "text-missing", "text-extra", "csv-crlf",
        "text-crlf", "csv-last-line"])
def test_structure_errors_name_the_line(conn: psycopg.Connection, table: str,
                                        fmt: str, data: bytes, line: int,
                                        text: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    error = _copy_error(conn,
                        f'COPY public."{table}" FROM STDIN (FORMAT {fmt})',
                        data)
    assert error.diag.sqlstate == "22P04"
    assert error.diag.context == f'COPY {table}, line {line}: "{text}"'


def test_binary_errors_name_the_tuple(conn: psycopg.Connection,
                                      table: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    header = b"PGCOPY\n\xff\r\n\x00" + b"\x00" * 8
    good = b"\x00\x02\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x01x"
    bad_count = b"\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02"
    error = _copy_error(conn,
                        f'COPY public."{table}" FROM STDIN (FORMAT binary)',
                        header + good + bad_count + b"\xff\xff")
    assert error.diag.message_primary == "row field count is 1, expected 2"
    assert error.diag.context == f"COPY {table}, line 2"
    short_int = b"\x00\x02\x00\x00\x00\x02\x00\x01\x00\x00\x00\x01x"
    error = _copy_error(conn,
                        f'COPY public."{table}" FROM STDIN (FORMAT binary)',
                        header + good + short_int + b"\xff\xff")
    assert error.diag.context == f"COPY {table}, line 2, column a"


def test_binary_first_failure_in_file_order_wins(conn: psycopg.Connection,
                                                 table: str,
                                                 shared_path: Path) -> None:
    _create(conn, table, "a INT, b INT")
    header = b"PGCOPY\n\xff\r\n\x00" + b"\x00" * 8
    good = b"\x00\x02\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02"
    short_a = b"\x00\x02\x00\x00\x00\x01x\x00\x00\x00\x04\x00\x00\x00\x02"
    short_b = b"\x00\x02\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x01y"
    batch_rows = (1 << 20) // len(good)
    rows = [good] * (10 * batch_rows)
    rows[batch_rows - 300] = short_a
    rows[batch_rows - 290] = short_b
    for batch in range(1, 10):
        rows[batch * batch_rows + 10] = short_a
    path = shared_path / "binary_failures.bin"
    path.write_bytes(header + b"".join(rows) + b"\xff\xff")
    with pytest.raises(psycopg.Error) as info, conn.cursor() as cur:
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' (FORMAT binary)")
    assert info.value.diag.context == (
        f"COPY {table}, line {batch_rows - 299}, column a")


def _binary_row(i: int) -> bytes:
    return (b"\x00\x02\x00\x00\x00\x04" + i.to_bytes(4, "big") +
            b"\x00\x00\x00\x01x")


@pytest.mark.parametrize("rows, message, line", [
    pytest.param(
        [_binary_row(i) for i in range(8)] +
        [b"\x00\x03" + _binary_row(8)[2:], _binary_row(9)],
        "row field count is 3, expected 2", 9, id="field_count"),
    pytest.param(
        [_binary_row(i) for i in range(8)] +
        [b"\x00\x02\xff\xff\xff\xfe", _binary_row(9)],
        "invalid field size", 9, id="field_size"),
    pytest.param(
        [_binary_row(i) for i in range(9)] + [_binary_row(9)[:-3]],
        "unexpected EOF in COPY data", 10, id="truncated"),
    pytest.param(
        [_binary_row(i) for i in range(8)] + [b"\xff\xfe", _binary_row(9)],
        "row field count is -2, expected 2", 9, id="negative_count"),
    pytest.param(
        [_binary_row(i) for i in range(10)] + [b"\xff\xff\x00"],
        "received copy data after EOF marker", 11, id="after_marker"),
])
def test_binary_framing_errors_name_the_line(
        conn: psycopg.Connection, table: str, shared_path: Path,
        rows: list[bytes], message: str, line: int) -> None:
    _create(conn, table, "a INT, b TEXT")
    header = b"PGCOPY\n\xff\r\n\x00" + b"\x00" * 8
    trailer = b"" if message.startswith("unexpected EOF") else b"\xff\xff"
    data = header + b"".join(rows) + trailer
    path = shared_path / "framing.bin"
    path.write_bytes(data)
    error = _copy_error(conn,
                        f'COPY public."{table}" FROM STDIN (FORMAT binary)',
                        data)
    assert error.diag.message_primary == message
    assert error.diag.context == f"COPY {table}, line {line}"
    with pytest.raises(psycopg.Error) as info, conn.cursor() as cur:
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' (FORMAT binary)")
    assert info.value.diag.message_primary == message
    assert info.value.diag.context == f"COPY {table}, line {line}"
    with pytest.raises(psycopg.Error) as info, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM read_binary('{path}', "
                    "columns := {'a': 'INT', 'b': 'TEXT'})")
    assert info.value.diag.message_primary == message
    assert info.value.diag.context == f"read_binary '{path}', line {line}"


def test_binary_framing_error_in_a_later_file_range(
        conn: psycopg.Connection, table: str, shared_path: Path) -> None:
    _create(conn, table, "a INT, b TEXT")
    header = b"PGCOPY\n\xff\r\n\x00" + b"\x00" * 8
    good = _binary_row(1)
    rows = (20 << 20) // len(good)
    path = shared_path / "late_framing.bin"
    path.write_bytes(header + good * rows + b"\x00\x02\xff\xff\xff\xfe" +
                     good + b"\xff\xff")
    with pytest.raises(psycopg.Error) as info, conn.cursor() as cur:
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' (FORMAT binary)")
    assert info.value.diag.message_primary == "invalid field size"
    assert info.value.diag.context == f"COPY {table}, line {rows + 1}"


def test_errors_in_a_later_file_range(conn: psycopg.Connection, table: str,
                                      shared_path: Path) -> None:
    _create(conn, table, "a INT, b TEXT")
    rows = 1200000
    path = shared_path / "late_error.csv"
    path.write_bytes(_good_rows(rows) + b'oops,"x"\n' + _good_rows(5, rows))
    assert path.stat().st_size > 2 * (8 << 20)
    with pytest.raises(psycopg.Error) as info, conn.cursor() as cur:
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' (FORMAT csv)")
    assert info.value.diag.context == (
        f'COPY {table}, line {rows + 1}, column a: "oops"')


_CR_TEXT = ("literal carriage return found in data",
            'Use "\\r" to represent carriage return.')
_LF_TEXT = ("literal newline found in data", 'Use "\\n" to represent newline.')
_CR_CSV = ("unquoted carriage return found in data",
           "Use quoted CSV field to represent carriage return.")
_LF_CSV = ("unquoted newline found in data",
           "Use quoted CSV field to represent newline.")


@pytest.mark.parametrize("fmt,data,error", [
    ("text", b"1\ta\n2\tb\r\n", _CR_TEXT),
    ("text", b"1\ta\r\n2\tb\n", _LF_TEXT),
    ("text", b"1\ta\r\n2\tb\rc\r\n", _CR_TEXT),
    ("text", b"1\ta\r\n2\tb\r", _CR_TEXT),
    ("text", b"1\ta\r2\tb\nc\r", _LF_TEXT),
    ("text", b"1\ta\r\n2\tb\\\r\n", _LF_TEXT),
    ("csv", b"1,a\n2,b\r\n", _CR_CSV),
    ("csv", b"1,a\r\n2,b\n", _LF_CSV),
    ("csv", b"1,a\r2,b\nc\r", _LF_CSV),
], ids=["text-lf-then-crlf", "text-crlf-then-lf", "text-crlf-lone-cr",
        "text-crlf-cr-at-end", "text-cr-then-lf", "text-crlf-escaped-cr",
        "csv-lf-then-crlf", "csv-crlf-then-lf", "csv-cr-then-lf"])
def test_line_endings_match_the_first_line(conn: psycopg.Connection,
                                           table: str, fmt: str, data: bytes,
                                           error: tuple[str, str]) -> None:
    _create(conn, table, "a INT, b TEXT")
    raised = _copy_error(conn,
                         f'COPY public."{table}" FROM STDIN (FORMAT {fmt})',
                         data)
    assert raised.diag.sqlstate == "22P04"
    assert (raised.diag.message_primary, raised.diag.message_hint) == error
    assert raised.diag.context == f"COPY {table}, line 2"


@pytest.mark.parametrize("fmt,data,rows", [
    ("text", b"1\ta\\\rb\n2\tc\\\nd\n", [(1, "a\rb"), (2, "c\nd")]),
    ("text", b"1\ta\\\rb\r\n2\tc\r\n", [(1, "a\rb"), (2, "c")]),
    ("text", b"1\ta\r2\tb\\\nc\r", [(1, "a"), (2, "b\nc")]),
    ("csv", b'1,"a\rb"\n2,"c\r\nd"\n', [(1, "a\rb"), (2, "c\r\nd")]),
    ("csv", b'1,a\r2,"b\nc"\r', [(1, "a"), (2, "b\nc")]),
], ids=["text-lf", "text-crlf", "text-cr", "csv-lf", "csv-cr"])
def test_escaped_and_quoted_line_breaks_are_data(conn: psycopg.Connection,
                                                 table: str, fmt: str,
                                                 data: bytes,
                                                 rows: list[tuple[int, str]]
                                                 ) -> None:
    _create(conn, table, "a INT, b TEXT")
    _copy_in(conn, f'COPY public."{table}" FROM STDIN (FORMAT {fmt})', data)
    with conn.cursor() as cur:
        cur.execute(f'SELECT a, b FROM public."{table}" ORDER BY a')
        assert cur.fetchall() == rows


def _crlf_row_at(offset: int, value_end: int, tail: bytes) -> bytes:
    head = b"%d\t" % offset
    return head + b"x" * (value_end - offset - len(head)) + tail


@pytest.mark.parametrize("chunk", [1, 7, _UNIT_BYTES])
def test_carriage_returns_at_block_boundaries(conn: psycopg.Connection,
                                              table: str, chunk: int) -> None:
    _create(conn, table, "a INT, b TEXT")
    sql = f'COPY public."{table}" FROM STDIN (FORMAT text)'
    first = b"0\ta\r\n"
    split = first + _crlf_row_at(len(first), 63, b"\r\n") + b"2\tb\r\n"
    _copy_in(conn, sql, split, chunk)
    with conn.cursor() as cur:
        cur.execute(f'SELECT count(*), max(length(b)) FROM public."{table}"')
        assert cur.fetchone() == (3, 63 - len(first) - 2)
    for data in (first + _crlf_row_at(len(first), 63, b"\ry\r\n"),
                 first + _crlf_row_at(len(first), 63, b"\r"),
                 first + _crlf_row_at(len(first), 63, b"z\n")):
        raised = _copy_error(conn, sql, data, chunk)
        assert raised.diag.context == f"COPY {table}, line 2"
        expected = _LF_TEXT if data.endswith(b"z\n") else _CR_TEXT
        assert (raised.diag.message_primary, raised.diag.message_hint) == expected


@pytest.mark.parametrize("fmt", ["text", "csv"])
def test_line_ending_error_in_a_later_file_range(conn: psycopg.Connection,
                                                 table: str, fmt: str,
                                                 shared_path: Path) -> None:
    _create(conn, table, "a INT, b TEXT")
    rows = 1200000
    sep = b"\t" if fmt == "text" else b","

    def good(start: int, count: int) -> bytes:
        return b"".join(b"%d%sv%d\n" % (i, sep, i)
                        for i in range(start, start + count))

    path = shared_path / f"late_crlf.{fmt}"
    path.write_bytes(good(0, rows) + b"%d%sw\r\n" % (rows, sep) +
                     good(rows + 1, 400000) + b"%d%sw\r\n" % (rows + 400001, sep))
    assert path.stat().st_size > 2 * (8 << 20)
    with pytest.raises(psycopg.Error) as info, conn.cursor() as cur:
        cur.execute(f"COPY public.\"{table}\" FROM '{path}' (FORMAT {fmt})")
    expected = _CR_TEXT if fmt == "text" else _CR_CSV
    assert (info.value.diag.message_primary, info.value.diag.message_hint) == expected
    assert info.value.diag.context == f"COPY {table}, line {rows + 1}"


def test_on_error_notices(conn: psycopg.Connection, table: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    data = (_good_rows(100000) + b"x,y\n" + _good_rows(250000, 100000) +
            b"z,w\n")
    sql = f'COPY public."{table}" FROM STDIN (FORMAT csv, ON_ERROR ignore'
    conn.notices.clear()
    _copy_in(conn, sql + ")", data)
    assert conn.notices == ["2 rows were skipped due to data type incompatibility"]
    conn.notices.clear()
    _copy_in(conn, sql + ", LOG_VERBOSITY verbose)", data)
    assert conn.notices == [
        'skipping row due to data type incompatibility at line 100001 for column "a": "x"',
        'skipping row due to data type incompatibility at line 350002 for column "a": "z"',
        "2 rows were skipped due to data type incompatibility",
    ]
    conn.notices.clear()
    _copy_in(conn, sql + ", LOG_VERBOSITY silent)", data)
    assert conn.notices == []
    conn.notices.clear()
    _copy_in(conn, sql + ")", b"1,a\nbad,b\n")
    assert conn.notices == ["1 row was skipped due to data type incompatibility"]
    with conn.cursor() as cur:
        cur.execute(f'SELECT count(*) FROM public."{table}"')
        assert cur.fetchone()[0] == 3 * 350000 + 1


def test_header_match_names_line_one(conn: psycopg.Connection,
                                     table: str) -> None:
    _create(conn, table, "a INT, b TEXT")
    error = _copy_error(conn,
                        f'COPY public."{table}" FROM STDIN (FORMAT csv, HEADER MATCH)',
                        b"a,c\n1,x\n")
    assert error.diag.message_primary == (
        'column name mismatch in header line field 2: got "c", expected "b"')
    assert error.diag.context == f'COPY {table}, line 1: "a,c"'


@pytest.mark.parametrize("at, corrupt, message, column", [
    pytest.param(18, b"\xff", "invalid byte sequence for encoding \"UTF8\": 0xff",
                 ", column body", id="decode"),
    pytest.param(14, b"\xff\xff\xff\xfe", "invalid field size", "",
                 id="framing"),
])
def test_read_binary_index_lookup_names_the_byte_offset(
        conn: psycopg.Connection, table: str, shared_path: Path, at: int,
        corrupt: bytes, message: str, column: str) -> None:
    header = b"PGCOPY\n\xff\r\n\x00" + b"\x00" * 8
    rows = [b"\x00\x02\x00\x00\x00\x08" + i.to_bytes(8, "big") +
            b"\x00\x00\x00\x0bpudge row %d" % i for i in range(10)]
    offset = len(header) + sum(len(row) for row in rows[:8])
    data = header + b"".join(rows) + b"\xff\xff"
    path = shared_path / "lookup.bin"
    path.write_bytes(data)
    source = f"read_binary '{path}'"
    with conn.cursor() as cur:
        cur.execute(f'CREATE TEXT SEARCH DICTIONARY "{table}_en" AS '
                    "split_text() | normalize_tokens('en_US.UTF-8', accent := false) "
                    "WITH (frequency, position)")
        try:
            cur.execute(f'CREATE VIEW public."{table}" AS SELECT * FROM '
                        f"read_binary('{path}', columns := "
                        "{'id': 'BIGINT', 'body': 'TEXT'})")
            cur.execute(f'CREATE INDEX "{table}_idx" ON public."{table}" '
                        f'USING inverted (id, body "{table}_en")')
            start = offset + at
            written = path.stat()
            path.write_bytes(data[:start] + corrupt +
                             data[start + len(corrupt):])
            os.utime(path, ns=(written.st_atime_ns, written.st_mtime_ns))
            with pytest.raises(psycopg.Error) as scan:
                cur.execute(f'SELECT max(body) FROM public."{table}"')
            assert scan.value.diag.message_primary == message
            if column:
                assert scan.value.diag.context == f"{source}, line 9{column}"
            with pytest.raises(psycopg.Error) as lookup:
                cur.execute(f'SELECT max(body) FROM public."{table}_idx" '
                            "WHERE body @@ ts_phrase('pudge') AND id >= 5")
            assert lookup.value.diag.message_primary == message
            assert lookup.value.diag.context == (
                f"{source}, byte offset {offset}{column}")
        finally:
            cur.execute(f'DROP VIEW IF EXISTS public."{table}" CASCADE')
            cur.execute(f'DROP TEXT SEARCH DICTIONARY "{table}_en"')
