"""COPY ... FROM STDIN / TO STDOUT inside `serenedb shell`."""

from __future__ import annotations

import gzip
import os
import subprocess
import threading
import uuid
from pathlib import Path

import pytest


SERENEDB_BIN = os.environ.get(
    "SDB_DRV_SERENEDB_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serenedb"),
)


def _have_binary() -> bool:
    return Path(SERENEDB_BIN).is_file() and os.access(SERENEDB_BIN, os.X_OK)


pytestmark = pytest.mark.skipif(
    not _have_binary(),
    reason=f"serenedb binary not found or not executable: {SERENEDB_BIN}",
)


def _run_shell(script: str, *, extra_args: list[str] | None = None,
             timeout: float = 30.0) -> subprocess.CompletedProcess:
    argv = [SERENEDB_BIN, "shell"]
    if extra_args:
        argv.extend(extra_args)
    return subprocess.run(
        argv,
        input=script,
        capture_output=True,
        text=True,
        timeout=timeout,
        env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"},
    )


def _run_shell_with_data(sql: str, stdin_data: bytes, *,
                        timeout: float = 30.0) -> subprocess.CompletedProcess:
    # SQL via -c, COPY data on stdin -- the only combination that works
    # for COPY FROM STDIN when the shell isn't attached to a terminal.
    return subprocess.run(
        [SERENEDB_BIN, "shell", "-c", sql],
        input=stdin_data,
        capture_output=True,
        timeout=timeout,
        env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"},
    )


def test_sniff_csv_compression_options(tmp_path: Path) -> None:
    path = tmp_path / "input.csv"
    path.write_bytes(gzip.compress(b"id,label\n1,one\n2,two\n"))
    shell = [SERENEDB_BIN, "shell", "-X", "-A", "-t", "-c"]
    query = (f"SELECT UserArguments, Prompt FROM sniff_csv('{path}', "
             "compression='gzip', file_compression='gzip')")
    result = subprocess.run(shell + [query], capture_output=True, text=True, timeout=5)
    assert result.returncode == 0, result.stderr
    arguments, prompt = result.stdout.split("|")
    assert arguments == "compression='gzip', file_compression='gzip'"
    assert arguments in prompt
    conflict = query.replace("file_compression='gzip'", "file_compression='none'")
    result = subprocess.run(shell + [conflict], capture_output=True, text=True, timeout=5)
    assert result.returncode != 0 and "must specify the same codec" in result.stderr


def test_stdin_alias_and_named_file(tmp_path: Path) -> None:
    alias = tmp_path / "input"
    alias.symlink_to("/dev/stdin")
    data = gzip.compress(b"hello")
    shell = [SERENEDB_BIN, "shell", "-X", "-A", "-t", "-c"]
    for path in (alias, "/dev/fd/0"):
        query = f"SELECT octet_length(content) FROM read_blob('{path}')"
        result = subprocess.run(shell + [query], input=data, capture_output=True, timeout=5)
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == b"5"

    named = tmp_path / "data"
    named.write_bytes(data)
    with named.open("rb") as source:
        result = subprocess.run(
            shell + [f"SELECT octet_length(content) FROM read_blob('{named}')"],
            stdin=source, capture_output=True, timeout=5)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(len(data)).encode()


@pytest.mark.parametrize("compressed", [False, True])
def test_arrow_stream_input(tmp_path: Path, compressed: bool) -> None:
    shell = [SERENEDB_BIN, "shell", "-X", "-A", "-t", "-c"]
    path = tmp_path / "input.arrows"
    subprocess.run(shell + [f"COPY (SELECT i, md5(i::text) AS s FROM generate_series(1, 500000) t(i)) "
                            f"TO '{path}' (FORMAT arrows, ROW_GROUP_SIZE 4096)"],
                   check=True, timeout=15)
    data = path.read_bytes()
    if compressed:
        data = gzip.compress(data)
    for query in ("SELECT count(*), sum(i) FROM read_arrow('/dev/stdin')",
                  "SELECT count(*), sum(i) FROM read_single_arrow_file('/dev/stdin')",
                  "CREATE TABLE t(i BIGINT, s TEXT); COPY t FROM STDIN (FORMAT arrows); "
                  "SELECT count(*), sum(i) FROM t"):
        result = subprocess.run(shell + ["SET threads=1; " + query], input=data,
                                capture_output=True, timeout=15)
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip().endswith(b"500000|125000250000")

    redirected = tmp_path / "redirected"
    redirected.write_bytes(data)
    with redirected.open("rb") as source:
        result = subprocess.run(shell + ["SELECT sum(i) FROM read_arrow('/dev/stdin')"],
                                stdin=source, capture_output=True, timeout=15)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == b"125000250000"

    pipe = tmp_path / "input.arrows.gz"
    os.mkfifo(pipe)
    writer = threading.Thread(target=pipe.write_bytes, args=(data,), daemon=True)
    writer.start()
    result = subprocess.run(shell + [f"SELECT sum(i) FROM read_arrow('{pipe}')"],
                            capture_output=True, timeout=15)
    writer.join(timeout=5)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == b"125000250000"


def test_arrow_without_end_marker(tmp_path: Path) -> None:
    shell = [SERENEDB_BIN, "shell", "-X", "-A", "-t", "-c"]
    path = tmp_path / "rows.arrows"
    subprocess.run(shell + [f"COPY (SELECT 42 AS i) TO '{path}' (FORMAT arrows)"],
                   check=True, timeout=10)
    data = path.read_bytes()
    assert data.endswith(b"\xff" * 4 + b"\0" * 4)
    packed = tmp_path / "rows.arrows.gz"
    for cut in (8, 12):
        with packed.open("wb") as out, gzip.GzipFile("x" * 2048, "wb", fileobj=out) as stream:
            stream.write(data[:-cut])
        result = subprocess.run(shell + [f"SELECT i FROM read_arrow('{packed}')"],
                                capture_output=True, timeout=10)
        if cut == 8:
            assert result.stdout.strip() == b"42", result.stderr
        else:
            assert result.returncode != 0 and b"truncated" in result.stderr


@pytest.mark.parametrize("compressed", [False, True])
def test_attach_unsupported_sqlite(tmp_path, compressed):
    data = b"SQLite format 3\0"
    path = tmp_path / ("db.sqlite.gz" if compressed else "db.sqlite")
    path.write_bytes(gzip.compress(data) if compressed else data)
    result = _run_shell(f"ATTACH '{path}' AS unsupported;", extra_args=["--bail"])
    assert 'Unrecognized storage type "sqlite"' in result.stderr


def test_json_directory_with_compressed_files(tmp_path: Path) -> None:
    (tmp_path / "a.json").write_text('{"id":1}')
    (tmp_path / "b.JSON.GZ").write_bytes(gzip.compress(b'{"id":2}'))
    (tmp_path / "ignore.json.bak").write_text('invalid')
    result = _run_shell(f"SELECT sum(id) FROM read_json('{tmp_path}');",
                        extra_args=["-X", "-A", "-t"])
    assert result.stdout.strip() == "3", result.stderr


@pytest.mark.parametrize("mixed, fixed", [(True, True), (True, False), (False, False)])
def test_json_union_with_limited_file_descriptors(tmp_path: Path, mixed, fixed) -> None:
    resource = pytest.importorskip("resource")
    for i in range(120):
        data = f'{{"id":{i}}}\n'.encode()
        if not mixed or i % 2:
            (tmp_path / f"{i}.json.gz").write_bytes(gzip.compress(data))
        else:
            (tmp_path / f"{i}.json").write_bytes(data)

    def limit_files():
        _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        resource.setrlimit(resource.RLIMIT_NOFILE, (64, hard))

    schema = "columns={id:'INT'}, records=true, " if fixed else ""
    result = subprocess.run(
        [SERENEDB_BIN, "shell", "-X", "-A", "-t", "-c",
         f"SET threads=2; SELECT count(*), sum(id) FROM read_json('{tmp_path}/*.json*', "
         f"{schema}union_by_name=true)"],
        preexec_fn=limit_files, capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "120|7140"


def test_shell_copy_from_stdin_csv() -> None:
    """COPY FROM STDIN with CSV data piped on the shell's stdin.

    SQL via -c, raw rows on stdin -- the only combination the duckdb
    shell supports for interactive-style COPY from a pipe.
    """
    r = _run_shell_with_data(
        "CREATE TABLE t(x INT, label VARCHAR); "
        "COPY t FROM STDIN (FORMAT CSV); "
        "SELECT count(*) AS n, sum(x) AS s FROM t;",
        b"1,one\n2,two\n3,three\n",
    )
    assert r.returncode == 0, f"stderr={r.stderr!r} stdout={r.stdout!r}"
    out = r.stdout.decode()
    assert " 3 " in out and " 6 " in out, f"unexpected stdout: {out!r}"


def test_shell_copy_from_stdin_bare_keyword() -> None:
    r = _run_shell_with_data(
        "CREATE TABLE t(x INT); COPY t FROM STDIN; SELECT count(*), sum(x) FROM t;",
        b"100\n200\n",
    )
    assert r.returncode == 0, f"stderr={r.stderr!r} stdout={r.stdout!r}"
    out = r.stdout.decode()
    assert " 2 " in out and " 300 " in out, f"unexpected stdout: {out!r}"


def test_shell_copy_to_stdout() -> None:
    script = (
        'CREATE TABLE t(x INT);\n'
        "INSERT INTO t VALUES (10),(20),(30);\n"
        "COPY (SELECT x FROM t ORDER BY x) TO STDOUT (FORMAT CSV);\n"
    )
    r = _run_shell(script)
    assert r.returncode == 0, f"stderr=\n{r.stderr}\nstdout=\n{r.stdout}"
    for v in ("10", "20", "30"):
        assert v in r.stdout, f"missing {v} in stdout:\n{r.stdout}"


def test_shell_copy_to_gzip_file_with_prefix_and_suffix(tmp_path: Path) -> None:
    rows = tmp_path / "prefixed.csv.gz"
    empty = tmp_path / "empty.csv.gz"
    script = (
        f"COPY (SELECT range AS x FROM range(300000)) TO '{rows}' "
        "(FORMAT csv, HEADER false, PREFIX '[', SUFFIX ']');\n"
        f"COPY (SELECT range AS x FROM range(0)) TO '{empty}' "
        "(FORMAT csv, HEADER false, PREFIX '[', SUFFIX ']');\n"
    )
    r = _run_shell(script)
    assert r.returncode == 0, f"stderr=\n{r.stderr}\nstdout=\n{r.stdout}"
    text = gzip.decompress(rows.read_bytes()).decode()
    assert text.startswith("[") and text.endswith("]")
    assert sorted(int(v) for v in text[1:-1].split("\n")) == list(range(300000))
    assert gzip.decompress(empty.read_bytes()) == b"[]"


def test_shell_copy_to_stdout_bare_keyword() -> None:
    script = (
        'CREATE TABLE t(x INT);\n'
        "INSERT INTO t VALUES (1),(2);\n"
        "COPY t TO STDOUT;\n"
    )
    r = _run_shell(script)
    assert r.returncode == 0, f"stderr=\n{r.stderr}\nstdout=\n{r.stdout}"
    assert "1" in r.stdout and "2" in r.stdout


def test_shell_postgres_scanner_round_trip() -> None:
    # serenedb shell attaches the running pg-wire endpoint via postgres_scanner
    # and exercises CREATE / INSERT (which the scanner emits as COPY ... FROM
    # STDIN) / SELECT end-to-end. Regression: pre-fix this failed with
    # "No files found that match the pattern 'stdin'".
    from spec_loader import conn_kwargs  # type: ignore[import-untyped]
    k = conn_kwargs()
    table = f"shell_pgscan_{uuid.uuid4().hex[:10]}"
    sql = (
        "SET pg_use_text_protocol = true; "
        "SET pg_use_binary_copy = false; "
        f"ATTACH 'host={k['host']} port={k['port']} dbname={k['dbname']} "
        f"user={k['user']}' AS sdb (TYPE postgres); "
        "USE sdb; "
        f"CREATE TABLE public.\"{table}\"(x INT, label VARCHAR); "
        f"INSERT INTO public.\"{table}\" "
        "VALUES (1,'one'),(2,'two'),(3,'three'); "
        f"SELECT count(*), sum(x), string_agg(label, ',' ORDER BY x) "
        f"FROM public.\"{table}\"; "
        f"DROP TABLE public.\"{table}\";"
    )
    r = subprocess.run(
        [SERENEDB_BIN, "shell", "-c", sql],
        capture_output=True, text=True, timeout=30,
        env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"},
    )
    assert r.returncode == 0, f"stderr={r.stderr!r}"
    assert " 3 " in r.stdout, f"row count missing: {r.stdout!r}"
    assert " 6 " in r.stdout, f"sum missing: {r.stdout!r}"
    assert "one,two,three" in r.stdout, \
        f"string_agg missing: {r.stdout!r}"


def test_shell_copy_one_shot_command() -> None:
    out = subprocess.run(
        [SERENEDB_BIN, "shell",
         "-c", "CREATE TABLE t(x INT); INSERT INTO t VALUES (5),(6),(7); "
               "COPY (SELECT x FROM t ORDER BY x) TO STDOUT (FORMAT CSV);"],
        capture_output=True, text=True, timeout=15,
        env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"},
    )
    assert out.returncode == 0, f"copy failed: {out.stderr}"
    lines = [l for l in out.stdout.splitlines() if l.strip()]
    assert "5" in lines and "6" in lines and "7" in lines, \
        f"unexpected stdout:\n{out.stdout}"
