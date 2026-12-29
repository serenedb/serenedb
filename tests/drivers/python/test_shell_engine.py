from __future__ import annotations

import csv
import fcntl
import http.server
import io
import json
import os
import platform
import pty
import select
import struct
import subprocess
import termios
import threading
import time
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


def _shell(script: str, *, timeout: float = 30.0) -> subprocess.CompletedProcess:
    return subprocess.run(
        [SERENEDB_BIN, "shell", "-no-agent", ":memory:", "--csv"],
        input=script,
        capture_output=True,
        text=True,
        timeout=timeout,
        env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"},
    )


def _rows(sql: str) -> list[list[str]]:
    result = _shell(sql)
    assert result.returncode == 0, result.stderr
    return list(csv.reader(io.StringIO(result.stdout)))


def _interactive(
    lines: list[str],
    *,
    rows: int = 50,
    env: dict[str, str] | None = None,
    timeout: float = 30.0,
    returncode: int = 0,
) -> str:
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", rows, 200, 0, 0))
    process = subprocess.Popen(
        [SERENEDB_BIN, "shell", "-dark-mode", ":memory:"],
        stdin=slave,
        stdout=slave,
        stderr=slave,
        env={**os.environ, "TERM": "xterm", "PAGER": "cat", **(env or {})},
        close_fds=True,
    )
    os.close(slave)
    for line in [*lines, ".quit"]:
        os.write(master, (line + "\r").encode())
    output = bytearray()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ready, _, _ = select.select([master], [], [], 0.5)
        if ready:
            try:
                chunk = os.read(master, 65536)
            except OSError:
                break
            if not chunk:
                break
            output += chunk
        elif process.poll() is not None:
            break
    os.close(master)
    assert process.wait(timeout=timeout) == returncode, output.decode(errors="replace")
    return output.decode(errors="replace")


def test_integer_division_truncates() -> None:
    assert _rows("SELECT 7 / 2 AS q;") == [["q"], ["3"]]


def test_unquoted_identifiers_fold_to_lower_case() -> None:
    assert _rows('SELECT 1 AS Mixed, 2 AS "Quoted";')[0] == ["mixed", "Quoted"]


def test_copy_to_csv_writes_no_header_unless_asked(tmp_path: Path) -> None:
    plain = tmp_path / "plain.csv"
    header = tmp_path / "header.csv"
    _rows(
        f"COPY (SELECT 1 AS a) TO '{plain}' (FORMAT csv);\n"
        f"COPY (SELECT 1 AS a) TO '{header}' (FORMAT csv, HEADER);\n"
    )
    assert plain.read_text().splitlines() == ["1"]
    assert header.read_text().splitlines() == ["a", "1"]


def test_one_thread_reads_parquet(tmp_path: Path) -> None:
    path = tmp_path / "rows.parquet"
    assert _rows(
        f"COPY (SELECT i FROM range(10000) t(i)) TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE 2048);\n"
        "SET GLOBAL threads = 1;\n"
        f"SELECT count(*) AS n, sum(i) AS s FROM read_parquet('{path}');\n"
    ) == [["n", "s"], ["10000", "49995000"]]


def test_one_thread_finishes_the_background_work() -> None:
    assert _rows(
        "SET GLOBAL threads = 1;\n"
        "CREATE TABLE t AS SELECT 1 AS i;\n"
        "SELECT count(*) AS n FROM t;\n") == [["n"], ["1"]]


def test_the_log_metrics_are_zero_without_a_log() -> None:
    assert _rows(
        "SELECT metric, value FROM sdb_metrics\n"
        "WHERE metric IN ('files_since_snapshot_bytes', 'catalog_wal_since_snapshot_bytes',\n"
        "                 'catalog_snapshot_bytes')\n"
        "ORDER BY metric;\n") == [["metric", "value"],
                                  ["catalog_snapshot_bytes", "0"],
                                  ["catalog_wal_since_snapshot_bytes", "0"],
                                  ["files_since_snapshot_bytes", "0"]]


@pytest.mark.skipif(platform.system() != "Linux",
                    reason="the allowed CPUs are read on Linux only")
@pytest.mark.parametrize("slurm, threads", [(None, "2"), ("1", "1"), ("9999", "2")])
def test_threads_follow_the_cpus_the_shell_may_use(
        monkeypatch: pytest.MonkeyPatch, slurm: str | None, threads: str) -> None:
    allowed = os.sched_getaffinity(0)
    if len(allowed) < 3:
        pytest.skip("needs three CPUs")
    if slurm is not None:
        monkeypatch.setenv("SLURM_CPUS_ON_NODE", slurm)
    os.sched_setaffinity(0, set(sorted(allowed)[:2]))
    try:
        assert _rows(
            "SELECT current_setting('threads') AS n;\n"
            "SET GLOBAL threads = 7;\n"
            "RESET GLOBAL threads;\n"
            "SELECT current_setting('threads') AS n;\n"
        ) == [["n"], [threads], ["n"], [threads]]
    finally:
        os.sched_setaffinity(0, allowed)


@pytest.mark.skipif(platform.system() != "Linux",
                    reason="the allowed CPUs are read on Linux only")
@pytest.mark.parametrize("limit", ["slurm", "affinity"])
def test_a_shell_with_one_thread_exits(monkeypatch: pytest.MonkeyPatch, limit: str) -> None:
    allowed = os.sched_getaffinity(0)
    if limit == "slurm":
        monkeypatch.setenv("SLURM_CPUS_ON_NODE", "1")
    else:
        os.sched_setaffinity(0, {min(allowed)})
    try:
        assert _rows("SELECT current_setting('threads') AS n;") == [["n"], ["1"]]
    finally:
        os.sched_setaffinity(0, allowed)


def test_show_prints_a_setting() -> None:
    assert _rows("SHOW integer_division;")[1:] == [["on"]]


def test_errors_as_json() -> None:
    result = _shell("SET errors_as_json = true;\nSELECT * FROM missing;\nSELEC 1;\n")
    missing, syntax = map(json.loads, result.stderr.splitlines())
    assert missing["exception_message"] == 'relation "missing" does not exist'
    assert missing["sqlstate"] == "42P01"
    assert "syntax error" in syntax["exception_message"]


def test_explain_prints_the_plan() -> None:
    result = _shell("EXPLAIN SELECT 1;")
    assert result.returncode == 0, result.stderr
    assert "DUMMY_SCAN" in result.stdout, result.stdout


def test_explain_in_a_terminal_prints_the_plan_and_one_analyze_hint() -> None:
    output = _interactive(["EXPLAIN SELECT 1;", "EXPLAIN ANALYZE SELECT 1;"])
    assert output.count("DUMMY_SCAN") >= 2, output
    assert output.count("open the query profile in a browser") + output.count(
        ".web to open it in a browser") == 1, output


def test_the_prompt_names_the_schema_the_search_path_resolves_to() -> None:
    output = _interactive(
        ["CREATE DATABASE shop;", "USE shop;", "CREATE SCHEMA s;", "SET search_path = s;", "SELECT 1;"])
    assert "pg_temp" in output, output
    assert "shop.public" in output, output
    assert "shop.s" in output, output
    assert "$user" not in output, output


@pytest.mark.parametrize("shape", ["server", "cli"])
def test_explain_analyze_for_a_browser_prints_no_hint(tmp_path: Path, shape: str) -> None:
    opener = tmp_path / "bin" / "xdg-open"
    opener.parent.mkdir()
    opener.write_text("#!/bin/sh\nexit 0\n")
    opener.chmod(0o755)
    output = _interactive(
        [
            f"SET explain_output_format = '{shape}';",
            "EXPLAIN ANALYZE (FORMAT WEB) SELECT 1;",
        ],
        env={"PATH": f"{opener.parent}:{os.environ['PATH']}", "TMP": str(tmp_path)},
    )
    assert "Opening query profile in browser" in output, output
    assert "in a browser" not in output, output
    assert list(tmp_path.glob("*.html")), output


def test_explain_analyze_into_a_file_writes_no_hint(tmp_path: Path) -> None:
    plan = tmp_path / "plan.txt"
    output = _interactive([f".output {plan}", "EXPLAIN ANALYZE SELECT 1;", ".output"])
    assert "DUMMY_SCAN" in plan.read_text(), output
    assert "in a browser" not in plan.read_text() + output, output


def test_safe_mode_disables_a_configured_pager() -> None:
    output = _interactive(
        [".pager on", ".safe_mode", "SELECT 724 * 3;"],
        env={"SDB_PAGER": "awk '{print \"paged:\", $0}'"},
    )
    assert "paged:" not in output, output
    assert "2172" in output, output


def test_safe_mode_starts_no_editor(tmp_path: Path) -> None:
    marker = tmp_path / "editor-ran"
    output = _interactive(
        [".safe_mode", "SELECT 1;", ".edit", "\\e"],
        env={"SDB_EDITOR": f"touch {marker}"},
        returncode=1,
    )
    assert not marker.exists(), output
    assert ".edit cannot be used in -safe mode" in output, output
    assert "\\e cannot be used in -safe mode" in output, output


@pytest.mark.parametrize("highlight", ["on", "off"])
@pytest.mark.parametrize("shape", ["server", "cli"])
def test_only_a_plan_taller_than_the_terminal_goes_through_the_pager(
    shape: str, highlight: str
) -> None:
    lines = [
        f".highlight {highlight}",
        f"SET explain_output_format = '{shape}';",
        "EXPLAIN SELECT 1;",
    ]
    pager = {"PAGER": "sed s/^/paged:/"}
    assert "paged:" in _interactive(lines, rows=6, env=pager)
    assert "paged:" not in _interactive(lines, rows=7, env=pager)


def test_a_view_keeps_its_table() -> None:
    result = _shell(
        "CREATE TABLE t (i INTEGER);\n"
        "CREATE VIEW v AS SELECT i FROM t;\n"
        "DROP TABLE t;\n"
        "SELECT count(*) AS views FROM sdb_views() WHERE view_name = 'v';\n"
    )
    assert "depend" in result.stderr, result.stderr
    assert list(csv.reader(io.StringIO(result.stdout))) == [["views"], ["1"]]


def test_iceberg_reads_current_metadata() -> None:
    assert _rows(
        "SELECT current_setting('iceberg_use_metadata_log') AS metadata_log;"
    ) == [["metadata_log"], ["off"]]


def test_serenedb_functions_and_types() -> None:
    assert _rows(
        "SELECT to_char(TIMESTAMP '2024-01-02 03:04:05', 'YYYY-MM-DD HH24:MI') AS formatted,"
        " '12.5'::money AS amount;"
    ) == [["formatted", "amount"], ["2024-01-02 03:04", "$12.50"]]


def test_floats_and_bytea_follow_their_settings() -> None:
    assert _rows(
        "SELECT 0.1::DOUBLE + 0.2::DOUBLE AS f, '\\x0102'::BYTEA AS b;\n"
        "SET extra_float_digits = 0;\n"
        "SET bytea_output = 'escape';\n"
        "SELECT 0.1::DOUBLE + 0.2::DOUBLE AS f, '\\x0102'::BYTEA AS b;\n"
    ) == [
        ["f", "b"],
        ["0.30000000000000004", "\\x0102"],
        ["f", "b"],
        ["0.3", "\\001\\002"],
    ]


def test_xml_follows_xmloption() -> None:
    result = _shell("SET xmloption = document;\nSELECT 'a<b/>'::xml AS x;\n")
    assert "invalid XML document" in result.stderr, result.stderr


class _Provider(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        body = json.dumps({
            "choices": [{
                "message": {"role": "assistant", "content": "done"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        pass


def test_ai_functions_call_the_provider() -> None:
    provider = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Provider)
    threading.Thread(target=provider.serve_forever, daemon=True).start()
    try:
        rows = _rows(
            "CREATE SECRET chat (TYPE openai, base_url"
            f" 'http://127.0.0.1:{provider.server_address[1]}', model 'm');\n"
            "SELECT ai_generate('hi', secret_name := 'chat') AS answer;\n"
        )
    finally:
        provider.shutdown()
    assert rows[-2:] == [["answer"], ["done"]]


def test_a_job_runs_in_the_database_it_was_created_from() -> None:
    noted = "SELECT count(*) AS noted, max(ran_in) AS ran_in FROM second.public.notes;\n"
    rows = _rows(
        "CREATE DATABASE first;\n"
        "CREATE DATABASE second;\n"
        "CREATE DATABASE third;\n"
        "USE third;\n"
        "CREATE TABLE second.public.notes (ran_in TEXT);\n"
        "CREATE JOB second.public.note EVERY INTERVAL '1 day' SUSPENDED AS"
        " INSERT INTO second.public.notes SELECT current_database();\n"
        "CREATE JOB second.public.drop_it EVERY INTERVAL '1 day' SUSPENDED AS DROP DATABASE first;\n"
        "USE second;\n"
        "EXECUTE JOB note;\n"
        + noted
        + "EXECUTE JOB drop_it;\n"
        "EXECUTE JOB note;\n"
        + noted
        + "SELECT count(*) AS n FROM sdb_databases() WHERE database_name IN ('first', 'second', 'third');\n")
    assert [row for name, row in zip(rows, rows[1:]) if name == ["noted", "ran_in"]] == [["1", "third"], ["2", "third"]]
    assert rows[-1] == ["2"]


def test_a_database_named_like_a_schema_leaves_the_schema_reachable() -> None:
    assert _rows(
        "CREATE DATABASE pg_catalog; CREATE DATABASE information_schema; CREATE DATABASE public;\n"
        "USE public;\n"
        "CREATE TABLE public.t (a INT);\n"
        "SELECT (SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 't') AS cat,"
        " (SELECT count(*) FROM information_schema.tables WHERE table_name = 't') AS inf,"
        " (SELECT count(*) FROM public.t) AS own;\n") == [["cat", "inf", "own"], ["1", "1", "0"]]
