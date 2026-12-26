from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3
from serened import SLOWDOWN

SERENEDB_BIN = os.environ.get(
    "SDB_DRV_SERENEDB_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serenedb"),
)
STOPS = {
    "cancel": "canceling statement due to user request",
    "limit": "canceling statement due to statement timeout",
}


@pytest.mark.parametrize("read", ["direct", "cached", "pieces"])
def test_a_cancelled_query_stops_waiting_for_a_stalled_read(own_server, tmp_path,
                                                             read: str) -> None:
    rows = 2_000_000
    with FakeS3() as fake:
        held_at: list[float] = []
        try:
            with psycopg.connect(own_server.dsn(), autocommit=True) as conn:
                conn.execute(
                    "CREATE SECRET stalled (TYPE s3, KEY_ID 'key', "
                    f"SECRET 'secret', ENDPOINT '{fake.endpoint}', "
                    "URL_STYLE 'path', USE_SSL false)")
                conn.execute("SET http_timeout = 60")
                if read == "pieces":
                    local = tmp_path / "data.parquet"
                    conn.execute(
                        "COPY (SELECT hash(i) AS x FROM range(2000000) t(i)) "
                        f"TO '{local}' (FORMAT parquet)")
                    expected = conn.execute(f"SELECT sum(x) FROM '{local}'").fetchone()
                    fake.replace("bucket", "data.parquet", local.read_bytes())
                    conn.execute("SET GLOBAL external_file_cache_remote_max_block_size = 262144")
                    name = "data.parquet"
                    query = "SELECT sum(x) FROM 's3://bucket/data.parquet'"
                else:
                    fake.replace("bucket", "data.csv", b"a\n" + b"1\n" * rows)
                    expected = (rows,)
                    name = "data.csv"
                    query = "SELECT count(*) FROM read_csv('s3://bucket/data.csv')"
                if read == "direct":
                    assert conn.execute(query).fetchone() == expected
                    conn.execute("SET GLOBAL enable_external_file_cache = false")

                def cancel() -> None:
                    if fake.read_held.wait(30):
                        held_at.append(time.monotonic())
                        conn.cancel()

                fake.hold_read(name, 64 * 1024, every=read == "pieces")
                canceller = threading.Thread(target=cancel)
                canceller.start()
                with pytest.raises(psycopg.errors.QueryCanceled):
                    conn.execute(query).fetchall()
                returned = time.monotonic()
                canceller.join()
                assert held_at
                assert fake.read_held.is_set()
                assert returned - held_at[0] < 5
                fake.read_resumed.set()
                assert conn.execute(query).fetchone() == expected
        finally:
            fake.read_resumed.set()


def test_a_cancel_ends_the_stalled_read_of_a_query_whose_other_thread_failed(own_server) -> None:
    with (FakeS3() as fake,
          psycopg.connect(own_server.dsn(), autocommit=True) as conn,
          psycopg.connect(own_server.dsn(), autocommit=True) as watcher):
        conn.execute(
            "CREATE SECRET stalled (TYPE s3, KEY_ID 'key', SECRET 'secret', "
            f"ENDPOINT '{fake.endpoint}', URL_STYLE 'path', USE_SSL false)")
        conn.execute("CREATE SEQUENCE failing")
        fake.replace("bucket", "data.txt", b"x" * (1 << 20))
        fake.hold_read("data.txt", 64 * 1024)
        failed = "SELECT pg_sequence_last_value('failing')"

        def cancel() -> None:
            if fake.read_held.wait(30):
                while watcher.execute(failed).fetchone()[0] is None:
                    time.sleep(0.05)
                time.sleep(0.5)
                conn.cancel()

        canceller = threading.Thread(target=cancel)
        canceller.start()
        try:
            with pytest.raises((psycopg.errors.InvalidTextRepresentation,
                                psycopg.errors.QueryCanceled)):
                conn.execute(
                    "SELECT count(a), max(a) FROM ("
                    "SELECT content AS a FROM read_text('s3://bucket/data.txt') UNION ALL "
                    "SELECT CAST(CAST(nextval('failing') || 'x' AS INTEGER) AS VARCHAR) "
                    "FROM range(1))")
            assert fake.read_held.is_set()
        finally:
            fake.read_resumed.set()
            canceller.join()


def test_a_cancelled_query_stops_waiting_out_a_slowdown(own_server) -> None:
    with FakeS3() as fake:
        with psycopg.connect(own_server.dsn(), autocommit=True) as conn:
            conn.execute(
                "CREATE SECRET throttled (TYPE s3, KEY_ID 'key', "
                f"SECRET 'secret', ENDPOINT '{fake.endpoint}', "
                "URL_STYLE 'path', USE_SSL false)")
            conn.execute("SET http_retry_wait_ms = 30000")
            fake.throttle_kind = "COMPLETE_UPLOAD"
            fake.throttle = 100
            throttled_at: list[float] = []

            def cancel() -> None:
                if fake.throttled.wait(30):
                    throttled_at.append(time.monotonic())
                    conn.cancel()

            canceller = threading.Thread(target=cancel)
            canceller.start()
            with pytest.raises(psycopg.errors.QueryCanceled):
                conn.execute(
                    "COPY (SELECT repeat('x', 1000) AS v FROM range(20000)) "
                    "TO 's3://bucket/slow.csv' (FORMAT csv)")
            returned = time.monotonic()
            canceller.join()
            assert throttled_at
            assert returned - throttled_at[0] < 2
            assert fake.requests["ABORT_UPLOAD"] == 1, dict(fake.requests)
            assert not fake.uploads


def _shared_parquet(conn, fake: FakeS3, tmp_path: Path) -> tuple:
    conn.execute(
        "CREATE PERSISTENT SECRET shared (TYPE s3, KEY_ID 'key', SECRET 'secret', "
        f"ENDPOINT '{fake.endpoint}', URL_STYLE 'path', USE_SSL false)")
    conn.execute("SET GLOBAL external_file_cache_remote_max_block_size = 262144")
    local = tmp_path / "data.parquet"
    conn.execute(
        "COPY (SELECT hash(i) AS x FROM range(2000000) t(i)) "
        f"TO '{local}' (FORMAT parquet, ROW_GROUP_SIZE 2000000)")
    fake.replace("bucket", "solo.parquet", local.read_bytes())
    fake.replace("bucket", "shared.parquet", local.read_bytes())
    return conn.execute(f"SELECT sum(x) FROM '{local}'").fetchone()


@pytest.mark.parametrize("stop", STOPS)
def test_a_query_waiting_on_another_querys_read_stops_at_its_cancel(
        own_server, tmp_path, stop: str) -> None:
    with FakeS3() as fake, \
            psycopg.connect(own_server.dsn(), autocommit=True) as loader, \
            psycopg.connect(own_server.dsn(), autocommit=True) as waiter:
        expected = _shared_parquet(loader, fake, tmp_path)
        query = "SELECT sum(x) FROM 's3://bucket/shared.parquet'"
        loaded: list[tuple] = []
        waited: list[float] = []

        def load() -> None:
            loaded.append(loader.execute(query).fetchone())

        def wait() -> None:
            with pytest.raises(psycopg.errors.QueryCanceled, match=STOPS[stop]):
                waiter.execute(query).fetchall()
            waited.append(time.monotonic())

        if stop == "limit":
            waiter.execute(f"SET statement_timeout = '{SLOWDOWN:g}s'")
        fake.hold_read("shared.parquet", 64 * 1024, every=True)
        loading = threading.Thread(target=load)
        waiting = threading.Thread(target=wait)
        try:
            loading.start()
            assert fake.read_held.wait(30)
            waiting.start()
            if stop == "cancel":
                time.sleep(1)
                waiter.cancel()
            waited_from = time.monotonic()
            waiting.join(30)
            assert waited and waited[0] - waited_from < SLOWDOWN + 5
            assert fake.read_held.is_set()
        finally:
            fake.read_resumed.set()
            waiting.join(30)
            loading.join(60)
        assert loaded == [expected]


def test_a_cancelled_reader_leaves_its_fetch_to_a_query_waiting_on_it(
        own_server, tmp_path) -> None:
    with FakeS3() as fake, \
            psycopg.connect(own_server.dsn(), autocommit=True) as loader, \
            psycopg.connect(own_server.dsn(), autocommit=True) as waiter:
        expected = _shared_parquet(loader, fake, tmp_path)
        with fake.lock:
            fake.log = []
        assert loader.execute(
            "SELECT sum(x) FROM 's3://bucket/solo.parquet'").fetchone() == expected
        query = "SELECT sum(x) FROM 's3://bucket/shared.parquet'"
        loaded: list[float] = []
        waited: list[tuple] = []

        def load() -> None:
            with pytest.raises(psycopg.errors.QueryCanceled):
                loader.execute(query).fetchall()
            loaded.append(time.monotonic())

        def wait() -> None:
            waited.append(waiter.execute(query).fetchone())

        fake.hold_read("shared.parquet", 64 * 1024, every=True)
        loading = threading.Thread(target=load)
        waiting = threading.Thread(target=wait)
        try:
            loading.start()
            assert fake.read_held.wait(30)
            waiting.start()
            cancelled_at = time.monotonic()
            loader.cancel()
            loading.join(30)
            assert loaded and loaded[0] - cancelled_at < 5
        finally:
            fake.read_resumed.set()
            loading.join(30)
            waiting.join(60)
        assert waited == [expected]
        with fake.lock:
            reads = [entry["key"] for entry in fake.log or []]
        extra = reads.count("shared.parquet") - reads.count("solo.parquet")
        assert extra <= 2, reads


def test_a_stop_ends_a_stalled_read_and_exits_cleanly(own_server,
                                                      tmp_path) -> None:
    with FakeS3() as fake:
        try:
            with psycopg.connect(own_server.dsn(), autocommit=True) as conn:
                conn.execute(
                    "CREATE SECRET stalled (TYPE s3, KEY_ID 'key', "
                    f"SECRET 'secret', ENDPOINT '{fake.endpoint}', "
                    "URL_STYLE 'path', USE_SSL false)")
                conn.execute("SET http_timeout = 120")
                local = tmp_path / "data.parquet"
                conn.execute(
                    "COPY (SELECT hash(i) AS x FROM range(2000000) t(i)) "
                    f"TO '{local}' (FORMAT parquet, ROW_GROUP_SIZE 2000000)")
                fake.replace("bucket", "data.parquet", local.read_bytes())
                fake.hold_read("data.parquet", 1 << 20, every=True, seconds=60)
                canceller = threading.Thread(
                    target=lambda: fake.read_held.wait(30) and conn.cancel())
                canceller.start()
                with pytest.raises(psycopg.errors.QueryCanceled):
                    conn.execute("SELECT sum(x) FROM 's3://bucket/data.parquet'").fetchall()
                canceller.join()
            assert own_server.graceful_stop() == 0
            assert fake.read_held.is_set()
        finally:
            fake.read_resumed.set()


PIPELINE_READ = "SELECT max(body || id) FROM 's3://bucket/docs_2.parquet'"
BIND_READ = "SELECT * FROM read_csv('s3://bucket/lines.csv')"


def _stalled_documents(conn, fake: FakeS3, tmp_path: Path) -> bytes:
    conn.execute(
        "CREATE SECRET stalled (TYPE s3, KEY_ID 'key', SECRET 'secret', "
        f"ENDPOINT '{fake.endpoint}', URL_STYLE 'path', USE_SSL false)")
    conn.execute("SET GLOBAL enable_external_file_cache = false")
    documents = []
    for rows in (10, 1_000_000):
        local = tmp_path / f"docs_{rows}.parquet"
        conn.execute(
            f"COPY (SELECT i AS id, md5(i::TEXT) AS body FROM range({rows}) t(i)) "
            f"TO '{local}' (FORMAT parquet)")
        documents.append(local.read_bytes())
    fake.replace("bucket", "docs_1.parquet", documents[0])
    fake.replace("bucket", "lines.csv", b"a\n" + b"1\n" * 2_000_000)
    return documents[1]


@pytest.mark.parametrize("stop", STOPS)
@pytest.mark.parametrize("statement, runs", [
    ("EXECUTE JOB reader", "sdb_job_runs()"),
    ("REINDEX INDEX docs_idx", "sdb_reindex_runs()"),
], ids=["job", "reindex"])
def test_a_cancel_ends_the_stalled_read_of_a_session_the_statement_runs(
        own_server, tmp_path, statement: str, runs: str, stop: str) -> None:
    with FakeS3() as fake, \
            psycopg.connect(own_server.dsn(), autocommit=True) as conn:
        added = _stalled_documents(conn, fake, tmp_path)
        conn.execute(
            "CREATE VIEW docs AS "
            "SELECT * FROM read_parquet('s3://bucket/docs_*.parquet')")
        conn.execute("CREATE INDEX docs_idx ON docs USING inverted(id, body)")
        conn.execute(f"CREATE JOB reader EVERY 1 DAY SUSPENDED AS $$ {PIPELINE_READ} $$")
        fake.replace("bucket", "docs_2.parquet", added)
        held_at: list[float] = []

        def cancel() -> None:
            if fake.read_held.wait(30):
                held_at.append(time.monotonic())
                if stop == "cancel":
                    conn.cancel()

        fake.hold_read("docs_2", 64 * 1024, every=True)
        if stop == "limit":
            conn.execute(f"SET statement_timeout = '{SLOWDOWN:g}s'")
        canceller = threading.Thread(target=cancel)
        canceller.start()
        try:
            with pytest.raises(psycopg.errors.QueryCanceled, match=STOPS[stop]):
                conn.execute(statement)
            returned = time.monotonic()
            canceller.join()
            assert fake.read_held.is_set()
            assert returned - held_at[0] < SLOWDOWN + 5
        finally:
            fake.read_resumed.set()
            conn.execute("RESET statement_timeout")
        assert conn.execute(f"SELECT error FROM {runs} WHERE error IS NOT NULL").fetchall() == [
            (STOPS[stop],)]
        assert conn.execute("SELECT count(*) FROM docs_idx").fetchone() == (10,)
        conn.execute(statement)
        conn.execute("REINDEX INDEX docs_idx")
        assert conn.execute("SELECT count(*) FROM docs_idx").fetchone() == (1_000_010,)


def test_a_dropped_job_stops_waiting_for_a_stalled_read(own_server, tmp_path) -> None:
    with FakeS3() as fake, \
            psycopg.connect(own_server.dsn(), autocommit=True) as conn:
        _stalled_documents(conn, fake, tmp_path)
        fake.hold_read("lines", 64 * 1024, every=True)
        try:
            conn.execute(f"CREATE JOB reader EVERY 1 SECOND AS $$ {BIND_READ} $$")
            assert fake.read_held.wait(30)
            dropped_at = time.monotonic()
            conn.execute("DROP JOB reader")
            while not (runs := conn.execute(
                    "SELECT success FROM sdb_job_runs() WHERE job_name = 'reader'"
                    ).fetchall()):
                assert time.monotonic() - dropped_at < 5
                time.sleep(0.05)
            assert runs == [(False,)]
            assert fake.read_held.is_set()
        finally:
            fake.read_resumed.set()


@pytest.mark.parametrize("schedule, body", [
    ("EVERY 1 SECOND", BIND_READ),
    ("EVERY 1 DAY SUSPENDED", PIPELINE_READ),
], ids=["scheduled", "executed"])
def test_a_stop_ends_the_stalled_read_of_a_job(own_server, tmp_path, schedule: str,
                                               body: str) -> None:
    with FakeS3() as fake, \
            psycopg.connect(own_server.dsn(), autocommit=True) as conn, \
            psycopg.connect(own_server.dsn(), autocommit=True) as caller:
        fake.replace("bucket", "docs_2.parquet",
                     _stalled_documents(conn, fake, tmp_path))
        fake.hold_read("lines" if body == BIND_READ else "docs_2", 64 * 1024, every=True)
        conn.execute(f"CREATE JOB reader {schedule} AS $$ {body} $$")

        def execute() -> None:
            with contextlib.suppress(psycopg.Error):
                caller.execute("EXECUTE JOB reader")

        executor = threading.Thread(target=execute)
        try:
            if "SUSPENDED" in schedule:
                executor.start()
            assert fake.read_held.wait(30)
            stopped_at = time.monotonic()
            assert own_server.graceful_stop() == 0
            assert fake.read_held.is_set()
            assert time.monotonic() - stopped_at < 5
        finally:
            fake.read_resumed.set()
            if executor.ident is not None:
                executor.join(30)


def _register_resource(conn, fake: FakeS3, created: str, status: str) -> None:
    fake.replace("bucket", "destroyed.csv", b"a\n1\n")
    conn.execute("SET GLOBAL enable_external_file_cache = false")
    conn.execute("CREATE SEQUENCE teardowns")
    conn.execute(f"CREATE MACRO created(p) AS TABLE SELECT {created}")
    conn.execute(f"CREATE MACRO status(h) AS TABLE SELECT 'ready' AS state, {status}")
    conn.execute(
        "CREATE MACRO destroyed(h) AS TABLE "
        "SELECT nextval('postgres.public.teardowns') AS teardown "
        f"FROM read_csv('http://{fake.endpoint}/bucket/destroyed.csv')")
    conn.execute(
        "CALL register_external_resource_type('held@local', kind := 'catalog', "
        "create_function := 'postgres.public.created', "
        "status_function := 'postgres.public.status', "
        "destroy_function := 'postgres.public.destroyed')")


def _teardowns(conn) -> int | None:
    return conn.execute("SELECT pg_sequence_last_value('teardowns')").fetchone()[0]


@pytest.mark.parametrize("held", ["created", "status"])
def test_a_canceled_create_finishes_the_request_that_destroys_its_resource(
        own_server, held: str) -> None:
    with FakeS3() as fake, \
            psycopg.connect(own_server.dsn(), autocommit=True) as conn, \
            psycopg.connect(own_server.dsn(), autocommit=True) as caller:
        for name in ("created", "status"):
            fake.replace("bucket", f"{name}.csv", b"a\n" + b"1\n" * 2_000_000)
        base = f"http://{fake.endpoint}/bucket"
        _register_resource(
            conn, fake,
            created=f"MAP {{'id': max(a)::TEXT}} AS handle FROM read_csv('{base}/created.csv')",
            status="MAP {'uri': max(a)::TEXT, 'attached_db_type': 'quack'} AS result "
                   f"FROM read_csv('{base}/status.csv')")

        def cancel() -> None:
            if fake.read_held.wait(30):
                conn.execute("SELECT pg_cancel_backend(%s)", (caller.info.backend_pid,))
                if held == "created":
                    fake.read_resumed.set()

        fake.hold_read(held, 64 * 1024, every=True)
        canceller = threading.Thread(target=cancel)
        canceller.start()
        try:
            with pytest.raises(psycopg.errors.QueryCanceled):
                caller.execute("SELECT * FROM create_external_resource('held@local')")
            canceller.join()
            assert fake.read_held.is_set()
        finally:
            fake.read_resumed.set()
        assert _teardowns(conn) == 1


def test_a_canceled_attach_finishes_the_request_that_destroys_its_resource(own_server) -> None:
    with FakeS3() as fake, \
            psycopg.connect(own_server.dsn(), autocommit=True) as conn, \
            psycopg.connect(own_server.dsn(), autocommit=True) as caller:
        _register_resource(
            conn, fake,
            created="MAP {'id': '1'} AS handle",
            status="MAP {'uri': 'warehouse', 'attached_db_type': 'iceberg'} AS result")
        fake.requests.clear()
        fake.latency = 20

        def cancel() -> None:
            deadline = time.monotonic() + 30
            while not fake.requests["GET"] and time.monotonic() < deadline:
                time.sleep(0.05)
            fake.latency = 0
            conn.execute("SELECT pg_cancel_backend(%s)", (caller.info.backend_pid,))

        canceller = threading.Thread(target=cancel)
        canceller.start()
        with pytest.raises(psycopg.errors.QueryCanceled):
            caller.execute("ATTACH TO NEW TEMPORARY EXTERNAL RESOURCE 'held@local' AS held "
                           f"(URI 'http://{fake.endpoint}/catalog', AUTHORIZATION_TYPE 'none')")
        canceller.join()
        assert _teardowns(conn) == 1


@pytest.mark.parametrize("every", [False, True])
def test_ctrl_c_in_the_shell_stops_a_stalled_read(every) -> None:
    with FakeS3() as fake:
        fake.replace("bucket", "data.csv", b"a\n" + b"1\n" * 2_000_000)
        fake.hold_read("data.csv", 64 * 1024, every=every, seconds=60)
        script = (
            "CREATE SECRET stalled (TYPE s3, KEY_ID 'key', SECRET 'secret', "
            f"ENDPOINT '{fake.endpoint}', URL_STYLE 'path', USE_SSL false);\n"
            "SET http_timeout = 120;\n"
            "SET GLOBAL external_file_cache_remote_max_block_size = 262144;\n"
            "SELECT count(*) FROM read_csv('s3://bucket/data.csv');\n")
        shell = subprocess.Popen(
            [SERENEDB_BIN, "shell", "-no-agent", ":memory:", "--csv"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
            env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"})
        try:
            shell.stdin.write(script)
            shell.stdin.close()
            assert fake.read_held.wait(30)
            shell.send_signal(signal.SIGINT)
            shell.wait(timeout=100)
            waited = not fake.read_held.is_set()
        finally:
            fake.read_resumed.set()
            if shell.poll() is None:
                shell.kill()
                shell.wait()
        output = shell.stdout.read() + shell.stderr.read()
        assert not waited, output
        assert "2000000" not in output, output
