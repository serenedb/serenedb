from __future__ import annotations

import os
import signal
import subprocess
import threading
import time
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3

SERENEDB_BIN = os.environ.get(
    "SDB_DRV_SERENEDB_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serenedb"),
)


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


def test_a_query_waiting_on_another_querys_read_stops_at_its_cancel(
        own_server, tmp_path) -> None:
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
            with pytest.raises(psycopg.errors.QueryCanceled):
                waiter.execute(query).fetchall()
            waited.append(time.monotonic())

        fake.hold_read("shared.parquet", 64 * 1024, every=True)
        loading = threading.Thread(target=load)
        waiting = threading.Thread(target=wait)
        try:
            loading.start()
            assert fake.read_held.wait(30)
            waiting.start()
            time.sleep(1)
            cancelled_at = time.monotonic()
            waiter.cancel()
            waiting.join(30)
            assert waited and waited[0] - cancelled_at < 5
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
