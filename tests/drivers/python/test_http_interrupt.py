from __future__ import annotations

import threading
import time

import psycopg
import pytest
from fake_s3 import FakeS3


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
