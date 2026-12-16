from __future__ import annotations

import threading
import time

import psycopg
import pytest
from fake_s3 import FakeS3


def test_a_cancelled_query_stops_waiting_for_a_stalled_read(own_server) -> None:
    rows = 2_000_000
    with FakeS3() as fake:
        fake.replace("bucket", "data.csv", b"a\n" + b"1\n" * rows)
        held_at: list[float] = []
        try:
            with psycopg.connect(own_server.dsn(), autocommit=True) as conn:
                conn.execute(
                    "CREATE SECRET stalled (TYPE s3, KEY_ID 'key', "
                    f"SECRET 'secret', ENDPOINT '{fake.endpoint}', "
                    "URL_STYLE 'path', USE_SSL false)")
                conn.execute("SET http_timeout = 60")
                query = "SELECT count(*) FROM read_csv('s3://bucket/data.csv')"
                assert conn.execute(query).fetchone() == (rows,)
                conn.execute("SET GLOBAL enable_external_file_cache = false")

                def cancel() -> None:
                    if fake.read_held.wait(30):
                        held_at.append(time.monotonic())
                        conn.cancel()

                fake.hold_read("data.csv", 1024)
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
                assert conn.execute(query).fetchone() == (rows,)
        finally:
            fake.read_resumed.set()
