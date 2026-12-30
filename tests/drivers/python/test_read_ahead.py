"""A scan that reads files ahead under a LIMIT reads another file in place of each missing one."""

from __future__ import annotations

import concurrent.futures
import threading
import time

import psycopg
import pytest
from fake_store import FakeStore, Handler  # type: ignore[import-untyped]

pytestmark = pytest.mark.faults

_BEFORE_FAULT = "pause_before_replacing_empty_file"
_AFTER_FAULT = "pause_after_replacing_empty_file"
_EXHAUSTED_FAULT = "pause_read_ahead_exhausted"


def _wait_parked(conn: psycopg.Connection, point: str) -> None:
    deadline = time.monotonic() + 30
    while True:
        try:
            conn.execute(f"SET GLOBAL sdb_faults = '-{point}:parked'")
            return
        except psycopg.Error:
            assert time.monotonic() < deadline, f"nothing parked at {point}"
            time.sleep(0.05)


def test_a_missing_file_is_replaced_while_another_thread_runs_out_of_files(own_server) -> None:
    replacement_asked = threading.Event()

    class Files(Handler):
        def do_HEAD(self) -> None:
            if self.path == "/second.txt":
                replacement_asked.set()
            self.send_response(404 if self.path == "/missing.txt" else 200)
            self.send_header("Content-Length", "0")
            self.end_headers()

    with (FakeStore(Files) as store,
          psycopg.connect(own_server.dsn(), autocommit=True) as admin,
          psycopg.connect(own_server.dsn(), autocommit=True) as session,
          concurrent.futures.ThreadPoolExecutor(1) as pool):
        address = f"http://127.0.0.1:{store.server.server_port}"
        files = [f"{address}/{name}.txt" for name in ("first", "missing", "second")]
        for point in (_BEFORE_FAULT, _EXHAUSTED_FAULT, _AFTER_FAULT):
            admin.execute(f"SET GLOBAL sdb_faults = '{point}'")
        try:
            query = pool.submit(lambda: session.execute(
                "SELECT filename FROM read_text(%s::TEXT[]) LIMIT 2", (files,)).fetchall())
            _wait_parked(admin, _BEFORE_FAULT)
            _wait_parked(admin, _EXHAUSTED_FAULT)
            admin.execute(f"SET GLOBAL sdb_faults = '{_BEFORE_FAULT}:release'")
            _wait_parked(admin, _AFTER_FAULT)
            admin.execute(f"SET GLOBAL sdb_faults = '{_EXHAUSTED_FAULT}:release'")
            assert replacement_asked.wait(30), "the thread that ran out of files gave up"
            admin.execute(f"SET GLOBAL sdb_faults = '{_AFTER_FAULT}:release'")
            rows = query.result(60)
        finally:
            admin.execute("RESET GLOBAL sdb_faults")
        assert sorted(row[0] for row in rows) == [files[0], files[2]]
