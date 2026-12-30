"""A server directory on an object store.

The snapshot and the segments live in the bucket; the WAL and the temporary
files stay on a local disk. `OWNER` in the bucket names the WAL directory that
owns the server until a handover stop removes it, so a server starts from
another WAL directory only after such a stop, and a start without `OWNER`
refuses a WAL directory that holds commits past the snapshot. When the WAL
directory is lost, the server starts from its last snapshot, every row of which
is still readable, whatever replaced the files since. Such a start is refused
when files of that snapshot are missing, unless it is told to go on with the
rows that are left. The WAL and
temporary directories keep an `OWNER` of their own, locked while the server
runs; the copies of evicted segment blocks stay in the temporary directory for
the next start of the same server, and its spill files go at every start. The
server signs its requests with the credentials of the AWS default chain, which
it fetches again before they expire; a failed fetch is tried again 10 seconds
after it ends, and the instance metadata service is asked again after it gave
none. A backup copies its snapshot inside the store, and a copy of the prefix
with its label restores in another prefix.
"""

from __future__ import annotations

import datetime
import http.server
import json
import os
import stat
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
import pytest
from fake_s3 import FakeS3
from serened import reserve_port  # type: ignore[import-untyped]

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


def _environment(fake: FakeS3, extra: dict[str, str]) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("AWS_") and not key.startswith("SDB_S3_")}
    env.update({
        "AWS_REGION": "us-east-1",
        "AWS_EC2_METADATA_DISABLED": "true",
        "SDB_S3_ENDPOINT": fake.endpoint,
        "SDB_S3_USE_SSL": "false",
        "SDB_S3_URL_STYLE": "path",
    })
    env.update(extra)
    return env


class _Server:
    def __init__(self, url: str, node: Path, env: dict[str, str],
                 *args: str, umask: int = -1) -> None:
        self.reserved = reserve_port()
        self.port = self.reserved.getsockname()[1]
        node.mkdir(parents=True, exist_ok=True)
        self.log = node / f"serened-{self.port}.log"
        with self.log.open("w") as out:
            self.proc = subprocess.Popen(
                [SERENED_BIN, url, f"--wal_directory={node / 'wal'}",
                 f"--temp_directory={node / 'temp'}",
                 f"--listen=postgres://127.0.0.1:{self.port}", *args],
                stdout=out, stderr=subprocess.STDOUT, env=env, umask=umask)

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(host="127.0.0.1", port=self.port,
                               user="postgres", dbname="postgres",
                               autocommit=True)

    def wait_ready(self, timeout: float = 60.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                return False
            try:
                self.connect().close()
                return True
            except psycopg.OperationalError:
                time.sleep(0.2)
        return False

    def stop(self) -> int:
        if self.proc.poll() is None:
            self.proc.terminate()
        code = self.proc.wait(timeout=60)
        self.reserved.close()
        return code

    def kill(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=60)
        self.reserved.close()

    def output(self) -> str:
        return self.log.read_text()


def _count(server: _Server) -> int:
    with server.connect() as conn:
        return conn.execute("SELECT count(*) FROM t").fetchone()[0]


def _wal_owner(node: Path) -> tuple[bytes, bytes]:
    owner = (node / "wal" / "OWNER").read_bytes()
    assert len(owner) == 32, owner
    return owner[:16], owner[16:]


def _wait_parked(conn: psycopg.Connection, point: str) -> None:
    deadline = time.monotonic() + 30
    while True:
        try:
            conn.execute(f"SET sdb_faults = '-{point}:parked'")
            return
        except psycopg.Error:
            assert time.monotonic() < deadline, f"nothing parked at {point}"
            time.sleep(0.05)


@pytest.mark.faults
def test_a_server_moves_between_wal_directories_after_a_handover_stop(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"moves-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})

        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            _, first_wal = _wal_owner(tmp_path / "a")
            assert fake.objects[("bucket", f"{prefix}/OWNER")].data == first_wal
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t SELECT i FROM range(1000) r(i)")
                conn.execute("CREATE SEQUENCE s")
                conn.execute("CHECKPOINT")
                conn.execute("INSERT INTO t VALUES (-1)")
                issued = conn.execute("SELECT nextval('s')").fetchone()[0]
                conn.execute("SET sdb_faults = 'handover_at_stop'")
        finally:
            assert first.stop() == 0, first.output()
        assert f"{prefix}/OWNER" not in fake.keys("bucket", prefix)
        assert sorted(p.name for p in (tmp_path / "a" / "wal").iterdir()) == ["OWNER"]

        second = _Server(url, tmp_path / "b", env, "--require_existing")
        try:
            assert second.wait_ready(), second.output()
            assert _count(second) == 1001
            with second.connect() as conn:
                assert conn.execute("SELECT nextval('s')").fetchone()[0] > issued
                conn.execute("INSERT INTO t VALUES (-2)")
        finally:
            second.kill()
        first_server, _ = _wal_owner(tmp_path / "a")
        second_server, second_wal = _wal_owner(tmp_path / "b")
        assert second_server == first_server
        assert fake.objects[("bucket", f"{prefix}/OWNER")].data == second_wal

        refused = _Server(url, tmp_path / "a", env, "--require_existing")
        try:
            assert not refused.wait_ready(timeout=30)
            assert refused.proc.wait(timeout=30) != 0
            assert "belongs to the WAL directory" in refused.output()
        finally:
            refused.kill()

        again = _Server(url, tmp_path / "b", env, "--require_existing")
        try:
            assert again.wait_ready(), again.output()
            assert _count(again) == 1002
        finally:
            assert again.stop() == 0, again.output()


@pytest.mark.faults
def test_an_idle_server_hands_over_without_a_new_snapshot(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"idle-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
                conn.execute("SET sdb_faults = 'handover_at_stop'")
        finally:
            assert first.stop() == 0, first.output()
        snapshot = fake.objects[("bucket", f"{prefix}/snapshot")]

        idle = _Server(url, tmp_path / "b", env, "--require_existing")
        try:
            assert idle.wait_ready(), idle.output()
            with idle.connect() as conn:
                conn.execute("SET sdb_faults = 'handover_at_stop'")
        finally:
            assert idle.stop() == 0, idle.output()
        assert f"{prefix}/OWNER" not in fake.keys("bucket", prefix)
        assert fake.objects[("bucket", f"{prefix}/snapshot")] is snapshot

        third = _Server(url, tmp_path / "c", env, "--require_existing")
        try:
            assert third.wait_ready(), third.output()
            assert _count(third) == 1
        finally:
            assert third.stop() == 0, third.output()


@pytest.mark.faults
def test_a_failed_handover_stop_exits_with_failure_and_keeps_the_owner(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"failed-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})

        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t SELECT i FROM range(1000) r(i)")
                conn.execute("SET sdb_faults = 'handover_at_stop'")
            fake.put_error = "AccessDenied"
        finally:
            code = first.stop()
            fake.put_error = None
        assert code != 0, first.output()
        _, first_wal = _wal_owner(tmp_path / "a")
        assert fake.objects[("bucket", f"{prefix}/OWNER")].data == first_wal

        again = _Server(url, tmp_path / "a", env, "--require_existing")
        try:
            assert again.wait_ready(), again.output()
            assert _count(again) == 1000
        finally:
            assert again.stop() == 0, again.output()


@pytest.mark.faults
@pytest.mark.parametrize("removal_failed_before_the_stop", [False, True])
def test_an_untidy_handover_stop_exits_with_failure_and_keeps_the_owner(
        tmp_path: Path, removal_failed_before_the_stop: bool) -> None:
    with FakeS3() as fake:
        prefix = f"untidy-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})

        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
                conn.execute("VACUUM (FLUSH_ALL)")
                kept = _segments(fake, prefix)
                conn.execute("CREATE TABLE dropped (a INT)")
                conn.execute("INSERT INTO dropped SELECT i FROM range(1000) r(i)")
                conn.execute("VACUUM (FLUSH_ALL)")
                conn.execute("CHECKPOINT")
                fake.delete_error = "AccessDenied"
                conn.execute("DROP TABLE dropped")
                if removal_failed_before_the_stop:
                    conn.execute("CHECKPOINT")
                conn.execute("SET sdb_faults = 'handover_at_stop'")
        finally:
            code = first.stop()
            fake.delete_error = None
        assert code != 0, first.output()
        assert "the stop did not hand the server over" in first.output()
        _, first_wal = _wal_owner(tmp_path / "a")
        assert fake.objects[("bucket", f"{prefix}/OWNER")].data == first_wal

        assert kept < _segments(fake, prefix)

        again = _Server(url, tmp_path / "a", env, "--require_existing")
        try:
            assert again.wait_ready(), again.output()
            assert _count(again) == 1
            _wait_segments(fake, prefix, kept)
        finally:
            assert again.stop() == 0, again.output()


def test_files_a_stop_could_not_remove_go_at_the_next_start(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"refused-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})

        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
                conn.execute("VACUUM (FLUSH_ALL)")
                kept = _segments(fake, prefix)
                conn.execute("CREATE TABLE dropped (a INT)")
                conn.execute("INSERT INTO dropped SELECT i FROM range(1000) r(i)")
                conn.execute("VACUUM (FLUSH_ALL)")
                conn.execute("CHECKPOINT")
                fake.delete_error = "AccessDenied"
                conn.execute("DROP TABLE dropped")
                conn.execute("CHECKPOINT")
        finally:
            code = first.stop()
            fake.delete_error = None
        assert code == 0, first.output()
        assert kept < _segments(fake, prefix)

        again = _Server(url, tmp_path / "a", env)
        try:
            assert again.wait_ready(), again.output()
            assert _count(again) == 1
            _wait_segments(fake, prefix, kept)
        finally:
            assert again.stop() == 0, again.output()


@pytest.mark.faults
def test_a_handover_that_died_removing_files_leaves_none_behind(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"interrupted-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        died = _Server(url, tmp_path / "a", env)
        try:
            assert died.wait_ready(), died.output()
            with died.connect() as conn:
                _store_two_segments(conn)
                stored = _segments(fake, prefix)
                _fail_snapshots(conn)
                conn.execute("VACUUM (COMPACT_TABLE) t")
                compacted = _segments(fake, prefix) - stored
                assert compacted
                conn.execute("SET sdb_faults = 'handover_at_stop'")
            fake.stall("DELETE_BATCH", f"{prefix}/segments/")
            died.proc.terminate()
            assert fake.stalled.wait(30), died.output()
        finally:
            died.kill()
            fake.release.set()
        assert _segments(fake, prefix) == stored | compacted
        _, wal = _wal_owner(tmp_path / "a")
        assert fake.objects[("bucket", f"{prefix}/OWNER")].data == wal

        again = _Server(url, tmp_path / "a", env, "--require_existing")
        try:
            assert again.wait_ready(), again.output()
            assert _rows(again) == (2000, 1999000)
            _wait_segments(fake, prefix, compacted)
            with again.connect() as conn:
                conn.execute("SET sdb_faults = 'handover_at_stop'")
        finally:
            assert again.stop() == 0, again.output()
        assert f"{prefix}/OWNER" not in fake.keys("bucket", prefix)
        assert _segments(fake, prefix) == compacted


def test_a_lost_wal_directory_is_abandoned_by_name(tmp_path: Path) -> None:
    with FakeS3() as fake:
        url = f"s3://bucket/lost-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})

        lost = _Server(url, tmp_path / "a", env)
        try:
            assert lost.wait_ready(), lost.output()
            with lost.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
                conn.execute("CHECKPOINT")
                conn.execute("INSERT INTO t VALUES (2)")
        finally:
            lost.kill()
        lost_id = _wal_owner(tmp_path / "a")[1].hex()

        wrong = _Server(url, tmp_path / "b", env, "--abandon_wal=0123")
        try:
            assert not wrong.wait_ready(timeout=30)
            assert wrong.proc.wait(timeout=30) != 0
            assert f"--abandon_wal={lost_id}" in wrong.output()
        finally:
            wrong.kill()

        taken = _Server(url, tmp_path / "b", env, f"--abandon_wal={lost_id}")
        try:
            assert taken.wait_ready(), taken.output()
            assert _count(taken) == 1
            with taken.connect() as conn:
                conn.execute("INSERT INTO t VALUES (3)")
        finally:
            taken.kill()
        assert fake.objects[("bucket", f"lost-{tmp_path.name}/OWNER")].data == \
            _wal_owner(tmp_path / "b")[1]

        again = _Server(url, tmp_path / "b", env)
        try:
            assert again.wait_ready(), again.output()
            assert _count(again) == 2
        finally:
            assert again.stop() == 0, again.output()


def _segments(fake: FakeS3, prefix: str) -> set[str]:
    return {key for key in fake.keys("bucket", f"{prefix}/segments/")
            if not key.endswith("/")}


def _bytes_of(fake: FakeS3, keys: set[str]) -> int:
    return sum(len(fake.objects[("bucket", key)].data) for key in keys)


def _wait_counted(conn: psycopg.Connection, expected: int) -> None:
    deadline = time.monotonic() + 30
    while True:
        counted = conn.execute(
            "SELECT value FROM sdb_metrics "
            "WHERE metric = 'files_since_snapshot_bytes'").fetchone()[0]
        if counted == expected:
            return
        assert time.monotonic() < deadline, (counted, expected)
        time.sleep(0.05)


def _wait_segments(fake: FakeS3, prefix: str, expected: set[str]) -> None:
    deadline = time.monotonic() + 30
    while _segments(fake, prefix) != expected:
        assert time.monotonic() < deadline, _segments(fake, prefix)
        time.sleep(0.05)


def _insert(conn: psycopg.Connection, first: int) -> None:
    conn.execute("INSERT INTO t SELECT i FROM "
                 f"range({first}, {first + 1000}) r(i)")
    conn.execute("VACUUM (FLUSH_TABLE) t")


def _store_two_segments(conn: psycopg.Connection) -> None:
    """Leaves a snapshot of 2000 rows in two segments as the last one."""
    conn.execute("CREATE TABLE delays_idle_snapshots (a INT) "
                 "WITH (compaction_interval = 3600000)")
    conn.execute("CREATE TABLE t (a INT) WITH (compaction_interval = 0)")
    _insert(conn, 0)
    _insert(conn, 1000)
    conn.execute("CHECKPOINT")
    conn.execute("SET sdb_faults = 'pause_checkpoint'")


def _fail_snapshots(conn: psycopg.Connection) -> None:
    conn.execute("SET sdb_faults = '-pause_checkpoint'")
    conn.execute("SET sdb_faults = 'fail_log_snapshot_write'")


def _wait_only_used(conn: psycopg.Connection, fake: FakeS3,
                    prefix: str) -> set[str]:
    deadline = time.monotonic() + 30
    while True:
        used = conn.execute("SELECT coalesce(sum(value), 0) FROM sdb_metrics "
                            "WHERE metric = 'num_files'").fetchone()[0]
        stored = _segments(fake, prefix)
        if len(stored) == used:
            return stored
        assert time.monotonic() < deadline, (used, stored)
        time.sleep(0.05)


def _lose_after(fake: FakeS3, prefix: str, node: Path, env: dict[str, str],
                replace: str) -> None:
    lost = _Server(f"s3://bucket/{prefix}", node, env)
    try:
        assert lost.wait_ready(), lost.output()
        with lost.connect() as conn:
            _store_two_segments(conn)
            stored = _segments(fake, prefix)
            _insert(conn, 2000)
            later = _segments(fake, prefix) - stored
            assert later
            conn.execute(replace)
            deadline = time.monotonic() + 30
            while later & _segments(fake, prefix):
                assert time.monotonic() < deadline, _segments(fake, prefix)
                time.sleep(0.05)
    finally:
        lost.kill()


def _rows_without_the_wal(url: str, tmp_path: Path,
                          env: dict[str, str]) -> tuple[int, int]:
    lost_id = _wal_owner(tmp_path / "a")[1].hex()
    taken = _Server(url, tmp_path / "b", env, f"--abandon_wal={lost_id}")
    try:
        assert taken.wait_ready(), taken.output()
        return _rows(taken)
    finally:
        taken.kill()


def _rows(server: _Server) -> tuple[int, int]:
    with server.connect() as conn:
        return conn.execute("SELECT count(a), sum(a) FROM t").fetchone()


@pytest.mark.faults
@pytest.mark.parametrize("replace", [
    pytest.param("VACUUM (COMPACT_TABLE) t", id="compact"),
    pytest.param("ALTER TABLE t SET (compaction_interval = 100)", id="merge"),
    pytest.param("ALTER TABLE t ADD COLUMN b INT DEFAULT 1", id="rewrite"),
    pytest.param("DELETE FROM t", id="delete"),
    pytest.param("TRUNCATE t", id="truncate"),
    pytest.param("DROP TABLE t", id="drop"),
])
def test_a_lost_wal_loses_no_row_of_the_snapshot(tmp_path: Path,
                                                 replace: str) -> None:
    with FakeS3() as fake:
        prefix = f"replaced-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        _lose_after(fake, prefix, tmp_path / "a", env, replace)
        assert _rows_without_the_wal(f"s3://bucket/{prefix}", tmp_path,
                                     env) == (2000, 1999000)


@pytest.mark.faults
@pytest.mark.parametrize("point", ["pause_cover_before_collect",
                                   "pause_cover_after_collect"])
def test_a_snapshot_keeps_the_files_a_merge_replaces_while_it_is_taken(
        tmp_path: Path, point: str) -> None:
    with FakeS3() as fake:
        prefix = f"taken-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        lost = _Server(f"s3://bucket/{prefix}", tmp_path / "a", env)
        try:
            assert lost.wait_ready(), lost.output()
            with lost.connect() as conn, lost.connect() as snapshot, \
                    ThreadPoolExecutor(1) as pool:
                conn.execute("CREATE TABLE delays_idle_snapshots (a INT) "
                             "WITH (compaction_interval = 3600000)")
                conn.execute("CREATE TABLE t (a INT) "
                             "WITH (compaction_interval = 0)")
                conn.execute("CHECKPOINT")
                _insert(conn, 0)
                _insert(conn, 1000)
                named = _segments(fake, prefix)
                conn.execute(f"SET sdb_faults = '{point}'")
                taken = pool.submit(snapshot.execute, "CHECKPOINT")
                _wait_parked(conn, point)
                conn.execute("SET sdb_faults = 'pause_checkpoint'")
                conn.execute("DELETE FROM t WHERE a % 10 <> 0")
                conn.execute("VACUUM (COMPACT_TABLE) t")
                assert _segments(fake, prefix) > named
                merged = _bytes_of(fake, _segments(fake, prefix) - named)
                conn.execute(f"SET sdb_faults = '{point}:release'")
                taken.result(timeout=30)
                kept = _bytes_of(fake, named)
                assert merged < kept
                _wait_counted(conn, kept)
                before = _segments(fake, prefix)
                conn.execute(
                    "ALTER TABLE t SET (compaction_floor_segment_bytes = 1)")
                _insert(conn, 2000)
                later = _segments(fake, prefix) - before
                assert later
                inserted = _bytes_of(fake, later)
                _wait_counted(conn, kept + inserted)
                conn.execute("VACUUM (COMPACT_TABLE) t")
                deadline = time.monotonic() + 30
                while later & _segments(fake, prefix):
                    assert time.monotonic() < deadline, _segments(fake, prefix)
                    time.sleep(0.05)
                assert named <= _segments(fake, prefix)
                rewritten = _bytes_of(fake, _segments(fake, prefix) - before)
                assert rewritten > inserted
                _wait_counted(conn, kept + inserted)
        finally:
            lost.kill()
        assert _rows_without_the_wal(f"s3://bucket/{prefix}", tmp_path,
                                     env) == (2000, 1999000)


@pytest.mark.faults
def test_a_wal_lost_after_a_restart_loses_no_row_of_the_snapshot(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"restarted-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        crashed = _Server(url, tmp_path / "a", env)
        try:
            assert crashed.wait_ready(), crashed.output()
            reader = crashed.connect()
            with crashed.connect() as conn:
                _store_two_segments(conn)
                stored = _segments(fake, prefix)
                reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
                reader.execute("SELECT sum(a) FROM t").fetchone()
                conn.execute("VACUUM (COMPACT_TABLE) t")
        finally:
            crashed.kill()
        reader.close()
        assert stored < _segments(fake, prefix)

        again = _Server(url, tmp_path / "a",
                        {**env, "SDB_FAULTS": "pause_checkpoint"})
        try:
            assert again.wait_ready(), again.output()
            assert _rows(again) == (2000, 1999000)
        finally:
            again.kill()
        assert _rows_without_the_wal(url, tmp_path, env) == (2000, 1999000)


@pytest.mark.faults
def test_a_start_after_one_that_died_abandoning_the_wal_loses_no_row(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"died-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        _lose_after(fake, prefix, tmp_path / "a", env,
                    "VACUUM (COMPACT_TABLE) t")
        lost_id = _wal_owner(tmp_path / "a")[1].hex()

        fake.stall("LIST", f"{prefix}/backups/")
        died = _Server(url, tmp_path / "b", env, f"--abandon_wal={lost_id}")
        try:
            assert fake.stalled.wait(30), died.output()
            assert fake.objects[("bucket", f"{prefix}/OWNER")].data == \
                _wal_owner(tmp_path / "b")[1]
        finally:
            died.kill()
            fake.release.set()

        again = _Server(url, tmp_path / "b", env)
        try:
            assert again.wait_ready(), again.output()
            assert _rows(again) == (2000, 1999000)
        finally:
            assert again.stop() == 0, again.output()


def _store_in(fake: FakeS3, prefix: str, place: str, node: Path,
              env: dict[str, str], clean: bool = False) -> str:
    """Stores 2000 rows in two segments, stops the server and names a file of
    the second one."""
    server = _Server(f"s3://bucket/{prefix}", node, env)
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            if place != prefix:
                conn.execute("CREATE TABLESPACE other "
                             f"LOCATION 's3://bucket/{place}'")
                conn.execute("SET default_tablespace = other")
            _store_two_segments(conn)
            conn.execute("SET sdb_faults = '-pause_checkpoint'")
        if clean:
            assert server.stop() == 0, server.output()
    finally:
        server.kill()
    return max(_segments(fake, place))


@pytest.mark.faults
@pytest.mark.parametrize("in_tablespace", [False, True])
def test_a_start_that_abandons_the_wal_refuses_missing_files(
        tmp_path: Path, in_tablespace: bool) -> None:
    with FakeS3() as fake:
        prefix = f"missing-{tmp_path.name}"
        place = f"{prefix}-other" if in_tablespace else prefix
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        gone = _store_in(fake, prefix, place, tmp_path / "a", env)
        data = fake.objects[("bucket", gone)].data
        fake.delete("bucket", gone)
        before = {key: stored.data for key, stored in fake.objects.items()}
        lost_id = _wal_owner(tmp_path / "a")[1].hex()

        refused = _Server(url, tmp_path / "b", env, f"--abandon_wal={lost_id}")
        try:
            assert not refused.wait_ready(), refused.output()
        finally:
            assert refused.stop() != 0, refused.output()
        assert "misses files of 1 of its 2 segments, with 1000 rows; the " \
            f"first missing file is 's3://bucket/{gone}'" in refused.output()
        assert "start with --abandon_missing_files" in refused.output()
        assert {key: stored.data
                for key, stored in fake.objects.items()} == before

        fake.replace("bucket", gone, data)
        fake.objects[("bucket", gone)].etag = '"uploaded-in-parts-2"'
        assert _rows_without_the_wal(url, tmp_path, env) == (2000, 1999000)


@pytest.mark.faults
@pytest.mark.parametrize("in_tablespace", [False, True])
def test_a_start_that_abandons_missing_files_keeps_the_other_rows(
        tmp_path: Path, in_tablespace: bool) -> None:
    with FakeS3() as fake:
        prefix = f"abandoned-{tmp_path.name}"
        place = f"{prefix}-other" if in_tablespace else prefix
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        fake.delete("bucket",
                    _store_in(fake, prefix, place, tmp_path / "a", env))
        lost_id = _wal_owner(tmp_path / "a")[1].hex()

        fake.trace = []
        taken = _Server(url, tmp_path / "b", env, f"--abandon_wal={lost_id}",
                        "--abandon_missing_files")
        try:
            assert taken.wait_ready(), taken.output()
            listed = [entry["key"] for entry in fake.trace
                      if entry["method"] == "LIST"
                      and entry["key"].endswith("segments/")]
            assert sorted(listed) == sorted(
                f"{directory}/segments/" for directory in {prefix, place})
            assert _rows(taken) == (1000, 499500)
        finally:
            taken.kill()
        assert "dropped 1 segment(s) with 1000 rows of t" in taken.output()

        again = _Server(url, tmp_path / "b", env)
        try:
            assert again.wait_ready(), again.output()
            assert _rows(again) == (1000, 499500)
            with again.connect() as conn:
                _insert(conn, 1000)
                conn.execute("VACUUM (COMPACT_TABLE) t")
                conn.execute("CHECKPOINT")
                _wait_only_used(conn, fake, place)
            assert _rows(again) == (2000, 1999000)
        finally:
            assert again.stop() == 0, again.output()


def _in_stored_order(server: _Server) -> list[int]:
    with server.connect() as conn:
        conn.execute("SET SESSION preserve_insertion_order = on")
        return [a for a, in conn.execute("SELECT a FROM t").fetchall()]


@pytest.mark.parametrize("lost", [5000, 0, 3000])
def test_a_start_that_abandons_missing_files_keeps_the_insertion_order(
        tmp_path: Path, lost: int) -> None:
    def rows(*firsts: int) -> list[int]:
        return [a for first in firsts for a in range(first, first + 1000)]

    with FakeS3() as fake:
        prefix = f"ordered-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        died = _Server(url, tmp_path / "a", env)
        try:
            assert died.wait_ready(), died.output()
            with died.connect() as conn:
                conn.execute("SET GLOBAL preserve_insertion_order = on")
                conn.execute(
                    "CREATE TABLE t (a INT) WITH (compaction_interval = 0)")
                gone = ""
                for first in (5000, 0, 3000):
                    stored = _segments(fake, prefix)
                    _insert(conn, first)
                    if first == lost:
                        gone = min(_segments(fake, prefix) - stored)
                conn.execute("CHECKPOINT")
                conn.execute("INSERT INTO t "
                             "SELECT i FROM range(9000, 10000) r(i)")
            assert _in_stored_order(died) == rows(5000, 0, 3000, 9000)
        finally:
            died.kill()
        fake.delete("bucket", gone)

        kept = [first for first in (5000, 0, 3000, 9000) if first != lost]
        for flags, first, then in (
                (["--abandon_missing_files"], 7000, "VACUUM (FLUSH_TABLE) t"),
                ([], 2000, "VACUUM (COMPACT_TABLE) t"),
                ([], 1000, "CHECKPOINT")):
            again = _Server(url, tmp_path / "a", env, *flags)
            try:
                assert again.wait_ready(), again.output()
                assert _in_stored_order(again) == rows(*kept)
                with again.connect() as conn:
                    conn.execute("SET GLOBAL preserve_insertion_order = on")
                    conn.execute("INSERT INTO t SELECT i FROM "
                                 f"range({first}, {first + 1000}) r(i)")
                    conn.execute(then)
                kept.append(first)
                assert _in_stored_order(again) == rows(*kept)
            finally:
                again.kill()

        last = _Server(url, tmp_path / "a", env)
        try:
            assert last.wait_ready(), last.output()
            assert _in_stored_order(last) == rows(*kept)
        finally:
            assert last.stop() == 0, last.output()


@pytest.mark.faults
@pytest.mark.parametrize("clean", [False, True])
def test_a_server_with_missing_files_starts_with_the_other_rows(
        tmp_path: Path, clean: bool) -> None:
    with FakeS3() as fake:
        prefix = f"damaged-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        gone = _store_in(fake, prefix, prefix, tmp_path / "a", env, clean)
        fake.delete("bucket", gone)

        damaged = _Server(url, tmp_path / "a", env)
        try:
            assert damaged.wait_ready(), damaged.output()
            assert _count(damaged) == 2000
            with pytest.raises(psycopg.Error):
                _rows(damaged)
        finally:
            if clean:
                assert damaged.stop() == 0, damaged.output()
            damaged.kill()

        rescued = _Server(url, tmp_path / "a", env, "--abandon_missing_files")
        try:
            assert rescued.wait_ready(), rescued.output()
            assert _rows(rescued) == (1000, 499500)
            with rescued.connect() as conn:
                conn.execute("CHECKPOINT")
                _wait_only_used(conn, fake, prefix)
        finally:
            assert rescued.stop() == 0, rescued.output()


def test_a_local_server_with_missing_files_starts_with_the_other_rows(
        tmp_path: Path) -> None:
    url = str(tmp_path / "server")
    server = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            conn.execute("CREATE TABLE whole AS SELECT i FROM range(10) r(i)")
            conn.execute("VACUUM (FLUSH_TABLE) whole")
            conn.execute("CREATE TABLE t (a INT) WITH (compaction_interval = 0)")
            for first in (0, 1000, 2000):
                _insert(conn, first)
    finally:
        assert server.stop() == 0, server.output()
    renamed, deleted = sorted(
        (tmp_path / "server" / "segments").glob("*.seg"))[-2:]
    renamed.rename(renamed.with_suffix(".old"))
    deleted.unlink()

    rescued = _Server(url, tmp_path / "a", dict(os.environ),
                      "--abandon_missing_files")
    try:
        assert rescued.wait_ready(), rescued.output()
        assert "misses files of 2 of its 3 segments, with 2000 rows; the " \
            f"first missing file is '{renamed}'" in rescued.output()
        assert _rows(rescued) == (1000, 499500)
        with rescued.connect() as conn:
            assert conn.execute("SELECT count(i) FROM whole").fetchone()[0] == 10
        assert "whole" not in rescued.output()
    finally:
        assert rescued.stop() == 0, rescued.output()


def test_a_missing_tablespace_directory_is_not_taken_for_lost_files(
        tmp_path: Path) -> None:
    url = str(tmp_path / "server")
    location = tmp_path / "other"
    location.mkdir()
    server = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            conn.execute(f"CREATE TABLESPACE other LOCATION '{location}'")
            conn.execute("CREATE TABLE t (a INT) TABLESPACE other")
            _insert(conn, 0)
    finally:
        assert server.stop() == 0, server.output()
    segments = location / "segments"
    segments.rename(tmp_path / "unmounted")

    refused = _Server(url, tmp_path / "a", dict(os.environ),
                      "--abandon_missing_files")
    try:
        assert not refused.wait_ready(), refused.output()
    finally:
        assert refused.stop() != 0, refused.output()
    assert f"the directory '{segments}' of t " in refused.output()

    (tmp_path / "unmounted").rename(segments)
    mounted = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert mounted.wait_ready(), mounted.output()
        assert _rows(mounted) == (1000, 499500)
    finally:
        assert mounted.stop() == 0, mounted.output()


def test_an_empty_tablespace_directory_gives_up_its_files(
        tmp_path: Path) -> None:
    url = str(tmp_path / "server")
    location = tmp_path / "other"
    location.mkdir()
    server = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            conn.execute(f"CREATE TABLESPACE other LOCATION '{location}'")
            conn.execute("CREATE TABLE t (a INT) TABLESPACE other")
            _insert(conn, 0)
    finally:
        assert server.stop() == 0, server.output()
    segments = location / "segments"
    segments.rename(tmp_path / "lost")
    segments.mkdir()

    rescued = _Server(url, tmp_path / "a", dict(os.environ),
                      "--abandon_missing_files")
    try:
        assert rescued.wait_ready(), rescued.output()
        assert _rows(rescued) == (0, None)
        with rescued.connect() as conn:
            _insert(conn, 0)
        assert _rows(rescued) == (1000, 499500)
    finally:
        assert rescued.stop() == 0, rescued.output()


def test_a_start_without_the_segments_directory_is_refused(
        tmp_path: Path) -> None:
    url = str(tmp_path / "server")
    server = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            conn.execute("CREATE TABLE t (a INT)")
            _insert(conn, 0)
    finally:
        assert server.stop() == 0, server.output()
    segments = tmp_path / "server" / "segments"
    segments.rename(tmp_path / "moved")

    refused = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert not refused.wait_ready(), refused.output()
    finally:
        assert refused.stop() != 0, refused.output()
    assert f"the directory '{segments}' of t " in refused.output()
    assert not segments.exists()

    (tmp_path / "moved").rename(segments)
    restored = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert restored.wait_ready(), restored.output()
        assert _rows(restored) == (1000, 499500)
    finally:
        assert restored.stop() == 0, restored.output()


def test_a_start_that_abandons_missing_files_does_without_the_segments_directory(
        tmp_path: Path) -> None:
    url = str(tmp_path / "server")
    location = tmp_path / "other"
    location.mkdir()
    server = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            conn.execute(f"CREATE TABLESPACE other LOCATION '{location}'")
            conn.execute("CREATE TABLE placed TABLESPACE other AS "
                         "SELECT i FROM range(10) r(i)")
            conn.execute("VACUUM (FLUSH_TABLE) placed")
            conn.execute("CREATE TABLE t (a INT) WITH (compaction_interval = 0)")
            _insert(conn, 0)
            conn.execute("INSERT INTO t VALUES (5000), (6000)")
    finally:
        assert server.stop() == 0, server.output()
    segments = tmp_path / "server" / "segments"
    first = min(segments.glob("*.seg"))
    segments.rename(tmp_path / "lost")

    rescued = _Server(url, tmp_path / "a", dict(os.environ),
                      "--abandon_missing_files")
    try:
        assert rescued.wait_ready(), rescued.output()
        output = rescued.output()
        assert "with 1000 rows; the first missing file is " \
            f"'{first}'" in output
        assert "placed" not in output
        assert _rows(rescued) == (2, 11000)
        with rescued.connect() as conn:
            assert conn.execute("SELECT count(i) FROM placed").fetchone()[0] == 10
            _insert(conn, 0)
    finally:
        assert rescued.stop() == 0, rescued.output()

    again = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert again.wait_ready(), again.output()
        assert _rows(again) == (1002, 510500)
    finally:
        assert again.stop() == 0, again.output()


def test_a_server_without_files_creates_its_segments_directory(
        tmp_path: Path) -> None:
    url = str(tmp_path / "server")
    server = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert server.wait_ready(), server.output()
        with server.connect() as conn:
            conn.execute("CREATE TABLE t (a INT)")
    finally:
        assert server.stop() == 0, server.output()
    (tmp_path / "server" / "segments").rmdir()

    started = _Server(url, tmp_path / "a", dict(os.environ))
    try:
        assert started.wait_ready(), started.output()
        with started.connect() as conn:
            _insert(conn, 0)
        assert _rows(started) == (1000, 499500)
    finally:
        assert started.stop() == 0, started.output()


def test_an_index_over_a_view_that_lost_files_is_created_again(
        tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_text("id,body\n1,red fox\n2,red hen\n")
    create = "INDEX v_idx ON v USING inverted(id, body)"
    with FakeS3() as fake:
        prefix = f"index-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        server = _Server(url, tmp_path / "a", env)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn:
                conn.execute("CREATE VIEW v AS SELECT id, body "
                             f"FROM read_csv('{source}')")
                conn.execute(f"CREATE {create}")
        finally:
            assert server.stop() == 0, server.output()
        fake.delete("bucket", max(_segments(fake, prefix)))

        rescued = _Server(url, tmp_path / "a", env, "--abandon_missing_files")
        try:
            assert rescued.wait_ready(), rescued.output()
            assert "of v_idx" in rescued.output()
            assert "create the index again" in rescued.output()
            with rescued.connect() as conn:
                count = "SELECT count(*) FROM v_idx"
                assert conn.execute(count).fetchone()[0] == 0
                conn.execute(f"CREATE OR REPLACE {create}")
                assert conn.execute(count).fetchone()[0] == 2
        finally:
            assert rescued.stop() == 0, rescued.output()


def test_a_wal_lost_while_idle_loses_no_row_of_a_bulk_load(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        url = f"s3://bucket/loaded-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        loaded = _Server(url, tmp_path / "a", env)
        try:
            assert loaded.wait_ready(), loaded.output()
            with loaded.connect() as conn:
                conn.execute("CREATE TABLE t (a INT, body TEXT) "
                             "WITH (compaction_interval = 50)")
                conn.execute("INSERT INTO t SELECT i, md5(i::TEXT) "
                             "FROM range(400000) r(i)")
                conn.execute("VACUUM (FLUSH_TABLE) t")
                deadline = time.monotonic() + 20
                while conn.execute(
                        "SELECT value FROM sdb_metrics WHERE metric = "
                        "'catalog_wal_since_snapshot_bytes'").fetchone()[0]:
                    assert time.monotonic() < deadline, \
                        "the idle server wrote no snapshot"
                    time.sleep(0.1)
        finally:
            loaded.kill()
        assert _rows_without_the_wal(url, tmp_path,
                                     env) == (400000, 79999800000)


def test_a_wal_directory_that_lost_its_files_is_refused(tmp_path: Path) -> None:
    with FakeS3() as fake:
        url = f"s3://bucket/gone-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        server = _Server(url, tmp_path / "a", env)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
        finally:
            server.kill()
        for path in (tmp_path / "a" / "wal").iterdir():
            if path.name != "OWNER":
                path.unlink()

        refused = _Server(url, tmp_path / "a", env)
        try:
            assert not refused.wait_ready(timeout=30)
            assert refused.proc.wait(timeout=30) != 0
            assert "which is missing" in refused.output()
        finally:
            refused.kill()


def test_a_wal_directory_of_another_server_is_refused(tmp_path: Path) -> None:
    with FakeS3() as fake:
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        first = _Server(f"s3://bucket/first-{tmp_path.name}", tmp_path / "a",
                        env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
        finally:
            first.kill()
        wal = tmp_path / "a" / "wal"
        before = {p.name: p.read_bytes() for p in wal.iterdir()}

        other = _Server(f"s3://bucket/other-{tmp_path.name}", tmp_path / "a",
                        env)
        try:
            assert not other.wait_ready(timeout=30)
            assert other.proc.wait(timeout=30) != 0
            assert f"the WAL directory '{wal}' belongs to the server " \
                f"{_wal_owner(tmp_path / 'a')[0].hex()}" in other.output()
        finally:
            other.kill()
        assert {p.name: p.read_bytes() for p in wal.iterdir()} == before


def test_a_temporary_directory_keeps_the_copies_of_its_server_only(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        url = f"s3://bucket/temp-{tmp_path.name}"
        temp = tmp_path / "a" / "temp"
        server = _Server(url, tmp_path / "a", env)
        try:
            assert server.wait_ready(), server.output()
            owner = (temp / "OWNER").read_bytes()
            assert owner == _wal_owner(tmp_path / "a")[0]
            busy = _Server(f"s3://bucket/busy-{tmp_path.name}",
                           tmp_path / "b", env, f"--temp_directory={temp}")
            try:
                assert not busy.wait_ready(timeout=30)
                assert busy.proc.wait(timeout=30) != 0
                assert str(temp) in busy.output()
                assert "is in use by another running server" in busy.output()
            finally:
                busy.kill()
        finally:
            assert server.stop() == 0, server.output()
        copy = temp / "external_file_cache" / ("ab" * 16)
        copy.parent.mkdir(exist_ok=True)
        copy.write_bytes(b"\0" * 64)
        spill = temp / f"sdb_temp_{os.getpid()}_0_storage_x.tmp"
        spill.write_bytes(b"spilled")
        (temp / "notes").write_text("mine")

        again = _Server(url, tmp_path / "a", env)
        try:
            assert again.wait_ready(), again.output()
        finally:
            assert again.stop() == 0, again.output()
        assert not spill.exists()
        assert copy.read_bytes() == b"\0" * 64
        assert (temp / "notes").read_text() == "mine"

        spill.write_bytes(b"spilled")
        other = _Server(f"s3://bucket/other-{tmp_path.name}", tmp_path / "c",
                        env, f"--temp_directory={temp}")
        try:
            assert other.wait_ready(), other.output()
            assert not spill.exists()
            assert not copy.parent.exists()
            assert (temp / "notes").read_text() == "mine"
            assert (temp / "OWNER").read_bytes() == _wal_owner(tmp_path / "c")[0]
        finally:
            assert other.stop() == 0, other.output()


def _segment_bytes(fake: FakeS3, prefix: str) -> int:
    """The bytes of segments the logged GETs read."""
    total = 0
    for entry in fake.log or []:
        if not entry["key"].startswith(f"{prefix}/segments/"):
            continue
        ranged = entry["range"]
        if ranged is None:
            total += len(fake.objects[("bucket", entry["key"])].data)
            continue
        first, last = ranged.removeprefix("bytes=").split("-")
        total += int(last) - int(first) + 1
    return total


def _scan(conn: psycopg.Connection) -> int:
    return conn.execute("SELECT sum(length(body)) FROM t "
                        "WHERE body LIKE '% %'").fetchone()[0]


def _evict_a_table(conn: psycopg.Connection) -> int:
    """Creates t and evicts its blocks, which keep copies; what _scan gives."""
    conn.execute("CREATE TABLE t (id INT, body TEXT) "
                 "WITH (compaction_interval = 0)")
    conn.execute(
        "INSERT INTO t SELECT i, concat_ws(' ', md5(i::VARCHAR), "
        "md5((i + 1000000)::VARCHAR)) FROM range(1000000) r(i)")
    conn.execute("CHECKPOINT")
    expected = _scan(conn)
    conn.execute("SET GLOBAL memory_limit = '16MiB'")
    conn.execute("RESET GLOBAL memory_limit")
    return expected


def test_a_restarted_server_reads_evicted_blocks_from_its_temporary_directory(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        prefix = f"copies-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                expected = _evict_a_table(conn)
        finally:
            assert first.stop() == 0, first.output()
        copies = tmp_path / "a" / "temp" / "external_file_cache"
        assert any(copies.iterdir())
        stored = sum(len(fake.objects[("bucket", key)].data)
                     for key in fake.keys("bucket", f"{prefix}/segments/"))

        again = _Server(url, tmp_path / "a", env)
        try:
            assert again.wait_ready(), again.output()
            with again.connect() as conn:
                fake.log = []
                assert _scan(conn) == expected
                fetched = _segment_bytes(fake, prefix)
                fake.log = None
                read_back = conn.execute(
                    "SELECT value FROM sdb_metrics "
                    "WHERE metric = 'external_file_cache_spill_reads'").fetchone()[0]
        finally:
            assert again.stop() == 0, again.output()
        assert read_back > 0
        assert fetched < stored / 2, (fetched, stored)


@pytest.mark.faults
@pytest.mark.parametrize("replace, keeps", [
    pytest.param("VACUUM (COMPACT_TABLE) t", False, id="compact"),
    pytest.param("CREATE INDEX t_a ON t USING inverted (a)", True, id="index"),
    pytest.param("DROP TABLE t", False, id="drop"),
])
def test_a_clean_restart_knows_the_replaced_files_without_listing(
        tmp_path: Path, replace: str, keeps: bool) -> None:
    with FakeS3() as fake:
        prefix = f"known-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                _store_two_segments(conn)
                stored = _segments(fake, prefix)
                _fail_snapshots(conn)
                conn.execute(replace)
        finally:
            assert first.stop() == 0, first.output()
        assert stored <= _segments(fake, prefix)

        fake.trace = []
        again = _Server(url, tmp_path / "a", env)
        try:
            assert again.wait_ready(), again.output()
            trace, fake.trace = fake.trace, None
            assert not [entry for entry in trace if entry["method"] == "LIST"
                        and "/segments" in entry["key"]], trace
            with again.connect() as conn:
                conn.execute("CHECKPOINT")
                used = _wait_only_used(conn, fake, prefix)
            assert not stored <= used
            assert bool(stored & used) == keeps, (stored, used)
        finally:
            assert again.stop() == 0, again.output()


def test_a_lower_temporary_directory_limit_removes_copies(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        server = _Server(f"s3://bucket/limit-{tmp_path.name}", tmp_path / "a",
                         env)
        copies = tmp_path / "a" / "temp" / "external_file_cache"

        def stored() -> int:
            return sum(copy.stat().st_size for copy in copies.iterdir())

        limit = 1 << 20
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn:
                expected = _evict_a_table(conn)
                assert stored() > limit
                conn.execute("SET GLOBAL max_temp_directory_size = '1MiB'")
                assert stored() <= limit
                assert _scan(conn) == expected
        finally:
            assert server.stop() == 0, server.output()


def test_a_clean_restart_asks_for_no_directory_and_for_each_file_once(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        prefix = f"asked-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (id INT, body TEXT)")
                conn.execute("INSERT INTO t VALUES (1, 'kept')")
                conn.execute("CHECKPOINT")
        finally:
            assert first.stop() == 0, first.output()
        fake.trace = []
        fake.log = []
        again = _Server(url, tmp_path / "a", env)
        try:
            assert again.wait_ready(), again.output()
            trace, fake.trace = fake.trace, None
            read, fake.log = fake.log, None
            assert _count(again) == 1
        finally:
            assert again.stop() == 0, again.output()
    asked = sorted((entry["method"], entry["key"].removeprefix(f"{prefix}/"))
                   for entry in trace)
    assert asked == [("HEAD", "snapshot"), ("LIST", "backups/")], trace
    whole = [entry["key"].removeprefix(f"{prefix}/") for entry in read
             if entry["range"] is None]
    assert sorted(whole) == ["OWNER", "snapshot"], read


def test_a_snapshot_that_needs_its_wal_is_refused_without_the_owner(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"no-owner-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
                conn.execute("CHECKPOINT")
                conn.execute("INSERT INTO t VALUES (2)")
        finally:
            assert first.stop() == 0, first.output()
        owner = fake.objects[("bucket", f"{prefix}/OWNER")].data
        wal = sorted(path.name for path in (tmp_path / "a" / "wal").iterdir())
        fake.delete("bucket", f"{prefix}/OWNER")

        refused = _Server(url, tmp_path / "a", env)
        try:
            assert not refused.wait_ready(), refused.output()
        finally:
            assert refused.stop() != 0, refused.output()
        assert "has no OWNER, and its snapshot needs the WAL directory" in \
            refused.output()
        assert sorted(path.name
                      for path in (tmp_path / "a" / "wal").iterdir()) == wal

        fake.replace("bucket", f"{prefix}/OWNER", owner)
        again = _Server(url, tmp_path / "a", env, "--require_existing")
        try:
            assert again.wait_ready(), again.output()
            assert _count(again) == 2
        finally:
            assert again.stop() == 0, again.output()


@pytest.mark.faults
@pytest.mark.parametrize("case", ["keep", "drop", "damaged", "idle"])
def test_commits_past_a_clean_snapshot_are_refused_without_the_owner(
        tmp_path: Path, case: str) -> None:
    with FakeS3() as fake:
        prefix = f"past-{tmp_path.name}"
        url = f"s3://bucket/{prefix}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        first = _Server(url, tmp_path / "a", env)
        try:
            assert first.wait_ready(), first.output()
            with first.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t VALUES (1)")
                conn.execute("SET sdb_faults = 'handover_at_stop'")
        finally:
            assert first.stop() == 0, first.output()
        stored = _segments(fake, prefix)

        second = _Server(url, tmp_path / "b", env, "--require_existing")
        try:
            assert second.wait_ready(), second.output()
            if case != "idle":
                with second.connect() as conn:
                    conn.execute("INSERT INTO t VALUES (2)")
                    conn.execute("VACUUM (FLUSH_TABLE) t")
                    conn.execute("CREATE TABLE u (a INT)")
                assert stored < _segments(fake, prefix)
        finally:
            assert second.stop() == 0, second.output()
        _, second_wal = _wal_owner(tmp_path / "b")
        assert fake.objects[("bucket", f"{prefix}/OWNER")].data == second_wal
        wal = tmp_path / "b" / "wal"
        if case == "damaged":
            chunk = min(path for path in wal.iterdir() if path.name != "OWNER")
            with chunk.open("r+b") as file:
                file.write(b"\xff" * 8)
        before = {path.name: path.read_bytes() for path in wal.iterdir()}
        fake.delete("bucket", f"{prefix}/OWNER")

        if case == "idle":
            snapshot = f"{prefix}/snapshot"
            size = len(fake.objects[("bucket", snapshot)].data)
            fake.log = []
            taken = _Server(url, tmp_path / "b", env, "--require_existing")
            try:
                assert taken.wait_ready(), taken.output()
                whole = [entry for entry in fake.log if entry["key"] == snapshot
                         and entry["range"] in (None, f"bytes=0-{size - 1}")]
                assert len(whole) == 1, fake.log
                assert _count(taken) == 1
            finally:
                assert taken.stop() == 0, taken.output()
            assert fake.objects[("bucket", f"{prefix}/OWNER")].data == \
                second_wal
            return

        refused = _Server(url, tmp_path / "b", env, "--require_existing")
        try:
            assert not refused.wait_ready(), refused.output()
        finally:
            assert refused.stop() != 0, refused.output()
        if case == "damaged":
            assert f"its WAL directory '{wal}' can't be read" in \
                refused.output()
        else:
            assert f"the WAL directory '{wal}' holds commits past its " \
                "snapshot" in refused.output()
        assert f"--abandon_wal={second_wal.hex()}" in refused.output()
        assert {path.name: path.read_bytes() for path in wal.iterdir()} == before
        assert f"{prefix}/OWNER" not in fake.keys("bucket", prefix)

        keep = case == "keep"
        if keep:
            fake.replace("bucket", f"{prefix}/OWNER", second_wal.hex().encode())
            damaged = _Server(url, tmp_path / "b", env, "--require_existing")
            try:
                assert not damaged.wait_ready(), damaged.output()
            finally:
                assert damaged.stop() != 0, damaged.output()
            assert "is damaged: it must hold the last 16 bytes of the OWNER " \
                "file of a WAL directory" in damaged.output()
            fake.replace("bucket", f"{prefix}/OWNER",
                         (wal / "OWNER").read_bytes()[-16:])
            args = ["--require_existing"]
        else:
            args = ["--require_existing", f"--abandon_wal={second_wal.hex()}"]
        again = _Server(url, tmp_path / "b", env, *args)
        try:
            assert again.wait_ready(), again.output()
            assert _count(again) == (2 if keep else 1)
            if case == "drop":
                assert _segments(fake, prefix) == stored
            with again.connect() as conn:
                assert conn.execute(
                    "SELECT count(*) FROM information_schema.tables "
                    "WHERE table_name = 'u'").fetchone()[0] == (1 if keep else 0)
        finally:
            assert again.stop() == 0, again.output()
        assert fake.objects[("bucket", f"{prefix}/OWNER")].data == second_wal
        assert ("is cleared, with any commits it holds past the snapshot" in
                again.output()) != keep


def _wait_no_pins(fake: FakeS3, prefix: str) -> None:
    deadline = time.monotonic() + 30
    while pins := fake.keys("bucket", f"{prefix}/backups/p"):
        assert time.monotonic() < deadline, pins
        time.sleep(0.05)


@pytest.mark.faults
def test_a_canceled_backup_start_on_an_object_store_leaves_the_server_running(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"canceled-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        server = _Server(f"s3://bucket/{prefix}", tmp_path / "a", env)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn, server.connect() as writer, \
                    server.connect() as backup:
                conn.execute("CREATE TABLE docs (id INT PRIMARY KEY)")
                conn.execute("SET sdb_faults = 'pause_search_commit_before_irs'")
                insert = threading.Thread(target=writer.execute,
                                          args=("INSERT INTO docs VALUES (1)",))
                insert.start()
                _wait_parked(conn, "pause_search_commit_before_irs")

                def cancel() -> None:
                    deadline = time.monotonic() + 30
                    while not conn.execute(
                            "SELECT pg_cancel_backend(pid) FROM pg_stat_progress_basebackup "
                            "WHERE phase = 'waiting for in-flight commits'").fetchall():
                        assert time.monotonic() < deadline
                        time.sleep(0.05)

                canceller = threading.Thread(target=cancel)
                canceller.start()
                with pytest.raises(psycopg.errors.QueryCanceled):
                    backup.execute("SELECT pg_backup_start('canceled')")
                canceller.join()
                conn.execute("SET sdb_faults = 'pause_search_commit_before_irs:release'")
                insert.join()
                conn.execute("RESET sdb_faults")
                _wait_no_pins(fake, prefix)
                backup.execute("SELECT pg_backup_start('again')")
                backup.execute("SELECT * FROM pg_backup_stop()")
        finally:
            assert server.stop() == 0, server.output()


def _store_an_empty_table(conn: psycopg.Connection) -> None:
    conn.execute("CREATE TABLE delays_idle_snapshots (a INT) "
                 "WITH (compaction_interval = 3600000)")
    conn.execute("CREATE TABLE t (body TEXT) WITH (compaction_interval = 0)")
    conn.execute("CHECKPOINT")


def _merge_stored_segments(conn: psycopg.Connection, fake: FakeS3,
                           prefix: str) -> None:
    """Leaves over 300 KB of replaced files to the next snapshot."""
    conn.execute("CREATE TABLE merged (body TEXT) WITH (compaction_interval = 0)")
    for _ in range(2):
        conn.execute("INSERT INTO merged SELECT md5(random()::TEXT) FROM range(20000)")
        conn.execute("VACUUM (FLUSH_TABLE) merged")
    conn.execute("CHECKPOINT")
    named = _segments(fake, prefix)
    replaced = _bytes_of(fake, named)
    assert replaced > 300_000
    conn.execute("VACUUM (COMPACT_TABLE) merged")
    _wait_counted(conn, replaced)


def _commit_kilobytes(conn: psycopg.Connection, count: int) -> None:
    for _ in range(count):
        conn.execute("INSERT INTO t SELECT string_agg(md5(random()::TEXT), '') "
                     "FROM range(32)")


def _commit_until_replaced(conn: psycopg.Connection, fake: FakeS3,
                           key: tuple[str, str], stored: object,
                           count: int) -> None:
    _commit_kilobytes(conn, count)
    deadline = time.monotonic() + 30
    while fake.objects[key] is stored:
        assert time.monotonic() < deadline
        time.sleep(0.05)


@pytest.mark.parametrize("replaced", [False, True],
                         ids=["no_replaced_files", "replaced_files"])
def test_a_refused_snapshot_is_tried_again_only_after_more_writes(
        tmp_path: Path, replaced: bool) -> None:
    with FakeS3() as fake:
        prefix = f"refused-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        server = _Server(f"s3://bucket/{prefix}", tmp_path / "a", env)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn:
                _store_an_empty_table(conn)
                if replaced:
                    _merge_stored_segments(conn, fake, prefix)
                key = ("bucket", f"{prefix}/snapshot")
                stored = fake.objects[key]
                before = fake.requests["PUT"]
                fake.put_error = "AccessDenied"
                conn.execute("SET GLOBAL max_wal_size = '64KB'")
                _commit_kilobytes(conn, 400)
                refused = fake.requests["PUT"] - before
                assert fake.objects[key] is stored
                fake.put_error = None
                assert 0 < refused < 20
                _commit_until_replaced(conn, fake, key, stored, 200)
                conn.execute("VACUUM (FLUSH_TABLE) t")
                conn.execute("CHECKPOINT")
                _commit_until_replaced(conn, fake, key, fake.objects[key], 200)
        finally:
            fake.put_error = None
            assert server.stop() == 0, server.output()


def test_a_canceled_checkpoint_does_not_delay_the_next_snapshot(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        prefix = f"canceled-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        server = _Server(f"s3://bucket/{prefix}", tmp_path / "a", env)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn, server.connect() as admin:
                _store_an_empty_table(conn)
                _commit_kilobytes(conn, 200)
                fake.stall("PUT", "/snapshot")

                def cancel() -> None:
                    assert fake.stalled.wait(30)
                    admin.execute("SELECT pg_cancel_backend(%s)",
                                  (conn.info.backend_pid,))

                canceller = threading.Thread(target=cancel)
                canceller.start()
                with pytest.raises(psycopg.errors.QueryCanceled):
                    conn.execute("CHECKPOINT")
                canceller.join()
                fake.release.set()
                key = ("bucket", f"{prefix}/snapshot")
                stored = fake.objects[key]
                conn.execute("SET GLOBAL max_wal_size = '64KB'")
                _commit_until_replaced(conn, fake, key, stored, 1)
        finally:
            fake.release.set()
            assert server.stop() == 0, server.output()


@pytest.mark.parametrize("terminated", [False, True], ids=["closed", "terminated"])
def test_a_backup_on_an_object_store_ends_with_its_session(
        tmp_path: Path, terminated: bool) -> None:
    with FakeS3() as fake:
        prefix = f"ended-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        server = _Server(f"s3://bucket/{prefix}", tmp_path / "a", env)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn, server.connect() as backup:
                backup.execute("SELECT pg_backup_start('ended')")
                assert len(fake.keys("bucket", f"{prefix}/backups/p")) == 1
                if terminated:
                    conn.execute("SELECT pg_terminate_backend(%s)",
                                 (backup.info.backend_pid,))
                else:
                    backup.close()
                _wait_no_pins(fake, prefix)
        finally:
            assert server.stop() == 0, server.output()


@pytest.mark.parametrize("with_owner", [True, False])
def test_a_backup_on_an_object_store_restores_in_another_prefix(
        tmp_path: Path, with_owner: bool) -> None:
    with FakeS3() as fake:
        source_prefix = f"source-{tmp_path.name}"
        copy_prefix = f"copy-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        source = _Server(f"s3://bucket/{source_prefix}", tmp_path / "a", env)
        try:
            assert source.wait_ready(), source.output()
            with source.connect() as conn:
                conn.execute("CREATE TABLE t (a INT)")
                conn.execute("INSERT INTO t SELECT i FROM range(1000) r(i)")
                conn.execute("VACUUM (FLUSH_ALL)")
            with source.connect() as backup:
                copies = fake.requests["COPY"]
                backup.execute("SELECT pg_backup_start('s3')")
                assert fake.requests["COPY"] == copies + 1
                assert len(fake.keys("bucket", f"{source_prefix}/backups/p")) == 1
                with source.connect() as conn:
                    conn.execute("INSERT INTO t VALUES (-1)")
                    conn.execute("VACUUM (FLUSH_ALL)")
                    conn.execute("CHECKPOINT")
                for key in fake.keys("bucket", f"{source_prefix}/"):
                    if not with_owner and key.endswith("/OWNER"):
                        continue
                    fake.replace("bucket", copy_prefix + key[len(source_prefix):],
                                 fake.objects[("bucket", key)].data)
                (label,) = backup.execute(
                    "SELECT labelfile FROM pg_backup_stop()").fetchone()
            assert not fake.keys("bucket", f"{source_prefix}/backups/p")
            assert _count(source) == 1001
        finally:
            assert source.stop() == 0, source.output()
        fake.replace("bucket", f"{copy_prefix}/backup_label", label.encode())

        restored = _Server(f"s3://bucket/{copy_prefix}", tmp_path / "b", env,
                           "--require_existing")
        try:
            assert restored.wait_ready(), restored.output()
            assert _count(restored) == 1000
        finally:
            assert restored.stop() == 0, restored.output()
        keys = fake.keys("bucket", f"{copy_prefix}/")
        assert f"{copy_prefix}/backup_label" not in keys
        assert f"{copy_prefix}/backup_label.old" in keys
        assert not fake.keys("bucket", f"{copy_prefix}/backups/p")
        assert fake.objects[("bucket", f"{copy_prefix}/OWNER")].data == \
            _wal_owner(tmp_path / "b")[1]


def test_an_object_store_server_directory_needs_local_directories(
        tmp_path: Path) -> None:
    result = subprocess.run(
        [SERENED_BIN, "s3://bucket/nowhere", "--listen=postgres://127.0.0.1:1"],
        capture_output=True, text=True, timeout=60)
    assert result.returncode != 0, result
    assert "--wal_directory has to name a local directory" in \
        result.stdout + result.stderr, result


@pytest.mark.parametrize("server_directory", ["local", "s3://bucket/nowhere"])
@pytest.mark.parametrize("flag", ["wal_directory", "temp_directory"])
def test_a_wal_or_temporary_directory_on_an_object_store_is_refused(
        tmp_path: Path, server_directory: str, flag: str) -> None:
    data = tmp_path / "data"
    local = {"wal_directory": tmp_path / "wal",
             "temp_directory": tmp_path / "temp"}
    flags = [f"--{name}={'s3://bucket/elsewhere' if name == flag else path}"
             for name, path in local.items()]
    result = subprocess.run(
        [SERENED_BIN,
         str(data) if server_directory == "local" else server_directory,
         *flags, "--listen=postgres://127.0.0.1:1"],
        capture_output=True, text=True, timeout=60)
    assert result.returncode != 0, result
    assert (f"--{flag} 's3://bucket/elsewhere' has to name a local "
            "directory") in result.stdout + result.stderr, result
    assert not data.exists()


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def test_the_local_directories_of_an_object_store_server_are_private(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        url = f"s3://bucket/private-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        node = tmp_path / "node"
        created = tmp_path / "created"
        given = tmp_path / "given"
        given.mkdir()
        given.chmod(0o755)
        server = _Server(url, node, env, umask=0o022)
        try:
            assert server.wait_ready(), server.output()
            with server.connect() as conn:
                conn.execute(f"CREATE TABLESPACE created LOCATION '{created}'")
                conn.execute(f"CREATE TABLESPACE given LOCATION '{given}'")
                conn.execute("CREATE TABLE t (a INT) TABLESPACE created")
                conn.execute("INSERT INTO t SELECT i FROM range(1000) r(i)")
                conn.execute("CHECKPOINT")
            assert _count(server) == 1000
        finally:
            assert server.stop() == 0, server.output()
        for path in (node / "wal", node / "temp", created,
                     created / "segments", given / "segments"):
            assert _mode(path) == 0o700, path
        assert _mode(given) == 0o755


def test_local_directories_given_to_an_object_store_server_keep_their_permissions(
        tmp_path: Path) -> None:
    with FakeS3() as fake:
        url = f"s3://bucket/given-{tmp_path.name}"
        env = _environment(fake, {"AWS_ACCESS_KEY_ID": "key",
                                  "AWS_SECRET_ACCESS_KEY": "secret"})
        node = tmp_path / "node"
        for path in (node / "wal", node / "temp"):
            path.mkdir(parents=True)
            path.chmod(0o755)
        server = _Server(url, node, env, umask=0o022)
        try:
            assert server.wait_ready(), server.output()
        finally:
            assert server.stop() == 0, server.output()
        for path in (node / "wal", node / "temp"):
            assert _mode(path) == 0o755, path


_IMDS_TOKEN = "imds-token"
_IMDS_ROLES = "/latest/meta-data/iam/security-credentials/"


class _Credentials(http.server.BaseHTTPRequestHandler):
    def _reply(self, status: int, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self) -> None:
        owner = self.server.owner
        with owner.lock:
            owner.requests.append(
                ("PUT", self.path,
                 self.headers.get("X-aws-ec2-metadata-token-ttl-seconds")))
            status = owner.status
        self._reply(status, _IMDS_TOKEN.encode() if status == 200 else b"")

    def do_GET(self) -> None:
        owner = self.server.owner
        with owner.lock:
            owner.authorizations.append(self.headers.get("Authorization"))
            owner.requests.append(
                ("GET", self.path, self.headers.get("X-aws-ec2-metadata-token")))
            status = owner.status
            delay = owner.delay
            body = json.dumps(owner.answer).encode()
        time.sleep(delay)
        self._reply(status, b"role\n" if self.path == _IMDS_ROLES else body)

    def log_message(self, *args: object) -> None:
        pass


class _CredentialsEndpoint:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.authorizations: list[str | None] = []
        self.requests: list[tuple[str, str, str | None]] = []
        self.answer: dict[str, str] = {}
        self.status = 200
        self.delay = 0.0
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0),
                                                      _Credentials)
        self.server.owner = self
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       daemon=True)
        self.thread.start()

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    @property
    def url(self) -> str:
        return f"{self.base}/creds"

    def serve(self, token: str, lifetime: datetime.timedelta) -> None:
        expiration = datetime.datetime.now(datetime.UTC) + lifetime
        with self.lock:
            self.answer = {
                "AccessKeyId": f"key-{token}",
                "SecretAccessKey": f"secret-{token}",
                "Token": token,
                "Expiration": expiration.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def test_a_refused_credentials_request_hides_the_query_of_its_url(
        tmp_path: Path) -> None:
    endpoint = _CredentialsEndpoint()
    endpoint.status = 500
    try:
        with FakeS3() as fake:
            env = _environment(fake, {
                "AWS_CONTAINER_CREDENTIALS_FULL_URI":
                    f"{endpoint.url}?token=hidden-secret",
            })
            server = _Server(f"s3://bucket/hidden-{tmp_path.name}",
                             tmp_path / "a", env)
            try:
                assert not server.wait_ready(), server.output()
            finally:
                assert server.stop() != 0, server.output()
            assert f"GET {endpoint.url}: HTTP 500" in server.output()
            assert "hidden-secret" not in server.output()
    finally:
        endpoint.close()


def test_container_credentials_are_fetched_again_before_they_expire(
        tmp_path: Path) -> None:
    endpoint = _CredentialsEndpoint()
    token_file = tmp_path / "token"
    token_file.write_text("pod-token\n")
    endpoint.serve("first", datetime.timedelta(minutes=5, seconds=4))
    try:
        with FakeS3() as fake:
            fake.session_tokens = {"first"}
            env = _environment(fake, {
                "AWS_CONTAINER_CREDENTIALS_FULL_URI": endpoint.url,
                "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": str(token_file),
            })
            url = f"s3://bucket/creds-{tmp_path.name}"
            server = _Server(url, tmp_path / "a", env)
            try:
                assert server.wait_ready(), server.output()
                with server.connect() as conn:
                    conn.execute("CREATE TABLE t (a INT)")
                    conn.execute("INSERT INTO t VALUES (1)")
                    conn.execute("CHECKPOINT")
                fetched = len(endpoint.authorizations)
                endpoint.serve("second", datetime.timedelta(hours=1))
                fake.session_tokens = {"second"}
                time.sleep(5)
                with server.connect() as conn:
                    conn.execute("INSERT INTO t VALUES (2)")
                    conn.execute("CHECKPOINT")
                assert len(endpoint.authorizations) == fetched + 1
                assert _count(server) == 2
            finally:
                assert server.stop() == 0, server.output()
    finally:
        endpoint.close()
    assert set(endpoint.authorizations) == {"pod-token"}


def _write(conn: psycopg.Connection, key: str) -> None:
    conn.execute(f"COPY (SELECT 1 AS a) TO 's3://bucket/{key}' (FORMAT csv)")


def test_a_failed_credentials_fetch_is_tried_again_after_it_ends(
        tmp_path: Path) -> None:
    endpoint = _CredentialsEndpoint()
    try:
        with FakeS3() as fake:
            fake.session_tokens = {"first"}
            env = _environment(fake, {
                "AWS_CONTAINER_CREDENTIALS_FULL_URI": endpoint.url,
            })
            server = _Server(str(tmp_path / "data"), tmp_path / "a", env)
            try:
                assert server.wait_ready(), server.output()
                with server.connect() as conn:
                    endpoint.serve("first",
                                   datetime.timedelta(minutes=5, seconds=3))
                    _write(conn, "0.csv")
                    time.sleep(4)
                    endpoint.status = 500
                    endpoint.delay = 5
                    fetched = len(endpoint.requests)
                    began = time.monotonic()
                    _write(conn, "1.csv")
                    assert len(endpoint.requests) == fetched + 1
                    written = 2
                    while time.monotonic() < began + 13:
                        _write(conn, f"{written}.csv")
                        written += 1
                        time.sleep(0.2)
                    assert len(endpoint.requests) == fetched + 1
            finally:
                assert server.stop() == 0, server.output()
    finally:
        endpoint.close()


def test_the_instance_metadata_service_is_asked_again_after_it_failed(
        tmp_path: Path) -> None:
    endpoint = _CredentialsEndpoint()
    endpoint.status = 500
    endpoint.serve("instance", datetime.timedelta(hours=1))
    try:
        with FakeS3() as fake:
            fake.session_tokens = {"instance"}
            env = _environment(fake, {
                "AWS_EC2_METADATA_SERVICE_ENDPOINT": f"{endpoint.base}/",
            })
            del env["AWS_EC2_METADATA_DISABLED"]
            server = _Server(str(tmp_path / "data"), tmp_path / "a", env)
            try:
                assert server.wait_ready(), server.output()
                with server.connect() as conn:
                    with pytest.raises(psycopg.Error, match="ExpiredToken"):
                        _write(conn, "unsigned.csv")
                    failed = time.monotonic()
                    endpoint.status = 200
                    with pytest.raises(psycopg.Error, match="ExpiredToken"):
                        _write(conn, "waiting.csv")
                    time.sleep(max(0.0, failed + 11 - time.monotonic()))
                    _write(conn, "signed.csv")
            finally:
                assert server.stop() == 0, server.output()
            assert fake.keys("bucket") == ["signed.csv"]
    finally:
        endpoint.close()
    assert endpoint.requests == [
        ("PUT", "/latest/api/token", "21600"),
        ("PUT", "/latest/api/token", "21600"),
        ("GET", _IMDS_ROLES, _IMDS_TOKEN),
        ("GET", f"{_IMDS_ROLES}role", _IMDS_TOKEN),
    ]
