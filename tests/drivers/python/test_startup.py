from __future__ import annotations

import base64
import hashlib
import hmac
import mmap
import os
import platform
import re
import shutil
import socket
import stat
import struct
import subprocess
import tempfile
import time
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
from serened import listens_on, reserve_port  # type: ignore[import-untyped]

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)


class _Server:
    def __init__(self, datadir: Path, listen: str | None = None,
                 args: tuple[str, ...] = (),
                 env: dict[str, str] | None = None,
                 datadir_flag: bool = False, umask: int = -1) -> None:
        self.reserved = reserve_port()
        self.port = self.reserved.getsockname()[1]
        if listen is None:
            listen = f"postgres://127.0.0.1:{self.port}"
        self.log = datadir.parent / f"serened-{self.port}.log"
        where = f"--server_directory={datadir}" if datadir_flag else str(datadir)
        with self.log.open("w") as out:
            self.proc = subprocess.Popen(
                [SERENED_BIN, where, f"--listen={listen}", *args],
                stdout=out, stderr=subprocess.STDOUT,
                env={**os.environ, **env} if env else None, umask=umask)

    def wait_ready(self, timeout: float = 60.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                return False
            if listens_on(self.proc.pid, [self.port]):
                try:
                    psycopg.connect(host="127.0.0.1", port=self.port,
                                    user="postgres", dbname="postgres").close()
                    return True
                except psycopg.OperationalError:
                    pass
            time.sleep(0.2)
        return False

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=60)
        self.reserved.close()

    def output(self) -> str:
        return self.log.read_text()


@pytest.fixture
def tmp_path(memory_path: Path) -> Path:
    # Each server here zero-fills and syncs a 16 MiB WAL chunk when it starts,
    # and a busy CI disk stalled that past the unit's time limit. No test here
    # needs the disk, so the servers' directories live in memory.
    return memory_path


@pytest.fixture
def socket_dir() -> Iterator[Path]:
    path = Path(tempfile.mkdtemp(prefix="sdb-", dir="/tmp"))
    yield path
    shutil.rmtree(path, ignore_errors=True)


def _run_until_ready(datadir: Path, args: tuple[str, ...] = (),
                     umask: int = -1) -> _Server:
    server = _Server(datadir, args=args, umask=umask)
    try:
        assert server.wait_ready(), server.output()
    finally:
        server.stop()
    return server


def test_info_timeline(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    first = _run_until_ready(datadir)
    for line in ("starting SereneDB ", "Created server directory: ",
                 f"listening on postgres://127.0.0.1:{first.port}",
                 "SereneDB is ready for business",
                 "received shutdown signal", "SereneDB is shut down"):
        assert line in first.output(), first.output()

    second = _run_until_ready(datadir)
    assert "Created server directory" not in second.output(), second.output()
    assert "replayed the WAL" not in second.output(), second.output()


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def test_directories_the_server_creates_are_private(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    parent = tmp_path / "parent"
    wal = parent / "wal"
    temp = tmp_path / "temp"
    _run_until_ready(datadir, args=(f"--wal_directory={wal}",
                                    f"--temp_directory={temp}"), umask=0o022)
    for path in (datadir, wal, temp):
        assert _mode(path) == 0o700, path
    assert _mode(parent) == 0o755


def test_directories_the_server_is_given_keep_their_permissions(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    wal = tmp_path / "wal"
    temp = tmp_path / "temp"
    for path in (datadir, wal, temp):
        path.mkdir()
        path.chmod(0o755)
    _run_until_ready(datadir, args=(f"--wal_directory={wal}",
                                    f"--temp_directory={temp}"), umask=0o022)
    for path in (datadir, wal, temp):
        assert _mode(path) == 0o755, path


def test_directories_the_server_creates_in_a_given_one_are_private(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    datadir.mkdir()
    datadir.chmod(0o755)
    server = _Server(datadir, umask=0o022)
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            conn.execute("SELECT pg_backup_start('pudge')")
            assert _mode(datadir / "backups") == 0o700
            conn.execute("SELECT labelfile FROM pg_backup_stop()")
    finally:
        server.stop()
    assert _mode(datadir) == 0o755
    created = [path for path in datadir.iterdir() if path.is_dir()]
    assert {"segments", "temp", "wal"} <= {path.name for path in created}
    for path in created:
        assert _mode(path) == 0o700, path


def test_the_snapshot_is_private_and_the_wal_files_follow_the_umask(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    _run_until_ready(datadir, umask=0o022)
    chunks = [path for path in (datadir / "wal").iterdir()
              if len(path.name) == 16]
    assert chunks
    assert _mode(datadir / "snapshot") == 0o600
    for path in chunks:
        assert _mode(path) == 0o644, path


def test_a_start_after_a_stop_does_not_read_the_whole_wal(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    _run_until_ready(datadir)
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        counters = Path(f"/proc/{server.proc.pid}/io").read_text()
    finally:
        server.stop()
    assert int(counters.split()[1]) < 8 << 20, counters


def test_a_start_after_a_crash_clears_the_wal_behind_its_records(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    _run_until_ready(datadir)
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
    finally:
        server.proc.kill()
        server.proc.wait(timeout=60)
    wal = datadir / "wal" / f"{0:016x}"
    with wal.open("r+b") as file:
        file.seek(-1, os.SEEK_END)
        file.write(b"x")
    _run_until_ready(datadir)
    assert wal.read_bytes()[-1] == 0


def test_trace_logging_shuts_down_cleanly(tmp_path: Path) -> None:
    server = _Server(tmp_path / "data", args=("--log_level=trace",))
    try:
        assert server.wait_ready(), server.output()
    finally:
        server.stop()
    assert server.proc.returncode == 0, server.output()


def test_recovery_summary_after_a_crash(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            conn.execute("CREATE TABLE pudge (id INT PRIMARY KEY, body TEXT)")
            conn.execute(
                "CREATE INDEX pudge_idx ON pudge USING inverted(id, body)")
            conn.execute("INSERT INTO pudge SELECT i, 'hook ' || i "
                         "FROM range(100) t(i)")
    finally:
        server.proc.kill()
        server.proc.wait(timeout=60)

    restarted = _run_until_ready(datadir)
    assert ("recovery: replayed the WAL into 1 of 1 table(s) in "
            in restarted.output()), restarted.output()


def test_search_table_recovery_summary_after_a_crash(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            conn.execute("CREATE TABLE tusk (id INT, body TEXT) ")
            conn.execute("CREATE TABLE idle (id INT) ")
            conn.execute("INSERT INTO tusk SELECT i, 'ice ' || i "
                         "FROM range(100) t(i)")
    finally:
        server.proc.kill()
        server.proc.wait(timeout=60)

    restarted = _run_until_ready(datadir)
    assert ("recovery: replayed the WAL into 1 of 2 table(s) in "
            in restarted.output()), restarted.output()


def test_terminate_while_starting(tmp_path: Path) -> None:
    server = _Server(tmp_path / "data")
    deadline = time.monotonic() + 60
    while "Created server directory: " not in server.output():
        assert server.proc.poll() is None, server.output()
        assert time.monotonic() < deadline, server.output()
        time.sleep(0.005)
    server.proc.terminate()
    assert server.proc.wait(timeout=60) == 0, server.output()
    assert "SIGTERM received" not in server.output(), server.output()
    assert "SereneDB is shut down" in server.output(), server.output()


def test_a_damaged_wal_owner_is_refused_untouched(tmp_path: Path) -> None:
    owner = tmp_path / "data" / "wal" / "OWNER"
    owner.parent.mkdir(parents=True)
    owner.write_bytes(bytes(range(48)))
    server = _Server(tmp_path / "data")
    try:
        assert server.proc.wait(timeout=60) != 0, server.output()
        assert f"'{owner}' is damaged" in server.output(), server.output()
    finally:
        server.stop()
    assert owner.read_bytes() == bytes(range(48))


def test_second_instance_on_the_same_datadir(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    first = _Server(datadir)
    try:
        assert first.wait_ready(), first.output()
        second = _Server(datadir)
        try:
            assert second.proc.wait(timeout=60) != 0, second.output()
            assert (f"the server directory is in use: '{datadir}/PG_VERSION' "
                    "is locked by a running server or a read-only attachment"
                    in second.output()), second.output()
        finally:
            second.stop()
    finally:
        first.stop()


@pytest.mark.parametrize("flag,name", [("wal_directory", "wal"),
                                       ("temp_directory", "temp")])
def test_a_directory_of_a_running_server_is_refused(
        tmp_path: Path, flag: str, name: str) -> None:
    first_dir = tmp_path / "first"
    first = _Server(first_dir)
    try:
        assert first.wait_ready(), first.output()
        with psycopg.connect(host="127.0.0.1", port=first.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            conn.execute("CREATE TABLE t (a INT)")
            conn.execute("INSERT INTO t VALUES (1)")
        directory = first_dir / name
        files = sorted(path.name for path in directory.iterdir())
        second = _Server(tmp_path / "second", args=(f"--{flag}={directory}",))
        try:
            assert second.proc.wait(timeout=60) != 0, second.output()
            output = second.output()
            assert str(directory) in output, output
            assert "is in use by another running server" in output, output
        finally:
            second.stop()
        assert sorted(path.name for path in directory.iterdir()) == files
        with psycopg.connect(host="127.0.0.1", port=first.port,
                             user="postgres", dbname="postgres") as conn:
            assert conn.execute("SELECT count(*) FROM t").fetchone()[0] == 1
    finally:
        first.stop()


@pytest.mark.parametrize("spelling", ["{}", "{}/../shared/"])
def test_one_directory_for_the_wal_and_the_temporary_files_is_refused(
        tmp_path: Path, spelling: str) -> None:
    shared = tmp_path / "shared"
    temp = spelling.format(shared)
    server = _Server(tmp_path / "data", args=(f"--wal_directory={shared}",
                                              f"--temp_directory={temp}"))
    try:
        assert server.proc.wait(timeout=60) != 0, server.output()
        assert ("the WAL directory and the temporary directory are both "
                f"'{temp}': give --wal_directory and --temp_directory "
                "different directories" in server.output()), server.output()
    finally:
        server.stop()


SEARCH_FAULT = "search_start_throws"
SUBSCRIPTIONS_FAULT = "subscriptions_start_throws"
JOBS_FAULT = "jobs_start_throws"
LISTENERS_FAULT = "listeners_start_throws"


@pytest.mark.faults
@pytest.mark.parametrize("fault", [SEARCH_FAULT, SUBSCRIPTIONS_FAULT,
                                   JOBS_FAULT, LISTENERS_FAULT])
def test_a_component_failing_to_start_stops_the_ones_before_it(
        tmp_path: Path, fault: str) -> None:
    server = _Server(tmp_path / "data", env={"SDB_FAULTS": fault})
    try:
        assert server.proc.wait(timeout=60) == 1, server.output()
    finally:
        server.stop()
    output = server.output()
    assert "serened terminated because of an exception" in output, output
    assert "SereneDB is shut down" in output, output
    assert "ready for business" not in output, output


PRELOAD_FAULT = "search_preload_skipped"


def _segment_files(datadir: Path) -> set[str]:
    return {path.name for path in (datadir / "segments").iterdir()}


def _execute(server: _Server, *statements: str) -> None:
    with psycopg.connect(host="127.0.0.1", port=server.port, user="postgres",
                         dbname="postgres", autocommit=True) as conn:
        for statement in statements:
            conn.execute(statement)


@pytest.mark.faults
def test_dropping_an_unread_segment_removes_every_file_it_lists(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        _execute(server,
                 "CREATE TABLE kept (id BIGINT, body TEXT) "
                 "WITH (compaction_interval = 0)",
                 "INSERT INTO kept SELECT i, 'w' || i FROM range(0, 1000) t(i)",
                 "VACUUM (FLUSH_TABLE) kept")
        columns = {name for name in _segment_files(datadir)
                   if name.endswith(".col")}
        _execute(server, "CREATE INDEX kept_idx ON kept USING inverted (body)")
    finally:
        server.stop()
    assert len(columns) == 1
    written = _segment_files(datadir)
    assert columns < written, written
    assert any(name.endswith(".idx") for name in written), written

    server = _Server(datadir, env={"SDB_FAULTS": PRELOAD_FAULT})
    try:
        assert server.wait_ready(), server.output()
        _execute(server, "DROP TABLE kept")
        deadline = time.monotonic() + 30
        while _segment_files(datadir) and time.monotonic() < deadline:
            time.sleep(0.2)
        assert _segment_files(datadir) == set(), server.output()
    finally:
        server.stop()


def _rows(server: _Server, query: str) -> list[tuple]:
    with psycopg.connect(host="127.0.0.1", port=server.port, user="postgres",
                         dbname="postgres") as conn:
        return conn.execute(query).fetchall()


FIRST_SNAPSHOT_FAULT = "crash_after_first_snapshot"
PLANNED_CRASH = 75


@pytest.mark.faults
def test_a_crash_of_the_first_start_leaves_a_whole_server(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    server = _Server(datadir, env={"SDB_FAULTS": FIRST_SNAPSHOT_FAULT})
    try:
        assert server.proc.wait(timeout=60) == PLANNED_CRASH, server.output()
    finally:
        server.stop()
    assert (datadir / "snapshot").is_file()

    server = _Server(datadir, args=("--require_existing",))
    try:
        assert server.wait_ready(), server.output()
        _execute(server, "CREATE TABLE t (id INT)", "INSERT INTO t VALUES (1)")
    finally:
        server.proc.kill()
        server.proc.wait(timeout=60)

    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        assert _rows(server, "SELECT id FROM t") == [(1,)]
    finally:
        server.stop()


def test_a_foreign_server_that_was_down_at_the_start_is_read_once_it_is_back(
        tmp_path: Path) -> None:
    query = "SELECT i FROM far.public.t"
    remote = _Server(tmp_path / "remote")
    try:
        assert remote.wait_ready(), remote.output()
        _execute(remote, "CREATE TABLE t (i INT)", "INSERT INTO t VALUES (1)")
        local = _Server(tmp_path / "local")
        try:
            assert local.wait_ready(), local.output()
            _execute(local, "CREATE SERVER far FOREIGN DATA WRAPPER postgres_fdw OPTIONS "
                     f"(host '127.0.0.1', port '{remote.port}', dbname 'postgres', user 'postgres')")
            assert _rows(local, query) == [(1,)]
        finally:
            local.stop()
        remote.proc.terminate()
        remote.proc.wait(timeout=60)

        local = _Server(tmp_path / "local")
        try:
            assert local.wait_ready(), local.output()
            with pytest.raises(psycopg.Error) as down:
                _rows(local, query)
            assert down.value.sqlstate == "08001", down.value
            back = _Server(tmp_path / "remote", listen=f"postgres://127.0.0.1:{remote.port}")
            try:
                _wait_listening(back, remote.port)
                assert _rows(local, query) == [(1,)]
            finally:
                back.stop()
        finally:
            local.stop()
    finally:
        remote.stop()


REPLAY_FAULT = "search_replay_piece_fails"
UNREADABLE = "could not be read when the server started"


@pytest.mark.faults
def test_a_table_that_cannot_be_replayed_keeps_its_rows(
        tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        _execute(server,
                 "CREATE TABLE torn (id INT PRIMARY KEY, body TEXT) "
                 "WITH (compaction_interval = 0)",
                 "INSERT INTO torn SELECT i, 'w' || i FROM range(1000) t(i)",
                 "VACUUM (FLUSH_TABLE) torn",
                 "INSERT INTO torn VALUES (1000, 'in the WAL')",
                 "CREATE TABLE whole (id INT) WITH (compaction_interval = 0)",
                 "INSERT INTO whole SELECT i FROM range(1000) t(i)",
                 "VACUUM (FLUSH_TABLE) whole")
    finally:
        server.proc.kill()
        server.proc.wait(timeout=60)
    written = _segment_files(datadir)
    assert written

    server = _Server(datadir, env={"SDB_FAULTS": REPLAY_FAULT})
    try:
        assert server.wait_ready(), server.output()
        assert _rows(server, "SELECT count(*) FROM whole") == [(1000,)]
        for statement in ("SELECT count(*) FROM torn",
                          "INSERT INTO torn VALUES (1001, 'new')",
                          "ALTER TABLE torn ADD COLUMN more INT",
                          "CHECKPOINT"):
            with pytest.raises(psycopg.Error, match=UNREADABLE):
                _execute(server, statement)
        _execute(server, "INSERT INTO whole VALUES (1000)")
    finally:
        server.stop()
    assert written <= _segment_files(datadir), server.output()

    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        assert _rows(server, "SELECT count(*) FROM torn") == [(1001,)]
        assert (_rows(server, "SELECT body FROM torn WHERE id >= 999 "
                              "ORDER BY id")
                == [("w999",), ("in the WAL",)])
        assert _rows(server, "SELECT count(*) FROM whole") == [(1001,)]
    finally:
        server.stop()


def _setting(server: _Server, name: str) -> str:
    with psycopg.connect(host="127.0.0.1", port=server.port, user="postgres",
                         dbname="postgres") as conn:
        return conn.execute("SELECT setting FROM sdb_flags WHERE name = %s",
                            (name,)).fetchone()[0]


def test_io_threads(tmp_path: Path) -> None:
    server = _Server(tmp_path / "explicit", args=("--io_threads=3",))
    try:
        assert server.wait_ready(), server.output()
        assert _setting(server, "io_threads") == "3"
    finally:
        server.stop()
    server = _Server(tmp_path / "default")
    try:
        assert server.wait_ready(), server.output()
        assert int(_setting(server, "io_threads")) > 0
    finally:
        server.stop()


def test_flags_say_where_their_value_comes_from(tmp_path: Path) -> None:
    datadir = tmp_path / "given"
    server = _Server(datadir, args=("--io_threads=3",))
    try:
        assert server.wait_ready(), server.output()
        rows = _rows(server, "SELECT name, setting, source FROM sdb_flags WHERE name IN "
                             "('server_directory', 'io_threads', 'cpu_threads', 'tls_cert') ORDER BY name")
        assert rows[1:] == [("io_threads", "3", "command line"),
                            ("server_directory", str(datadir), "command line"),
                            ("tls_cert", "", "default")]
        assert int(rows[0][1]) > 0 and rows[0][2] == "default"
    finally:
        server.stop()


def _threads(datadir: Path, env: dict[str, str] | None = None) -> int:
    server = _Server(datadir, env=env)
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres") as conn:
            row = conn.execute("SELECT current_setting('threads')").fetchone()
            assert row
            return int(row[0])
    finally:
        server.stop()


@pytest.mark.skipif(platform.system() != "Linux",
                    reason="the allowed CPUs are read on Linux only")
def test_threads_follow_the_cpus_the_server_may_use(tmp_path: Path) -> None:
    allowed = os.sched_getaffinity(0)
    if len(allowed) < 3:
        pytest.skip("needs three CPUs")
    few = set(sorted(allowed)[:2])
    os.sched_setaffinity(0, few)
    try:
        assert _threads(tmp_path / "affinity") == 2
        assert _threads(tmp_path / "both", {"SLURM_CPUS_ON_NODE": "1"}) == 1
        assert _threads(tmp_path / "more", {"SLURM_CPUS_ON_NODE": "9999"}) == 2
    finally:
        os.sched_setaffinity(0, allowed)


@pytest.mark.skipif(platform.system() != "Linux",
                    reason="SLURM's variables are read on Linux only")
@pytest.mark.parametrize("gigabytes, default, share", [
    ("0.536870912", "256.0 MiB", "409.5 MiB"),
    ("1.073741824", "624.0 MiB", "819.1 MiB"),
    ("2.147483648", "1.5 GiB", "1.5 GiB"),
])
def test_a_small_allocation_keeps_room_beside_the_memory_limit(
        tmp_path: Path, gigabytes: str, default: str, share: str) -> None:
    server = _Server(tmp_path / "data", env={"SLURM_MEM_PER_NODE": f"{gigabytes}G"})
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            assert conn.execute("SHOW memory_limit").fetchone() == (default,)
            conn.execute("SET GLOBAL memory_limit = '80%'")
            assert conn.execute("SHOW memory_limit").fetchone() == (share,)
            conn.execute("RESET GLOBAL memory_limit")
            assert conn.execute("SHOW memory_limit").fetchone() == (default,)
    finally:
        server.stop()


def test_max_temp_directory_size(tmp_path: Path) -> None:
    server = _Server(tmp_path / "data", args=("--max_temp_directory_size=1MiB",))
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            assert conn.execute(
                "SELECT current_setting('max_temp_directory_size')"
            ).fetchone() == ("1.0 MiB",)
            conn.execute("SET GLOBAL threads = 2")
            conn.execute("SET GLOBAL memory_limit = '32MiB'")
            with pytest.raises(psycopg.errors.OutOfMemory,
                               match="max_temp_directory_size"):
                conn.execute("SELECT count(*) FROM (SELECT * FROM "
                             "range(10000000) t(i) ORDER BY i DESC)")
    finally:
        server.stop()


def test_server_directory_flag_without_a_positional(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    server = _Server(datadir, datadir_flag=True)
    try:
        assert server.wait_ready(), server.output()
        assert (datadir / "PG_VERSION").exists(), server.output()
    finally:
        server.stop()


@pytest.mark.skipif(platform.system() != "Linux",
                    reason="only Linux tells what of a file is in memory")
@pytest.mark.parametrize("remap", ["true", "false"])
def test_a_start_reads_only_the_code_it_runs(
        tmp_path: Path, remap: str) -> None:
    server = _Server(tmp_path / "data", args=(f"--remap_executable={remap}",
                                              "--log_level=debug"))
    try:
        assert server.wait_ready(), server.output()
        deadline = time.monotonic() + 60
        while remap == "true" and "MB of machine code" not in server.output():
            assert time.monotonic() < deadline, server.output()
            time.sleep(0.1)
        smaps = Path(f"/proc/{server.proc.pid}/smaps").read_text()
    finally:
        server.stop()
    code = re.findall(r" r-xp \w+ \S+ \d+ *(.*)\nSize: *(\d+) kB\n(?:.*\n)*?"
                      r"Rss: *(\d+) kB\n(?:.*\n)*?VmFlags:(.*)", smaps)
    in_file = [mapping[1:] for mapping in code
               if mapping[0] == os.path.realpath(SERENED_BIN)]
    assert (sum(int(rss) for _, rss, _ in in_file)
            < sum(int(size) for size, _, _ in in_file))
    assert max(int(size) for size, _, _ in in_file) >= 2048
    huge_pages = Path("/sys/kernel/mm/transparent_hugepage").exists()
    assert (all("hg" in flags.split() for *_, flags in in_file)
            == (huge_pages and mmap.PAGESIZE == 4096))
    assert any(not path for path, *_ in code) == (remap == "true")


def test_two_positional_data_directories(tmp_path: Path) -> None:
    result = subprocess.run(
        [SERENED_BIN, str(tmp_path / "a"), str(tmp_path / "b")],
        capture_output=True, text=True, timeout=60)
    assert result.returncode != 0, result
    assert ("expected at most one positional server-dir arg"
            in result.stderr), result
    assert not (tmp_path / "a").exists()


def test_a_data_directory_that_cannot_be_created(tmp_path: Path) -> None:
    blocker = tmp_path / "file"
    blocker.write_text("")
    datadir = blocker / "data"
    result = subprocess.run([SERENED_BIN, str(datadir)], capture_output=True,
                            text=True, timeout=60)
    assert result.returncode != 0, result
    assert (f"Unable to create directory '{datadir}'"
            in result.stdout + result.stderr), result


def test_a_pg_version_that_cannot_be_checked(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    datadir.mkdir()
    (datadir / "PG_VERSION").symlink_to("PG_VERSION")
    result = subprocess.run([SERENED_BIN, str(datadir)], capture_output=True,
                            text=True, timeout=60)
    assert result.returncode != 0, result
    output = result.stdout + result.stderr
    assert (f"Unable to open '{datadir}/PG_VERSION': Cannot check whether"
            in output), result
    assert "exists: Too many levels of symbolic links" in output, result
    assert [path.name for path in datadir.iterdir()] == ["PG_VERSION"]


@pytest.mark.parametrize("relative", [True, False])
def test_hba_config_resolves_against_the_data_directory(
        tmp_path: Path, relative: bool) -> None:
    datadir = tmp_path / "data"
    hba = Path("custom_hba.conf") if relative else tmp_path / "custom_hba.conf"
    server = _Server(datadir, args=(f"--hba_config={hba}",))
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            conn.execute("SET hba = 'host all all 127.0.0.1/32 trust'")
    finally:
        server.stop()
    written = datadir / hba if relative else hba
    assert "host all all 127.0.0.1/32 trust" in written.read_text(), (
        server.output())


@pytest.mark.parametrize(("listen", "message"), [
    ("postgres://127.0.0.1:{port}?sslmode=require",
     "requires TLS but no certificate is configured"),
    ("https://127.0.0.1:{port}?api=es",
     "requires TLS but no certificate is configured"),
    ("postgres://127.0.0.1:{port}?sslmode=verify-full"
     "&cert=/no/such/cert.pem&key=/no/such/key.pem",
     "uses sslmode=verify-* but no client-cert CA is configured"),
    ("postgres://127.0.0.1:{port}?sslmode=require"
     "&cert=/no/such/cert.pem&key={pem}",
     "could not load server certificate file"),
    ("postgres://127.0.0.1:{port}?sslmode=require"
     "&cert={pem}&key=/no/such/key.pem",
     "could not load private key file"),
    ("postgres://127.0.0.1:{port}?sslmode=verify-full"
     "&cert={pem}&key={pem}&ca=/no/such/ca.pem",
     "could not load root certificate file"),
])
def test_tls_listener_without_its_files(tmp_path: Path, listen: str,
                                        message: str) -> None:
    pem = Path(__file__).resolve().parents[3] / "resources" / "ca.pem"
    reserved = reserve_port()
    server = _Server(tmp_path / "data",
                     listen.format(port=reserved.getsockname()[1], pem=pem))
    try:
        assert server.proc.wait(timeout=60) != 0, server.output()
        assert message in server.output(), server.output()
    finally:
        server.stop()
        reserved.close()


def _wait_listening(server: _Server, port: int) -> None:
    deadline = time.monotonic() + 60
    while not listens_on(server.proc.pid, [port]):
        assert server.proc.poll() is None, server.output()
        assert time.monotonic() < deadline, server.output()
        time.sleep(0.2)


def _wait_logged(server: _Server, text: str) -> None:
    deadline = time.monotonic() + 60
    while text not in server.output():
        assert server.proc.poll() is None, server.output()
        assert time.monotonic() < deadline, server.output()
        time.sleep(0.2)


def test_verify_full_listener_with_its_own_ca(tmp_path: Path) -> None:
    pem = Path(__file__).resolve().parents[3] / "resources" / "ca.pem"
    reserved = reserve_port()
    port = reserved.getsockname()[1]
    server = _Server(tmp_path / "data",
                     f"postgres://127.0.0.1:{port}?sslmode=verify-full"
                     f"&cert={pem}&key={pem}&ca={pem}",
                     args=("--tls_min_version=1.3",))
    try:
        _wait_listening(server, port)
        _wait_logged(server, f"listening on postgres://127.0.0.1:{port}")
        assert ", tls)" in server.output(), server.output()
    finally:
        server.stop()
        reserved.close()


@pytest.mark.skipif(platform.system() != "Linux",
                    reason="abstract unix sockets are Linux-only")
@pytest.mark.parametrize("query, suffix",
                         [("", ""), ("?port=5432", "/.s.PGSQL.5432")])
def test_abstract_unix_socket(tmp_path: Path, query: str, suffix: str) -> None:
    name = f"sdb-test-{os.getpid()}-{time.monotonic_ns()}"
    server = _Server(tmp_path / "data", f"postgres:///@{name}{query}")
    name += suffix
    try:
        deadline = time.monotonic() + 60
        while True:
            assert server.proc.poll() is None, server.output()
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                try:
                    sock.connect("\0" + name)
                    break
                except (ConnectionRefusedError, FileNotFoundError):
                    pass
            assert time.monotonic() < deadline, server.output()
            time.sleep(0.2)
        _wait_logged(server, f"(unix:@{name})")
    finally:
        server.stop()


@pytest.mark.parametrize("path", [
    "/" + "s" * 100,
    pytest.param("/@" + "s" * 100, marks=pytest.mark.skipif(
        platform.system() != "Linux",
        reason="abstract unix sockets are Linux-only")),
])
def test_unix_socket_path_too_long(tmp_path: Path, path: str) -> None:
    url = f"postgres://{path}?port=5432"
    name = path.replace("/@", "@") + "/.s.PGSQL.5432"
    server = _Server(tmp_path / "data", url)
    try:
        assert server.proc.wait(timeout=60) != 0, server.output()
        assert (f"unix socket path '{name}' in endpoint '{url}' is too long"
                in server.output()), server.output()
    finally:
        server.stop()


def test_unknown_unix_socket_group(tmp_path: Path, socket_dir: Path) -> None:
    server = _Server(tmp_path / "data",
                     f"postgres://{socket_dir / 'sdb.sock'}"
                     "?group=sdb_no_such_group")
    try:
        assert server.proc.wait(timeout=60) != 0, server.output()
        assert ("cannot find group 'sdb_no_such_group'"
                in server.output()), server.output()
    finally:
        server.stop()


@pytest.mark.parametrize(("listen", "message"), [
    ("postgres://127.0.0.1:{port}?proxy_from=10.0.0.0/8",
     "'proxy_from' needs proxy_protocol in endpoint"),
    ("postgres://127.0.0.1:{port}?proxy_protocol=require",
     "needs proxy_from: the addresses of the proxies trusted to send a "
     "client's address"),
    ("postgres://127.0.0.1:{port}?proxy_protocol=require&proxy_from=nowhere",
     "invalid proxy_from in endpoint"),
    ("postgres://{socket_dir}?proxy_protocol=optional&proxy_from=10.0.0.1",
     "'proxy_from' is not valid on a unix endpoint"),
])
def test_a_proxy_listener_without_trusted_proxies_is_refused(
        tmp_path: Path, socket_dir: Path, listen: str, message: str) -> None:
    reserved = reserve_port()
    server = _Server(tmp_path / "data",
                     listen.format(port=reserved.getsockname()[1],
                                   socket_dir=socket_dir))
    try:
        assert server.proc.wait(timeout=60) != 0, server.output()
        assert message in server.output(), server.output()
    finally:
        server.stop()
        reserved.close()


@pytest.mark.parametrize("port", ["0", "65536", "70000"])
def test_unix_socket_port_out_of_range(tmp_path: Path, socket_dir: Path,
                                       port: str) -> None:
    server = _Server(tmp_path / "data",
                     f"postgres://{socket_dir}?port={port}")
    try:
        assert server.proc.wait(timeout=60) != 0, server.output()
        assert f"invalid port '{port}'" in server.output(), server.output()
        assert not list(socket_dir.iterdir()), server.output()
    finally:
        server.stop()


def test_cleartext_password_on_a_unix_socket(tmp_path: Path,
                                             socket_dir: Path) -> None:
    server = _Server(tmp_path / "data", f"postgres://{socket_dir}?port=5432")

    def connect(**kwargs) -> psycopg.Connection:
        return psycopg.connect(host=str(socket_dir), port=5432,
                               dbname="postgres", **kwargs)

    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                admin = connect(user="postgres", autocommit=True)
                break
            except psycopg.OperationalError:
                assert (server.proc.poll() is None
                        and time.monotonic() < deadline), server.output()
                time.sleep(0.2)
        with admin:
            admin.execute("CREATE ROLE cleartext_login LOGIN PASSWORD 'secret'")
            admin.execute("SET hba = 'local all cleartext_login password'")
        try:
            with connect(user="cleartext_login", password="secret") as conn:
                assert conn.execute("SELECT current_user").fetchone() == (
                    "cleartext_login",)
        except psycopg.OperationalError as error:
            pytest.fail(f"{error}\n{server.output()}")
    finally:
        server.stop()


def _scram_attempt(port: int, user: str,
                   password: str | None = None) -> tuple[str, str]:
    sock = socket.create_connection(("127.0.0.1", port))

    def recv_exact(n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise EOFError("connection closed")
            buf += chunk
        return buf

    def read_msg() -> tuple[bytes, bytes]:
        t = recv_exact(1)
        (ln,) = struct.unpack("!I", recv_exact(4))
        return t, recv_exact(ln - 4)

    def send(t: bytes, payload: bytes) -> None:
        sock.sendall(t + struct.pack("!I", len(payload) + 4) + payload)

    try:
        params = b"user\0" + user.encode() + b"\0database\0postgres\0\0"
        sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)
        t, body = read_msg()
        assert (t, struct.unpack("!I", body[:4])[0]) == (b"R", 10), (user, t,
                                                                     body)
        first = b"n,,n=,r=probenonce"
        send(b"p", b"SCRAM-SHA-256\0" + struct.pack("!i", len(first)) + first)
        t, body = read_msg()
        assert (t, struct.unpack("!I", body[:4])[0]) == (b"R", 11), (user, t,
                                                                     body)
        server_first = body[4:].decode()
        fields = dict(part.split("=", 1) for part in server_first.split(","))
        without_proof = f"c=biws,r={fields['r']}"
        proof = bytes(32)
        if password is not None:
            salted = hashlib.pbkdf2_hmac("sha256", password.encode(),
                                         base64.b64decode(fields["s"]),
                                         int(fields["i"]))
            client_key = hmac.new(salted, b"Client Key", "sha256").digest()
            message = f"n=,r=probenonce,{server_first},{without_proof}"
            signature = hmac.new(hashlib.sha256(client_key).digest(),
                                 message.encode(), "sha256").digest()
            proof = bytes(a ^ b for a, b in zip(client_key, signature))
        send(b"p", f"{without_proof},p={base64.b64encode(proof).decode()}"
             .encode())
        t, body = read_msg()
        if t == b"R":
            return fields["s"], f"R{struct.unpack('!I', body[:4])[0]}"
        assert t == b"E", (user, t, body)
        codes = {chr(f[0]): f[1:].decode() for f in body.split(b"\0") if f}
        return fields["s"], codes["C"]
    finally:
        sock.close()


def test_scram_hides_which_roles_exist(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    users = ("probe_pw", "probe_nopw", "probe_md5", "probe_missing",
             "probe_other_missing")
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as admin:
            admin.execute("CREATE ROLE probe_pw LOGIN PASSWORD 'probe_secret'")
            admin.execute("CREATE ROLE probe_nopw LOGIN")
            admin.execute("CREATE ROLE probe_md5 LOGIN "
                          "PASSWORD 'md5c0f3ed6e0bd5c24ab7cd2e0a14b9be3f'")
        attempts = {user: _scram_attempt(server.port, user) for user in users}
        assert {code for _, code in attempts.values()} == {"28P01"}, attempts
        assert len({salt for salt, _ in attempts.values()}) == len(users), (
            attempts)
        for user in users:
            assert _scram_attempt(server.port, user) == attempts[user]
    finally:
        server.stop()

    restarted = _Server(datadir)
    try:
        assert restarted.wait_ready(), restarted.output()
        for user in users:
            assert _scram_attempt(restarted.port, user) == attempts[user]
    finally:
        restarted.stop()


def test_an_expired_password_fails_before_the_server_proves_it(
        tmp_path: Path) -> None:
    server = _Server(tmp_path / "data")
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as admin:
            admin.execute("CREATE ROLE probe_valid LOGIN "
                          "PASSWORD 'probe_secret'")
            admin.execute("CREATE ROLE probe_expired LOGIN "
                          "PASSWORD 'probe_secret' VALID UNTIL '2000-01-01'")
        assert _scram_attempt(server.port, "probe_valid",
                              "probe_secret")[1] == "R12"
        right = _scram_attempt(server.port, "probe_expired", "probe_secret")
        assert right[1] == "28P01", right
        assert _scram_attempt(server.port, "probe_expired", "wrong") == right
    finally:
        server.stop()


def test_a_broken_pg_hba_conf_stops_the_server(tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    server = _Server(datadir)
    try:
        assert server.wait_ready(), server.output()
    finally:
        server.stop()
    (datadir / "pg_hba.conf").write_text(
        "host all all 0.0.0.0/0 no-such-method\n")
    broken = _Server(datadir)
    try:
        assert broken.proc.wait(timeout=60) != 0, broken.output()
        assert "invalid authentication method" in broken.output(), (
            broken.output())
    finally:
        broken.stop()


def test_startup_parameters_on_a_unix_socket(tmp_path: Path,
                                             socket_dir: Path) -> None:
    server = _Server(tmp_path / "data", f"postgres://{socket_dir}?port=5432")
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                conn = psycopg.connect(
                    host=str(socket_dir), port=5432, user="postgres",
                    dbname="postgres", application_name="unix_startup",
                    options="-c statement_timeout=5s")
                break
            except psycopg.OperationalError:
                assert (server.proc.poll() is None
                        and time.monotonic() < deadline), server.output()
                time.sleep(0.2)
        with conn:
            assert conn.execute(
                "SELECT current_setting('application_name'), "
                "current_setting('statement_timeout')").fetchone() == (
                    "unix_startup", "5s")
    finally:
        server.stop()


def test_copy_and_binds_on_a_unix_socket_and_over_tls(tmp_path: Path,
                                                       socket_dir: Path) -> None:
    pem = Path(__file__).resolve().parents[3] / "resources" / "ca.pem"
    reserved = reserve_port()
    tls_port = reserved.getsockname()[1]
    server = _Server(tmp_path / "data",
                     f"postgres://{socket_dir}?port=5432,"
                     f"postgres://127.0.0.1:{tls_port}?sslmode=require"
                     f"&cert={pem}&key={pem}")
    targets = [{"host": str(socket_dir), "port": 5432},
               {"host": "127.0.0.1", "port": tls_port, "sslmode": "require"}]
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                psycopg.connect(user="postgres", dbname="postgres",
                                **targets[0]).close()
                break
            except psycopg.OperationalError:
                assert (server.proc.poll() is None
                        and time.monotonic() < deadline), server.output()
                time.sleep(0.2)
        _wait_listening(server, tls_port)
        for k, target in enumerate(targets):
            with psycopg.connect(user="postgres", dbname="postgres",
                                 autocommit=True, **target) as conn:
                table = f"transport_copy_{k}"
                conn.execute(f"CREATE TABLE {table} (x INT, label TEXT)")
                with conn.cursor() as cur:
                    with cur.copy(f"COPY {table} FROM STDIN") as cp:
                        cp.write(b"1\tone\n")
                        time.sleep(0.2)
                        cp.write(b"2\ttwo\n")
                    cur.execute(f"SELECT count(*), sum(x) FROM {table}")
                    assert cur.fetchone() == (2, 3)
                    cur.execute("SELECT %b::numeric + 1", [Decimal("1.5")])
                    assert cur.fetchone() == (Decimal("2.5"),)
    finally:
        server.stop()
        reserved.close()


def _qemu_x86_64() -> str | None:
    if platform.machine() != "x86_64":
        return None
    return shutil.which("qemu-x86_64") or shutil.which("qemu-x86_64-static")


@pytest.mark.skipif(_qemu_x86_64() is None,
                    reason="needs qemu-x86_64 on an x86-64 host")
@pytest.mark.parametrize(("cpu", "missing"), [
    ("Haswell-noTSX,-f16c", "F16C"),
    ("Nehalem", "PCLMULQDQ AES XSAVE AVX AVX2 BMI1 BMI2 F16C FMA LZCNT MOVBE"),
])
def test_cpu_without_the_build_baseline(tmp_path: Path, cpu: str,
                                        missing: str) -> None:
    datadir = tmp_path / "data"
    result = subprocess.run(
        [_qemu_x86_64(), "-cpu", cpu, SERENED_BIN, str(datadir)],
        capture_output=True, text=True, timeout=60)
    assert result.returncode == 1, result
    assert result.stderr == (
        f"serened cannot run on this CPU: it lacks {missing}\n"), result.stderr
    assert not datadir.exists()


@pytest.mark.parametrize("flags, error", [
    (["--log_storage=file", "--log_path=s3://bucket/log.csv"],
     "Cannot log to 's3://bucket/log.csv': log files must be on a local disk"),
    (["--log_storage=file"], "The 'file' log storage needs a path"),
    (["--log_storage=nowhere"], "Log storage 'nowhere' is not yet registered"),
])
def test_a_log_that_cannot_be_set_up_stops_the_start(
        tmp_path: Path, flags: list[str], error: str) -> None:
    result = subprocess.run(
        [SERENED_BIN, str(tmp_path / "data"), *flags,
         "--listen=postgres://127.0.0.1:1"],
        capture_output=True, text=True, timeout=60)
    assert result.returncode == 1, result
    assert error in result.stderr, result
