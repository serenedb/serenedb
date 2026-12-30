"""PostgreSQL with the extension pg_serenedb, alone or next to a serened that keeps a copy of its tables."""

from __future__ import annotations

import os
import re
import shutil
import signal
import subprocess
import time
from pathlib import Path

import psycopg
from serened import Serened, reserve_port  # type: ignore[import-untyped]

ROOT = Path(__file__).resolve().parents[3]
SERENED_BIN = os.environ.get("SDB_DRV_SERENED_BIN", str(ROOT / "build" / "bin" / "serened"))
PG_CONFIG = os.environ.get("SDB_DRV_PG_CONFIG", "pg_config")
SETTINGS = ("wal_level=logical", "fsync=off", "max_replication_slots=64", "max_wal_senders=64",
            "max_connections=300", "max_worker_processes=64", "shared_preload_libraries=pg_serenedb",
            "pg_serenedb.min_cost=0")

PAGE = ROOT / "docs/integrations/databases/pg-serenedb.md"
LOCAL_SECTION = re.compile(r"^## Let PostgreSQL start SereneDB .*?(?=^## )", re.DOTALL | re.MULTILINE)

Rows = list[tuple[bytes | None, ...]]


def _install(directory: Path, *variables: str) -> Path:
    installed = {name: Path(subprocess.check_output([PG_CONFIG, f"--{name}"], text=True).strip())
                 for name in ("bindir", "pkglibdir", "sharedir")}
    assert (installed["bindir"] / "postgres").exists(), (
        f"{PG_CONFIG} knows no PostgreSQL server: install one with its headers, or set SDB_DRV_PG_CONFIG")
    for path in installed.values():
        shutil.copytree(path, directory / path.relative_to("/"), dirs_exist_ok=True)
    source = directory / "pg_serenedb"
    shutil.copytree(ROOT / "pg_serenedb", source)
    subprocess.run(["make", "-s", "-C", source, "with_llvm=no", "COPT=-Werror", f"PG_CONFIG={PG_CONFIG}",
                    f"DESTDIR={directory}", *variables, "install"], check=True)
    return directory / installed["bindir"].relative_to("/")


def english() -> str:
    directory = Path(subprocess.check_output([PG_CONFIG, "--sharedir"], text=True).strip())
    stopwords = (directory / "tsearch_data/english.stop").read_text().split()
    return f"""CREATE TEXT SEARCH DICTIONARY english (TEMPLATE = serenedb, tokenizer = $$
        split_text(case := 'lower') | remove_stopwords({stopwords}) | stem_words('en') WITH (frequency, position, norm)$$)"""


def rows(conn: psycopg.Connection, sql: str) -> Rows:
    result = conn.execute(sql).pgresult
    assert result is not None
    return [tuple(result.get_value(row, column) for column in range(result.nfields))
            for row in range(result.ntuples)]


def index_of_all_columns(conn: psycopg.Connection, table: str) -> str:
    result = conn.execute("""
        SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum) FILTER (WHERE attnum = ANY (k.key)),
               string_agg(quote_ident(attname), ', ' ORDER BY attnum) FILTER (WHERE attnum <> ALL (k.key))
        FROM pg_attribute JOIN (SELECT indrelid, indkey::int2[] AS key FROM pg_index WHERE indisprimary) k ON indrelid = attrelid
        WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped""", (table,)).fetchone()
    assert result is not None and result[0], f"{table} has no primary key"
    included = f" INCLUDE ({result[1]})" if result[1] else ""
    return f"CREATE INDEX {table.split('.')[-1].strip(chr(34))}_all ON {table} USING inverted ({result[0]}){included}"


class Session:
    def __init__(self, conn: psycopg.Connection) -> None:
        self.conn = conn
        self.notes: list[str] = []
        conn.add_notice_handler(lambda note: self.notes.append(note.message_primary or ""))
        conn.execute("SET client_min_messages = debug1")

    def run(self, sql: str) -> Rows:
        return rows(self.conn, sql)

    def where(self, sql: str) -> str:
        self.notes.clear()
        plan = [line for (line,) in self.conn.execute(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF) " + sql)]
        for line in plan:
            if "Ran in: " in line:
                return line.split("Ran in: ")[1]
        reason = "the query runs in Postgres: "
        return next((note.removeprefix(reason) for note in self.notes if note.startswith(reason)), "not considered")

    def in_postgres(self, sql: str) -> Rows:
        self.run("SET pg_serenedb.enabled = off")
        try:
            return self.run(sql)
        finally:
            if self.conn.info.transaction_status != psycopg.pq.TransactionStatus.INERROR:
                self.run("RESET pg_serenedb.enabled")

    def same(self, sql: str) -> str:
        where = self.where(sql)
        got, want = self.run(sql), self.in_postgres(sql)
        if not re.search(r"ORDER BY [^()]*$", sql):
            got, want = sorted(got, key=repr), sorted(want, key=repr)
        assert got == want, f"{sql}\nran in: {where}"
        return where


class Postgres:
    def __init__(self, directory: Path, *variables: str) -> None:
        self.bin = _install(directory, *variables)
        self.data = directory / "postgres"
        self.sockets = directory / "sockets"
        self.log = open(directory / "postgres.log", "ab")
        self._reserved = reserve_port()
        self.port = self._reserved.getsockname()[1]
        self.process: subprocess.Popen[bytes] | None = None

    def init(self) -> None:
        self.sockets.mkdir()
        subprocess.run([self.bin / "initdb", "-D", self.data, "-U", "postgres", "-A", "trust", "-E", "UTF8",
                        "--locale-provider=icu", "--icu-locale=en-US", "--no-sync"], check=True, stdout=self.log, stderr=self.log)

    def start(self, *settings: str) -> None:
        options = [option for setting in (*SETTINGS, *settings) for option in ("-c", setting)]
        self.process = subprocess.Popen(
            [self.bin / "postgres", "-D", self.data, "-h", "127.0.0.1", "-k", self.sockets, "-p", str(self.port), *options],
            env={**os.environ, "PGHOST": str(self.sockets), "PATH": f"{Path(SERENED_BIN).resolve().parent}:{os.environ['PATH']}"},
            stdout=self.log, stderr=self.log)
        deadline = time.monotonic() + 60
        while True:
            try:
                return self.postgres("postgres").close()
            except psycopg.OperationalError:
                assert self.process.poll() is None and time.monotonic() < deadline, "PostgreSQL did not start"
                time.sleep(0.1)

    def stop(self, how: signal.Signals = signal.SIGINT) -> None:
        if self.process:
            self.process.send_signal(how)
            self.process.wait(60)
            self.process = None

    def close(self) -> None:
        self.stop()
        self._reserved.close()
        self.log.close()

    def postgres(self, database: str, user: str = "postgres") -> psycopg.Connection:
        return psycopg.connect(f"host=127.0.0.1 port={self.port} user={user} dbname={database}", autocommit=True,
                               prepare_threshold=None)

    def session(self, database: str, user: str = "postgres") -> Session:
        return Session(self.postgres(database, user))


class Servers(Postgres):
    def __init__(self, directory: Path) -> None:
        super().__init__(directory)
        self.serenedb = Serened(SERENED_BIN, datadir_root=str(directory), log_path=str(directory / "serened.log"))

    def start(self, *settings: str) -> None:
        self.serenedb.start()
        self.init()
        super().start(*settings)

    def close(self) -> None:
        super().close()
        self.serenedb.stop()

    def on_serenedb(self, database: str, sql: str) -> Rows:
        with psycopg.connect(self.serenedb.dsn(database), autocommit=True) as conn:
            return rows(conn, sql)

    def create(self, database: str, tables: str, indexed: str = "", options: str = "", before: str = "SELECT 1") -> None:
        with self.postgres("postgres") as conn:
            conn.execute(f"CREATE DATABASE {database} {options}")
        self.on_serenedb("postgres", f"CREATE DATABASE {database}")
        self.on_serenedb(database, before)
        with self.postgres(database) as conn:
            conn.execute(f"""
                CREATE EXTENSION pg_serenedb CASCADE;
                ALTER DATABASE {database} SET pg_serenedb.slot_name = '{database}';
                ALTER DATABASE {database} SET pg_serenedb.max_wait = '60s';
                CREATE SERVER serenedb FOREIGN DATA WRAPPER postgres_fdw
                  OPTIONS (host '127.0.0.1', port '{self.serenedb.port}', dbname '{database}', connect_timeout '60');
                CREATE USER MAPPING FOR postgres SERVER serenedb OPTIONS (user 'postgres');
                CREATE PUBLICATION serenedb""")
        self.subscribe(database)
        with self.postgres(database) as conn:
            conn.execute(tables)
            if indexed == "*":
                indexed = " ".join(name for (name,) in conn.execute(
                    "SELECT format('%s.%I', relnamespace::regnamespace, relname) FROM pg_class JOIN pg_index ON indrelid = pg_class.oid AND indisprimary "
                    "WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'"))
            for table in indexed.split():
                conn.execute(index_of_all_columns(conn, table))

    def subscribe(self, database: str, options: str = "copy_data = true") -> None:
        self.on_serenedb(database, f"""
            CREATE SUBSCRIPTION serenedb
            CONNECTION 'host=127.0.0.1 port={self.port} dbname={database} user=postgres' PUBLICATION serenedb
            WITH ({options}, slot_name = '{database}')""")
