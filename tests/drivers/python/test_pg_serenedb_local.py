"""PostgreSQL that starts SereneDB itself: a foreign server without a host is all it takes, and SereneDB
runs, keeps its copies and goes away together with it."""

from __future__ import annotations

import copy
import os
import re
import signal
import subprocess
import time
from pathlib import Path
from typing import Callable, Iterator

import psycopg
import pytest
from pg_serenedb_harness import LOCAL_SECTION, PAGE, Postgres, Rows, Session, reserve_port, rows

TABLES = """
    CREATE TABLE customers (id int PRIMARY KEY, country text);
    CREATE TABLE orders (id bigint PRIMARY KEY, customer int, amount numeric(12, 2));
    INSERT INTO customers SELECT i, (ARRAY['DE', 'FR', NULL])[i % 3 + 1] FROM generate_series(1, 300) i;
    INSERT INTO orders SELECT i, i % 300 + 1, i / 4.0 FROM generate_series(1, 3000) i"""

SERVER = "CREATE SERVER serenedb FOREIGN DATA WRAPPER postgres_fdw"
INDEXES = "CREATE INDEX ON customers USING inverted (id, country); CREATE INDEX ON orders USING inverted (id) INCLUDE (customer, amount)"
TOTAL = "SELECT country, count(*), sum(amount) FROM orders JOIN customers c ON c.id = customer GROUP BY country"


def _until(done: Callable[[], object], seconds: float = 60) -> None:
    deadline = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < deadline
        time.sleep(0.1)


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Postgres]:
    server = Postgres(tmp_path_factory.mktemp("local"))
    try:
        server.init()
        server.start()
        yield server
    finally:
        server.close()


@pytest.fixture
def postgres(server: Postgres) -> Iterator[Postgres]:
    yield server
    admin = server.session("postgres")
    databases = [name.decode() for (name,) in admin.run("SELECT datname FROM pg_database WHERE oid >= 16384")]
    for database in databases:
        server.session(database).run("DROP SERVER IF EXISTS serenedb CASCADE")
    _until(lambda: not _running(server) and not _slots(admin))
    _until(lambda: not _directory(server).exists() or not list(_directory(server).iterdir()))
    for database in databases:
        admin.run(f"DROP DATABASE {database} WITH (FORCE)")


def _answers(postgres: Postgres) -> bool:
    try:
        postgres.postgres("postgres").close()
        return True
    except psycopg.OperationalError:
        return False


def _database(postgres: Postgres, name: str) -> Session:
    postgres.session("postgres").run(f"CREATE DATABASE {name}")
    session = postgres.session(name)
    session.run(f"{TABLES}; CREATE EXTENSION pg_serenedb CASCADE")
    return session


def _copied(postgres: Postgres, name: str) -> Session:
    session = _database(postgres, name)
    session.run(SERVER)
    session.run(INDEXES)
    _until(lambda: session.same(TOTAL) == "SereneDB")
    return session


def _option(session: Session, name: str) -> str:
    return session.conn.execute("SELECT option_value FROM pg_foreign_server, pg_options_to_table(srvoptions) "
                                "WHERE option_name = %s", (name,)).fetchone()[0]


def _on_serenedb(postgres: Postgres, session: Session, sql: str) -> Rows:
    with psycopg.connect(host=str(postgres.sockets), port=_option(session, "port"), user="postgres",
                         dbname=session.conn.info.dbname, autocommit=True) as conn:
        return rows(conn, sql)


def _directory(postgres: Postgres) -> Path:
    return postgres.data.with_name("postgres_serenedb")


def _running(postgres: Postgres) -> dict[str, int]:
    lines = subprocess.check_output(["ps", "-ww", "-eo", "pid=,args="], text=True).splitlines()
    found = (re.match(rf"\s*(\d+) serened {_directory(postgres)}/(\S+) ", line) for line in lines)
    return {match[2]: int(match[1]) for match in found if match}


def _name(session: Session) -> str:
    return session.run("SELECT format('serenedb_%s_%s', d.oid, s.oid) FROM pg_database d, pg_foreign_server s "
                       "WHERE datname = current_database()")[0][0].decode()


def _slots(session: Session) -> list[str]:
    return [name.decode() for (name,) in session.run("SELECT slot_name FROM pg_replication_slots")]


def _gone(postgres: Postgres, session: Session, name: str) -> bool:
    return (name not in _running(postgres) and name not in _slots(session)
            and not (_directory(postgres) / name).exists())


def test_three_statements(postgres: Postgres) -> None:
    session = _copied(postgres, "three")
    name = _name(session)
    assert name in _running(postgres)
    assert (_directory(postgres).stat().st_mode & 0o777, (_directory(postgres) / name).stat().st_mode & 0o777) == (0o700, 0o700)
    assert (postgres.sockets / f".s.PGSQL.{_option(session, 'port')}").stat().st_mode & 0o777 == 0o700
    session.run("INSERT INTO orders VALUES (5000, 1, 7.5)")
    _until(lambda: session.same(TOTAL) == "SereneDB")
    session.run("CREATE TABLE visits (id int PRIMARY KEY); INSERT INTO visits VALUES (1), (2)")
    session.run("CREATE INDEX ON visits USING inverted (id)")
    _until(lambda: session.same("SELECT count(*) FROM visits") == "SereneDB")


def test_the_documented_steps(postgres: Postgres) -> None:
    section = LOCAL_SECTION.search(PAGE.read_text())[0]
    postgres.session("postgres").run("CREATE DATABASE shop")
    session = postgres.session("shop")
    session.run(TABLES)
    session.run(re.search(r"```sql\n-- In PostgreSQL:\n(.*?)\n```", section, re.DOTALL)[1])
    _until(lambda: session.same(TOTAL) == "SereneDB")
    command = re.search(r"^psql -p 7890 (.*)$", section, re.MULTILINE)[1]
    assert subprocess.check_output(
        [postgres.bin / "psql", "-p", _option(session, "port"), *command.split(), "-Atc", "SELECT count(*) FROM orders"],
        env={**os.environ, "PGHOST": str(postgres.sockets)}, text=True) == "3000\n"


def test_killed(postgres: Postgres) -> None:
    session = _copied(postgres, "killed")
    pid = _running(postgres)[_name(session)]
    os.kill(pid, signal.SIGKILL)
    session.run("INSERT INTO orders VALUES (5000, 1, 7.5)")
    assert session.same(TOTAL).startswith("Postgres")
    _until(lambda: session.same(TOTAL) == "SereneDB")
    assert _running(postgres)[_name(session)] != pid


def test_worker_ends(postgres: Postgres) -> None:
    session = _copied(postgres, "ends")
    pid = _running(postgres)[_name(session)]
    session.run("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE backend_type = 'pg_serenedb'")
    _until(lambda: _running(postgres).get(_name(session), pid) != pid)
    _until(lambda: session.same(TOTAL) == "SereneDB")


def test_postgres_restarts(postgres: Postgres) -> None:
    session = _copied(postgres, "restarts")
    name = _name(session)
    for how in (signal.SIGINT, signal.SIGQUIT, signal.SIGKILL):
        assert name in _running(postgres)
        processes = ",".join(pid.decode() for (pid,) in session.run("SELECT pid FROM pg_stat_activity"))
        postgres.stop(how)
        _until(lambda: not _running(postgres), 15)
        _until(lambda: "postgres: " not in subprocess.run(["ps", "-ww", "-o", "args=", "-p", processes],
                                                          stdout=subprocess.PIPE, text=True).stdout, 15)
        postgres.start()
        session = postgres.session("restarts")
        _until(lambda: session.run(f"SELECT active FROM pg_replication_slots WHERE slot_name = '{name}'") == [(b"t",)])
        session.run("INSERT INTO orders SELECT max(id) + 1, 1, 7.5 FROM orders")
        _until(lambda: session.same(TOTAL) == "SereneDB")
    os.kill(postgres.postgres("postgres").info.backend_pid, signal.SIGKILL)
    with pytest.raises(psycopg.OperationalError):
        session.run("SELECT pg_sleep(60)")
    _until(lambda: _answers(postgres))
    session = postgres.session("restarts")
    _until(lambda: session.same(TOTAL) == "SereneDB")


def test_dropped(postgres: Postgres) -> None:
    session = _copied(postgres, "dropped")
    for change in ("DROP SERVER serenedb CASCADE", "ALTER SERVER serenedb OPTIONS (ADD host 'serenedb.example.com')",
                   "DROP EXTENSION pg_serenedb CASCADE"):
        name = _name(session)
        assert name in _running(postgres)
        session.run(change)
        _until(lambda: _gone(postgres, session, name), 15)
        if change.startswith("ALTER"):
            session.run("DROP SERVER serenedb CASCADE")
        if change.startswith("DROP EXTENSION"):
            return
        session.run(SERVER)
        _until(lambda: session.same(TOTAL) == "SereneDB")


def test_files_right_after_the_server(postgres: Postgres, tmp_path: Path) -> None:
    (tmp_path / "ads.csv").write_text("country,spend\nDE,1.5\nFR,2\n")
    session = _database(postgres, "files")
    session.run(SERVER)
    session.run("CREATE FOREIGN TABLE ads (country text, spend numeric(12, 2)) "
                f"SERVER serenedb OPTIONS (table_name '{tmp_path}/ads.csv')")
    assert session.run("SELECT * FROM ads ORDER BY country") == [(b"DE", b"1.50"), (b"FR", b"2.00")]


def test_a_search_right_after_the_server(postgres: Postgres) -> None:
    session = _database(postgres, "searched")
    session.run(SERVER)
    session.run("CREATE TEXT SEARCH DICTIONARY simple (TEMPLATE = serenedb, tokenizer = $$split_text(case := 'lower')$$)")
    session.run("CREATE INDEX ON customers USING inverted (id, country simple)")
    assert session.run("SELECT count(*) FROM customers WHERE country @@ 'de'") == [(b"100",)]


def test_a_tokenizer_that_reads_files(postgres: Postgres, tmp_path: Path) -> None:
    session = _database(postgres, "files")
    session.run(SERVER)
    (tmp_path / "words").write_text("de\n")
    session.run("CREATE ROLE writer LOGIN; GRANT CREATE ON SCHEMA public TO writer; CREATE ROLE reader LOGIN IN ROLE pg_read_server_files")
    session.run("GRANT CREATE ON SCHEMA public TO reader")
    tokenizer = f"split_text(case := 'lower') | remove_stopwords(stopwords_path := '{tmp_path}/words')"
    for user in ("writer", "reader"):
        connection = postgres.session("files", user)
        connection.run(f"CREATE TABLE {user}_words (id int PRIMARY KEY, w text); INSERT INTO {user}_words VALUES (1, 'DE'), (2, 'fr')")
        connection.run(f"CREATE TEXT SEARCH DICTIONARY {user}_plain (TEMPLATE = serenedb, tokenizer = 'split_text()')")
        connection.run(f"CREATE INDEX plain_{user} ON {user}_words USING inverted (w {user}_plain); DROP INDEX plain_{user}")
        connection.run(f"CREATE TEXT SEARCH DICTIONARY {user}_file (TEMPLATE = serenedb, tokenizer = $${tokenizer}$$)")
    for user in ("writer", "postgres"):
        with pytest.raises(psycopg.Error, match='permission denied to use option "stopwords_path"'):
            postgres.session("files", user).run("CREATE INDEX ON writer_words USING inverted (w writer_file)")
    connection = postgres.session("files", "reader")
    connection.run("CREATE INDEX ON reader_words USING inverted (w reader_file)")
    assert connection.run("SELECT id FROM reader_words WHERE w @@ 'fr'") == [(b"2",)]
    assert connection.run("SELECT id FROM reader_words WHERE w @@ 'de'") == []


def test_a_bad_value_stops_nothing(postgres: Postgres) -> None:
    session = _copied(postgres, "odd")
    session.run("SET pg_serenedb.max_wait = '200ms'")
    session.run("INSERT INTO orders VALUES (5000, 1, 'NaN'); INSERT INTO customers VALUES (301, 'IT')")
    _until(lambda: session.same("SELECT country, count(*) FROM customers GROUP BY country") == "SereneDB")
    _until(lambda: session.same("SELECT customer, count(*) FROM orders GROUP BY customer") == "SereneDB")
    assert session.same(TOTAL) == "column amount of table orders may hold values that SereneDB can't store"
    session.run("DELETE FROM orders WHERE amount = 'NaN'; DROP INDEX orders_id_customer_amount_idx")
    session.run("CREATE INDEX ON orders USING inverted (id) INCLUDE (customer, amount)")
    _until(lambda: session.same(TOTAL) == "SereneDB")


def test_a_broken_copy(postgres: Postgres) -> None:
    session = _copied(postgres, "broken")
    session.run("SET pg_serenedb.max_wait = '200ms'")
    _on_serenedb(postgres, session, "ALTER TABLE orders DROP COLUMN customer")
    session.run("INSERT INTO orders VALUES (5000, 1, 1); INSERT INTO customers VALUES (301, 'IT')")
    _until(lambda: session.same(TOTAL) == "SereneDB")


def test_a_table_that_cannot_be_copied(postgres: Postgres) -> None:
    session = _copied(postgres, "failing")
    session.run("CREATE TABLE codes (id int PRIMARY KEY, code text); INSERT INTO codes VALUES (1, '17')")
    session.run("CREATE TEXT SEARCH DICTIONARY numbers (TEMPLATE = serenedb, "
                "tokenizer = 'split_text() | filter_tokens(lambda t: CAST(t AS integer) > 0)')")
    session.run("CREATE INDEX ON codes USING inverted (code numbers)")
    _until(lambda: session.same("SELECT count(*) FROM codes") == "SereneDB")
    session.run("SET pg_serenedb.max_wait = '200ms'")
    session.run("INSERT INTO codes VALUES (2, 'none'); INSERT INTO customers VALUES (301, 'IT')")
    _until(lambda: "SereneDB couldn't copy the table; its log says why" in session.same("SELECT count(*) FROM codes"))
    _until(lambda: session.same("SELECT country, count(*) FROM customers GROUP BY country") == "SereneDB")
    session.run("INSERT INTO customers VALUES (302, 'IT')")
    _until(lambda: session.same("SELECT country, count(*) FROM customers GROUP BY country") == "SereneDB")


def test_the_log_is_not_kept_forever(postgres: Postgres) -> None:
    session = _copied(postgres, "limited")
    name = _name(session)
    session.run("SET pg_serenedb.max_wait = '200ms'")
    admin = postgres.session("postgres")
    admin.run("ALTER SYSTEM SET pg_serenedb.max_wal_keep_size = '1MB'")
    admin.run("ALTER SYSTEM SET pg_serenedb.serened = '/nothing'")
    admin.run("SELECT pg_reload_conf()")
    time.sleep(1.5)
    os.kill(_running(postgres)[name], signal.SIGKILL)
    session.run("CREATE TABLE filler AS SELECT i FROM generate_series(1, 100000) i; UPDATE orders SET amount = 1 WHERE id < 100")
    _until(lambda: name not in _slots(admin))
    assert session.same(TOTAL).startswith("Postgres (")
    admin.run("ALTER SYSTEM RESET pg_serenedb.max_wal_keep_size")
    admin.run("ALTER SYSTEM RESET pg_serenedb.serened")
    admin.run("SELECT pg_reload_conf()")
    _until(lambda: session.same(TOTAL) == "SereneDB")


def test_several_databases_at_once(postgres: Postgres) -> None:
    sessions = [_database(postgres, name) for name in ("first", "second", "third")]
    for session in sessions:
        session.run(SERVER)
    for session in sessions:
        session.run(INDEXES)
        session.run(f"DELETE FROM orders WHERE id = {session.conn.info.backend_pid % 1000 + 1}")
    for session in sessions:
        _until(lambda: session.same(TOTAL) == "SereneDB")
    assert len({_option(session, "port") for session in sessions}) == 3


def test_a_transaction(postgres: Postgres) -> None:
    session = _database(postgres, "together")
    admin = postgres.session("postgres")
    workers = "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pg_serenedb' AND datname = 'together'"
    for end in ("ROLLBACK", "COMMIT"):
        session.run("BEGIN")
        session.run(SERVER)
        session.run(INDEXES)
        name = _name(session)
        _until(lambda: admin.run(workers) == [(b"1",)])
        time.sleep(1)
        assert name not in _running(postgres)
        session.run(end)
        if end == "ROLLBACK":
            _until(lambda: admin.run(workers) == [(b"0",)])
            assert _gone(postgres, session, name)
    _until(lambda: session.same(TOTAL) == "SereneDB")


def test_dump_and_restore(postgres: Postgres) -> None:
    session = _copied(postgres, "dumped")
    server = ("-h", "127.0.0.1", "-p", str(postgres.port), "-U", "postgres")
    dump = subprocess.check_output([postgres.bin / "pg_dump", *server, "dumped"])
    session.run("CREATE DATABASE restored")
    subprocess.run([postgres.bin / "psql", *server, "-q", "-v", "ON_ERROR_STOP=1", "restored"], input=dump, check=True)
    restored = postgres.session("restored")
    restored.run("DELETE FROM orders WHERE id < 100")
    _until(lambda: restored.same(TOTAL) == "SereneDB")
    _until(lambda: session.same(TOTAL) == "SereneDB")
    assert _option(restored, "port") != _option(session, "port")
    restored.run("CREATE INDEX ON customers USING inverted (country)")
    _until(lambda: restored.same(TOTAL) == "SereneDB")
    assert restored.run("SELECT count(*) FROM pg_publication WHERE pubname ~ '^serenedb_'") == [(b"2",)]


def _set(session: Session, setting: str, value: str) -> None:
    session.run(f"ALTER SYSTEM SET {setting} = '{value}'")
    session.run("SELECT pg_reload_conf()")
    _until(lambda: session.run(f"SHOW {setting}") == [(value.encode(),)])


def test_settings(postgres: Postgres) -> None:
    session = _copied(postgres, "settings")
    limit = "SELECT current_setting('memory_limit')"
    assert _on_serenedb(postgres, session, limit) == [(b"1.0 GiB",)]
    _set(session, "pg_serenedb.memory_limit", "512MB")
    _until(lambda: _on_serenedb(postgres, session, limit) == [(b"512.0 MiB",)])
    _until(lambda: session.same(TOTAL) == "SereneDB")
    session.run("ALTER SYSTEM SET pg_serenedb.data_directory = '/'")
    for directory in ("serenedb", str(postgres.data), f"{postgres.data}/serenedb"):
        with pytest.raises(psycopg.errors.InvalidParameterValue):
            session.run(f"ALTER SYSTEM SET pg_serenedb.data_directory = '{directory}'")
    session.run("ALTER SYSTEM RESET ALL")
    session.run("SELECT pg_reload_conf()")


def test_refused(postgres: Postgres) -> None:
    session = _database(postgres, "refused")
    session.run("CREATE ROLE app LOGIN; GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO app")
    app = postgres.session("refused", "app")
    with pytest.raises(psycopg.errors.InsufficientPrivilege, match="only a superuser can have Postgres start SereneDB"):
        app.run(SERVER)
    app.run(f"{SERVER} OPTIONS (host 'serenedb.example.com', port '7890', dbname 'refused')")
    app.run("ALTER SERVER serenedb OPTIONS (DROP host)")
    assert app.run("SELECT count(*) FROM pg_stat_activity WHERE datname = 'refused' AND usename IS NULL") == [(b"0",)]
    session.run("DROP SERVER serenedb")
    _set(session, "pg_serenedb.serened", "nothing")
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState, match="can't find the program nothing"):
        session.run(SERVER)
    session.run("ALTER SYSTEM RESET pg_serenedb.serened")
    _set(session, "pg_serenedb.data_directory", "/proc/copies")
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState, match="can't create the directory /proc/copies"):
        session.run(SERVER)
    session.run("ALTER SYSTEM RESET pg_serenedb.data_directory")
    postgres.stop()
    postgres.start("shared_preload_libraries=")
    session = postgres.session("refused")
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState, match="isn't in shared_preload_libraries"):
        session.run(SERVER)
    postgres.stop()
    postgres.start()


def test_a_standby_is_promoted(postgres: Postgres, tmp_path: Path) -> None:
    session = _copied(postgres, "promoted")
    subprocess.run([postgres.bin / "pg_basebackup", "-h", "127.0.0.1", "-p", str(postgres.port), "-U", "postgres",
                    "-D", tmp_path / "postgres", "-R", "-c", "fast"], check=True)
    standby = copy.copy(postgres)
    standby.data = tmp_path / "postgres"
    standby.sockets = tmp_path
    with reserve_port() as reserved:
        standby.port = reserved.getsockname()[1]
        standby.start()
        try:
            other = standby.session("promoted")
            assert other.same(TOTAL) == "the server is a standby"
            assert not _running(standby)
            other.run("SELECT pg_promote()")
            other.run("DELETE FROM orders WHERE id < 100")
            _until(lambda: other.same(TOTAL) == "SereneDB")
            _until(lambda: session.same(TOTAL) == "SereneDB")
            assert _running(standby).keys() == {_name(session)}
        finally:
            standby.stop()


def test_a_build_without_it(tmp_path: Path) -> None:
    postgres = Postgres(tmp_path, "with_local=no")
    try:
        postgres.init()
        postgres.start()
        session = _database(postgres, "without")
        with pytest.raises(psycopg.errors.FeatureNotSupported, match="this build of pg_serenedb can't start SereneDB"):
            session.run(SERVER)
        session.run(f"{SERVER} OPTIONS (host 'serenedb.example.com')")
        assert session.same(TOTAL).startswith("table orders has no inverted index")
    finally:
        postgres.close()
