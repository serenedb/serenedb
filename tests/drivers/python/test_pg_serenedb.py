"""The PostgreSQL extension pg_serenedb: which queries run in SereneDB, and that they return what
PostgreSQL returns, whatever happens to the tables, the publication and SereneDB in between."""

from __future__ import annotations

import contextlib
import re
import socket
import threading
import time
from pathlib import Path
from typing import Iterator

import psycopg
import pytest
from pg_serenedb_harness import index_of_all_columns, LOCAL_SECTION, PAGE, Servers, Session

TABLES = """
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
    CREATE TABLE customers (id int PRIMARY KEY, name text NOT NULL, code char(5), country varchar(20), born date,
                            mood mood, token bytea);
    CREATE TABLE orders (id bigint PRIMARY KEY, customer int REFERENCES customers ON DELETE CASCADE,
                         amount numeric(12, 2), weight float8, placed timestamptz, took interval, note text);
    CREATE TABLE visits (day date, customer int, pages int, PRIMARY KEY (day, customer)) PARTITION BY RANGE (day);
    CREATE TABLE visits_1 PARTITION OF visits FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
    CREATE TABLE visits_2 PARTITION OF visits FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
    CREATE TABLE secrets (id int PRIMARY KEY);
    INSERT INTO customers
      SELECT i, (ARRAY['anna', 'Bert', 'çelik', 'Émile', 'zoë', 'Ömer', ''])[i % 7 + 1] || i, 'c' || i % 90,
             (ARRAY['DE', 'FR', NULL])[i % 3 + 1],
             CASE i % 50 WHEN 0 THEN '0044-03-15 BC' WHEN 1 THEN 'infinity' WHEN 2 THEN NULL
               ELSE date '1990-01-01' + i END,
             (ARRAY['sad', 'ok', 'happy'])[i % 3 + 1]::mood, decode(md5(i::text), 'hex')
      FROM generate_series(1, 300) i;
    INSERT INTO orders
      SELECT i, i % 300 + 1, (i * 7919 % 100000) / 100.0, i / 4.0, '2026-01-01 00:00+00'::timestamptz + i * interval
             '37 minutes', i % 90 * interval '1 minute', CASE WHEN i % 5 > 0 THEN 'note ' || i % 11 END
      FROM generate_series(1, 3000) i;
    INSERT INTO visits SELECT date '2026-01-01' + i % 59, i, i % 13 FROM generate_series(1, 400) i"""

ORDERS = "SELECT count(*), sum(id), sum(amount) FROM orders"

IN_SERENEDB = (
    ORDERS,
    "SELECT * FROM orders",
    "SELECT o.*, c.name FROM orders o JOIN customers c ON c.id = o.customer WHERE o.amount > 900",
    "SELECT country, count(*), count(DISTINCT customer), avg(amount), max(placed) FROM orders "
    "JOIN customers c ON c.id = customer GROUP BY country HAVING count(*) > 5",
    "SELECT date_trunc('month', placed), extract(dow FROM placed), max(took) FROM orders GROUP BY 1, 2",
    "SELECT date_trunc('month', placed), sum(amount) FROM orders GROUP BY 1 ORDER BY 1 DESC LIMIT 2",
    "SELECT placed::date, sum(amount) FILTER (WHERE note LIKE 'note 1%') FROM orders GROUP BY 1",
    "SELECT id, rank() OVER (PARTITION BY customer ORDER BY amount DESC, id), "
    "sum(amount) OVER (PARTITION BY customer ORDER BY id) FROM orders",
    "SELECT country, mood, count(*) FROM customers GROUP BY ROLLUP (country, mood)",
    "SELECT born, count(*) FROM customers GROUP BY born",
    "SELECT min(born), max(born) FROM customers WHERE born < '0001-01-01'",
    "SELECT id, born FROM customers ORDER BY born DESC, id LIMIT 10",
    "SELECT id, born FROM customers ORDER BY born DESC NULLS LAST, id LIMIT 10",
    "SELECT id, born FROM customers ORDER BY born, id DESC LIMIT 300",
    "SELECT id, born FROM customers ORDER BY born NULLS FIRST, id LIMIT 10",
    "SELECT id, rank() OVER (ORDER BY born DESC), first_value(id) OVER (ORDER BY born DESC, id) FROM customers",
    "SELECT array_agg(born ORDER BY born DESC, id) FROM customers",
    "SELECT name FROM customers ORDER BY name, id LIMIT 10 OFFSET 5",
    "SELECT name FROM customers ORDER BY name DESC, id",
    "SELECT name FROM customers WHERE name COLLATE \"C\" < 'b' ORDER BY name COLLATE \"C\"",
    "SELECT md5(name), mood < 'ok' FROM customers WHERE id < 20",
    "SELECT count(*) FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders WHERE customer = c.id AND amount > 990)",
    "SELECT count(*) FROM customers WHERE id NOT IN (SELECT customer FROM orders WHERE amount > 990)",
    "SELECT c.id, (SELECT sum(amount) FROM orders WHERE customer = c.id) FROM customers c WHERE c.id < 30",
    "SELECT c.id, last.id FROM customers c LEFT JOIN LATERAL (SELECT id FROM orders WHERE customer = c.id "
    "ORDER BY placed DESC, id LIMIT 1) last ON true",
    "WITH best AS (SELECT customer, sum(amount) AS total FROM orders GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5) "
    "SELECT name, total FROM best JOIN customers ON id = customer",
    "SELECT id FROM orders WHERE amount > 990 UNION SELECT id FROM customers EXCEPT SELECT customer FROM visits",
    "SELECT CASE WHEN amount > 500 THEN 'big' ELSE coalesce(note, 'none') END, count(*) FROM orders GROUP BY 1",
    "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY weight), sum(weight) FROM orders",
    "SELECT day, sum(pages) FROM visits GROUP BY day",
    "SELECT count(*) FROM visits_1",
    "SELECT day, count(o.id), count(v.pages) FROM visits v FULL JOIN orders o USING (customer) GROUP BY day",
    "SELECT x, y, count(*) FROM (VALUES (1, 'a'), (2, NULL)) v(x, y) JOIN orders ON customer = x GROUP BY x, y",
    "SELECT g, count(o.id) FROM generate_series(0, 10) g LEFT JOIN orders o ON o.customer = g GROUP BY g",
    "SELECT string_agg(country, ',' ORDER BY id), array_agg(id ORDER BY id) FROM customers WHERE id < 9",
    "SELECT count(*) FROM orders WHERE placed + interval '30 days' > '2026-02-10' AND placed - interval '3 hours' < "
    "'2026-03-10'",
    "SELECT count(*), max(coalesce(1, id, 1 / 0)) FROM orders WHERE id < 0 OR NOT (false AND id > 1 / 0)",
    "SELECT id, n FROM orders, (SELECT CASE WHEN false THEN count(*) ELSE 5 END AS n FROM customers) c WHERE id < 9",
    "SELECT (SELECT count(*) FROM orders), (SELECT max(id) FROM customers), EXISTS (SELECT 1 FROM orders WHERE id < 0)",
    "SELECT 1 FROM orders WHERE amount > 990",
)

IN_POSTGRES = (
    ("SELECT id FROM customers WHERE code = 'c7'", "column code has type character(5)"),
    ("SELECT count(*) FROM secrets", "table secrets has no inverted index"),
    ("SELECT count(*) FROM orders JOIN secrets USING (id)", "table secrets has no inverted index"),
    ("SELECT count(*) FROM orders WHERE note ~ '1$'", "textregexeq(text,text)"),
    ("SELECT max(name) FROM customers", "max(text)"),
    ("SELECT max(placed - interval '1 month 1 day') FROM orders", "timestamptz_mi_interval"),
    ("SELECT max(placed + took) FROM orders", "timestamptz_pl_interval"),
    ("SELECT max(ctid) FROM orders", "whole rows or system columns"),
    ("SELECT id FROM orders FOR UPDATE", "it changes or locks rows"),
    ("SELECT count(random()) FROM orders", "it calls a volatile function"),
    ("SELECT max((id || '-02-03')::date) FROM customers WHERE id < 13", "a cast from text to date"),
    ("SELECT placed AT TIME ZONE 'UTC+3', count(*) FROM orders GROUP BY 1", "timezone(text,timestamp with time zone)"),
    ("SELECT placed AT TIME ZONE 'EST', count(*) FROM orders GROUP BY 1", "timezone(text,timestamp with time zone)"),
    ("SELECT max(placed AT TIME ZONE country) FROM orders JOIN customers c ON c.id = customer WHERE country IS NULL",
     "timezone(text,timestamp with time zone)"),
    ("SELECT date_trunc('day', placed, 'GMT-3'), count(*) FROM orders GROUP BY 1", "it calls date_trunc"),
    ("SELECT count(*) FROM orders TABLESAMPLE system (100)", "it reads a sample"),
    ("SELECT rank() OVER (ORDER BY mood) FROM customers", "type mood sorts differently"),
    ("SELECT count(*) FROM orders, (SELECT 1 / 0) x", "division by zero"),
    ("SELECT count(*) FROM orders WHERE false AND EXISTS (SELECT 1 FROM customers WHERE id > 1 / 0)", "division by zero"),
)

PRINTED = "SELECT string_agg({}::text, ',' ORDER BY id) FROM {} WHERE id % 50 > 0"
FORMATS = (
    ("DateStyle = 'German'", PRINTED.format("born", "customers")),
    ("DateStyle = 'SQL, DMY'", "SELECT string_agg(concat(customer, day), ',' ORDER BY customer) FROM visits"),
    ("DateStyle = 'Postgres'", PRINTED.format("placed", "orders")),
    ("IntervalStyle = 'iso_8601'", PRINTED.format("took", "orders")),
    ("extra_float_digits = 0", PRINTED.format("(weight / 3)", "orders")),
    ("bytea_output = 'escape'", PRINTED.format("token", "customers")),
    ("timezone = 'Europe/Berlin'", "SELECT max(placed - '2026-01-01 00:00+00') FROM orders"),
)

STORED = (
    ("integer_division = off", "SELECT id / 7, count(*) FROM orders GROUP BY 1"),
    ("integer_overflow = wrap", "SELECT sum(id * 2) FROM orders"),
    ("default_collation = 'nocase'", "SELECT count(*) FROM customers WHERE name = 'ANNA7' OR name = 'anna7'"),
    ("default_order = 'descending'", "SELECT array_agg(id ORDER BY id), min(id) FROM customers"),
    ("default_null_order = 'nulls_first'", "SELECT id, rank() OVER (ORDER BY born) FROM customers"),
    ('"Calendar" = \'japanese\'', "SELECT extract(year FROM placed), count(*) FROM orders GROUP BY 1"),
    ("extra_float_digits = -5", PRINTED.format("(weight / 3)", "orders")),
    ("bytea_output = 'escape'", PRINTED.format("token", "customers")),
    ("search_path = public, pg_catalog", "SELECT sum(length(name)) FROM customers"),
)

CHANGES = (
    ("a column with a default", "DROP INDEX orders_all; ALTER TABLE orders ADD COLUMN added int DEFAULT 5"),
    ("a column changes its type", "DROP INDEX orders_all; ALTER TABLE orders ALTER COLUMN customer TYPE bigint"),
    ("the same type with other values", "DROP INDEX orders_all; ALTER TABLE orders ALTER COLUMN note TYPE text USING upper(note)"),
    ("a column gets another name", "ALTER TABLE orders RENAME COLUMN note TO remark"),
    ("a column is dropped", "ALTER TABLE orders DROP COLUMN weight CASCADE"),
    ("renamed, changed and renamed back",
     "ALTER TABLE orders RENAME TO other; UPDATE other SET amount = 1 WHERE id < 50; ALTER TABLE other RENAME TO orders"),
    ("two tables swap their names",
     "ALTER TABLE orders RENAME TO other; CREATE TABLE orders (LIKE other INCLUDING ALL); "
     "INSERT INTO orders SELECT * FROM other WHERE id < 100"),
    ("dropped and created again",
     "DROP TABLE orders; CREATE TABLE orders (id bigint PRIMARY KEY, customer int, amount numeric(12, 2)); "
     "INSERT INTO orders VALUES (1, 1, 1), (2, 1, 2.5)"),
    ("without an index while it changes", "DROP INDEX IF EXISTS orders_all; DELETE FROM orders WHERE id < 2"),
    ("truncated", "TRUNCATE orders"),
    ("a value of an enum gets another name", "ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'"),
    ("a new value of an enum", "ALTER TYPE mood ADD VALUE 'new'"),
    ("a new partition",
     "CREATE TABLE visits_3 PARTITION OF visits FOR VALUES FROM ('2026-03-01') TO ('2026-04-01'); "
     "INSERT INTO visits VALUES ('2026-03-05', 1, 1000)"),
    ("a partition is changed while detached",
     "ALTER TABLE visits DETACH PARTITION visits_1; UPDATE visits_1 SET pages = 100; "
     "ALTER TABLE visits ATTACH PARTITION visits_1 FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')"),
    ("a cascade", "DELETE FROM customers WHERE id < 20"),
)


AFTER = (ORDERS, "SELECT * FROM orders", "SELECT mood, count(*) FROM customers GROUP BY mood",
         "SELECT day, sum(pages) FROM visits GROUP BY day")


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    servers = Servers(tmp_path_factory.mktemp("pg_serenedb"))
    try:
        servers.start()
        yield servers
    finally:
        servers.close()


def _database(servers: Servers, name: str, options: str = "") -> Session:
    servers.create(name, TABLES, "customers orders visits", options)
    return servers.session(name)


def _index(session: Session) -> None:
    for (table,) in session.run("""
            SELECT relname FROM pg_class t WHERE relname IN ('customers', 'orders', 'visits') AND NOT EXISTS (
              SELECT FROM pg_index JOIN pg_class i ON i.oid = indexrelid JOIN pg_am a ON a.oid = relam
              WHERE indrelid = t.oid AND amname = 'inverted')"""):
        session.run("DROP INDEX IF EXISTS orders_all")
        session.run(index_of_all_columns(session.conn, table.decode()))


def _wait_until(session: Session, where: str) -> None:
    deadline = time.monotonic() + 60
    while session.same(ORDERS) != where:
        assert time.monotonic() < deadline
        time.sleep(0.1)


def _until_same(session: Session, sql: str) -> None:
    deadline = time.monotonic() + 60
    while session.same(sql) != "SereneDB":
        assert time.monotonic() < deadline
        time.sleep(0.1)


@pytest.fixture(scope="module")
def shared(servers: Servers) -> Session:
    return _database(servers, "shared")


@pytest.mark.parametrize("sql", IN_SERENEDB)
def test_a_query_runs_in_serenedb(shared: Session, sql: str) -> None:
    assert shared.same(sql) == "SereneDB"


@pytest.mark.parametrize("sql,reason", IN_POSTGRES)
def test_a_query_stays_in_postgres(shared: Session, sql: str, reason: str) -> None:
    assert reason in shared.same(sql)


def test_the_plan_shows_the_query(shared: Session) -> None:
    plan = shared.run("EXPLAIN (COSTS OFF) SELECT name, avg(id) FROM customers GROUP BY name ORDER BY name LIMIT 3")
    assert b"\n".join(line for (line,) in plan if line).decode() == """\
Custom Scan (SereneDB)
  Remote SQL:  SELECT name AS c1,
    sum(id) AS c2,
    count(id) AS c3
   FROM public.customers
  GROUP BY name
  Sorted in: Postgres"""


def test_a_query_below_the_cost_limit_stays(shared: Session) -> None:
    shared.run("SET pg_serenedb.min_cost = 1000000")
    assert shared.same(ORDERS) == "its estimated cost is below pg_serenedb.min_cost"
    shared.run("RESET pg_serenedb.min_cost")
    assert shared.same(ORDERS) == "SereneDB"


def test_text_sorted_by_bytes_is_sorted_in_serenedb(servers: Servers) -> None:
    session = _database(servers, "bytes", "LOCALE 'C.UTF-8' LOCALE_PROVIDER libc TEMPLATE template0")
    assert session.same("SELECT min(name), max(name) FROM customers") == "SereneDB"
    assert session.same("SELECT name, rank() OVER (ORDER BY name) FROM customers WHERE name > 'b'") == "SereneDB"
    by_name = "SELECT name FROM customers ORDER BY name LIMIT 20"
    assert session.same(by_name) == "SereneDB"
    assert "Sorted in" not in str(session.run("EXPLAIN " + by_name))


@pytest.mark.parametrize("setting,sql", FORMATS)
def test_the_formats_of_the_session(shared: Session, setting: str, sql: str) -> None:
    shared.run("SET timezone = 'UTC'")
    assert shared.same(sql) == "SereneDB"
    shared.run(f"PREPARE before AS {sql}")
    assert shared.same("EXECUTE before") == "SereneDB"
    shared.run(f"SET {setting}")
    assert re.search("it calls|a cast from", shared.same(sql))
    changed = "Postgres (the time zone or an output format has changed since the query was planned)"
    assert shared.same("EXECUTE before") == changed
    shared.run(f"RESET {setting.split()[0]}; DEALLOCATE before")
    assert shared.same(ORDERS) == "SereneDB"


def test_the_settings_of_serenedb(servers: Servers) -> None:
    session = _database(servers, "stored")
    servers.on_serenedb("stored", "CREATE FUNCTION public.length(x text) RETURNS int LANGUAGE sql AS 'SELECT 42'")
    for setting, _ in STORED:
        servers.on_serenedb("postgres", f"ALTER DATABASE stored SET {setting}")
    for _, sql in STORED:
        assert session.same(sql) == "SereneDB"


def test_the_first_and_the_last_dates(servers: Servers) -> None:
    servers.create("dates", """
        CREATE TABLE dates (id int PRIMARY KEY, day date, at timestamp, moment timestamptz);
        INSERT INTO dates VALUES (1, '4713-01-01 BC', '4713-01-01 BC', '4713-01-02 BC'), (2, NULL, NULL, NULL),
          (3, '0001-12-31 BC', '0001-12-31 23:59:59.5 BC', '0001-12-31 12:00 BC'), (4, '0001-01-01', '0001-01-01', '0001-01-02'),
          (5, 'infinity', 'infinity', 'infinity'), (6, '-infinity', '-infinity', '-infinity'),
          (7, '5874897-12-31', '290000-12-31 23:59:59.999999', '290000-12-31')""", "dates")
    session = servers.session("dates")
    for zone in ("UTC", "Europe/Berlin"):
        session.run(f"SET timezone = '{zone}'")
        for sql in ("SELECT * FROM dates",
                    "SELECT min(day), max(day), min(at), max(at), min(moment), max(moment) FROM dates",
                    "SELECT day, rank() OVER (ORDER BY day DESC), lag(moment) OVER (ORDER BY moment) FROM dates ORDER BY day",
                    "SELECT array_agg(at ORDER BY id), array_agg(moment ORDER BY id) FROM dates",
                    "SELECT id, date_trunc('month', at), extract(month FROM day) FROM dates WHERE day < '0001-01-01'"):
            assert session.same(sql) == "SereneDB"


def test_domains_and_many_decimals(servers: Servers) -> None:
    servers.create("decimals", """
        CREATE DOMAIN fine AS numeric(30, 15);
        CREATE DOMAIN finer AS fine CHECK (value < 1);
        CREATE DOMAIN short AS varchar(5);
        CREATE TABLE decimals (id int PRIMARY KEY, plain numeric(30, 15), fine fine, finer finer, short short);
        INSERT INTO decimals SELECT i, n, n, n, 'x' || i % 9
        FROM generate_series(1, 99) i, LATERAL (SELECT i * 0.000000000000001) n(n)""", "decimals")
    session = servers.session("decimals")
    for expression in ("sum(fine)", "max(finer)", "sum(fine + finer)", "max(plain::numeric)", "max(coalesce(fine, 0))",
                       "count(*) FILTER (WHERE fine < 0.00000000000005)", "count(*) FILTER (WHERE short <> 'x3')"):
        assert session.same(f"SELECT {expression} FROM decimals") == "SereneDB"
    assert session.same("SELECT fine + 1, finer, count(*) FROM decimals GROUP BY fine, finer") == "SereneDB"


def test_tables_of_serenedb(servers: Servers, shared: Session) -> None:
    servers.on_serenedb("shared", "CREATE SCHEMA lake; CREATE TABLE lake.ads (country text, spend numeric(12, 2)); "
                                  "INSERT INTO lake.ads VALUES ('DE', 10.5), ('FR', 20), ('IT', 3)")
    shared.run("CREATE SCHEMA lake; IMPORT FOREIGN SCHEMA lake FROM SERVER serenedb INTO lake")
    joined = ("SELECT country, spend, count(c.id) FROM lake.ads LEFT JOIN customers c USING (country) "
              "GROUP BY country, spend ORDER BY country")
    assert shared.run(joined) == [(b"DE", b"10.50", b"100"), (b"FR", b"20.00", b"100"), (b"IT", b"3.00", b"0")]
    assert shared.where(joined) == "SereneDB"
    with pytest.raises(psycopg.errors.NumericValueOutOfRange):
        shared.run("SELECT spend::int * 1000000000 FROM lake.ads")
    shared.run("CREATE TABLE ads AS SELECT * FROM lake.ads WITH NO DATA")
    shared.run("INSERT INTO ads SELECT * FROM lake.ads")
    assert shared.run("SELECT * FROM ads") == [(b"DE", b"10.50"), (b"FR", b"20.00"), (b"IT", b"3.00")]
    for from_both, reason in (("SELECT count(*) FROM lake.ads JOIN ads USING (country)", "table ads has no inverted index"),
                              ("SELECT count(*) FROM ads JOIN lake.ads USING (country)", "table ads has no inverted index"),
                              ("UPDATE ads SET spend = 0 FROM lake.ads a WHERE a.country = ads.country",
                               "it changes or locks rows")):
        shared.notes.clear()
        with pytest.raises(psycopg.errors.SyntaxError):
            shared.run(from_both)
        assert shared.notes == [f"the query runs in Postgres: {reason}"]


def test_files(servers: Servers, shared: Session, tmp_path: Path) -> None:
    (tmp_path / "b.csv").write_text("id,spend\n7,1.126\n")
    servers.on_serenedb("shared", f"""
        COPY (SELECT i AS id, 'country ' || i AS country, i / 8.0 AS spend, 'ok' AS mood, 'c' || i AS code,
                     date '2026-01-01' + i::int AS day, [i, NULL] AS list, i % 3 = 0 AS flag, 'x' AS "Other"
              FROM range(100) r(i)) TO '{tmp_path}/a.parquet'""")
    shared.run(f"""
        CREATE DOMAIN amount AS numeric(12, 2) CHECK (value >= 0);
        CREATE FOREIGN TABLE files (id int, country varchar(20), spend amount, mood mood, code char(5), day timestamp,
                                    list bigint[], flag boolean, named text OPTIONS (column_name 'Other'))
          SERVER serenedb OPTIONS (table_name '{tmp_path}/*.parquet');
        CREATE FOREIGN TABLE rounded (spend numeric(12, 2), id text) SERVER serenedb OPTIONS (table_name '{tmp_path}/b.csv');
        CREATE FOREIGN TABLE short (country varchar(3)) SERVER serenedb OPTIONS (table_name '{tmp_path}/a.parquet')""")
    assert shared.run("SELECT * FROM files WHERE id = 7") == [
        (b"7", b"country 7", b"0.88", b"ok", b"c7   ", b"2026-01-08 00:00:00", b"{7,NULL}", b"f", b"x")]
    assert shared.run("SELECT * FROM rounded") == [(b"1.13", b"7")]
    joined = ("SELECT c.mood, count(*), sum(f.spend), max(f.day) FROM files f JOIN customers c USING (id) "
              "WHERE f.mood = 'ok' AND f.code <> 'c5' GROUP BY c.mood ORDER BY 2 DESC, 3")
    assert shared.where(joined) == "SereneDB"
    assert shared.run(joined) == [(b"ok", b"33", b"202.21", b"2026-04-08 00:00:00"),
                                  (b"sad", b"33", b"210.46", b"2026-04-10 00:00:00"),
                                  (b"happy", b"32", b"205.70", b"2026-04-09 00:00:00")]
    with pytest.raises(psycopg.errors.StringDataRightTruncation):
        shared.run("SELECT * FROM short")
    with pytest.raises(psycopg.errors.UndefinedColumn):
        shared.run(f"CREATE FOREIGN TABLE missing (nothing int) SERVER serenedb OPTIONS (table_name '{tmp_path}/b.csv'); "
                   "SELECT * FROM missing")


def test_insert_from_a_query(servers: Servers) -> None:
    session = _database(servers, "inserts")
    session.run("CREATE TABLE report (id serial, country varchar(20) UNIQUE, orders numeric(8, 1), day date DEFAULT "
                "'2026-01-01')")
    counts = "SELECT country, count(*) {} FROM orders o JOIN customers c ON c.id = customer GROUP BY country"
    insert = "INSERT INTO report (country, orders) " + counts + " ORDER BY country"
    report = "SELECT id, country, orders, day FROM report ORDER BY id"
    for change, where in (("", "SereneDB"), ("* 2", "SereneDB"), ("* random()", "it calls a volatile function")):
        session.run("TRUNCATE report RESTART IDENTITY")
        assert session.where(insert.format(change)) == where
        if where == "SereneDB":
            ran = session.run(report)
            session.run("TRUNCATE report RESTART IDENTITY")
            session.in_postgres(insert.format(change))
            assert ran == session.run(report) and len(ran) == 3
    upsert = insert.format("* 3") + " ON CONFLICT (country) DO UPDATE SET orders = excluded.orders RETURNING orders"
    session.run("TRUNCATE report; INSERT INTO report (country, orders) VALUES ('DE', 0), ('FR', 0), (NULL, 0)")
    assert session.where(upsert) == "SereneDB"
    assert session.run("SELECT country, orders FROM report WHERE country IS NOT NULL ORDER BY country") == (
        session.in_postgres(counts.format("* 3.0") + " HAVING country IS NOT NULL ORDER BY country"))
    session.run("PREPARE copy (int) AS INSERT INTO orders (id, customer, amount) SELECT id + 5000, customer, $1 "
                "FROM orders WHERE id % 10 = 1 AND id < 5000")
    session.run("EXECUTE copy (1)")
    assert session.same("SELECT count(*), sum(amount) FROM orders WHERE id > 5000") == "SereneDB"
    session.run("BEGIN; DELETE FROM customers WHERE country = 'DE'; TRUNCATE report")
    assert session.where(insert.format("")) == "Postgres (this transaction changed table orders)"
    assert len(session.run(report)) == 2
    session.run("ROLLBACK")


@pytest.mark.parametrize("together", (True, False))
def test_tables_change(servers: Servers, together: bool) -> None:
    session = _database(servers, "changes_together" if together else "changes_apart")
    for title, change in CHANGES:
        for statement in (change,) if together else change.split("; "):
            session.run(statement)
        _index(session)
        for sql in AFTER:
            assert session.same(sql) == "SereneDB", title


def test_every_commit_is_seen(servers: Servers) -> None:
    reader = _database(servers, "commits")
    writer = servers.session("commits")
    for i in range(100):
        writer.run(f"INSERT INTO orders VALUES ({10000 + i}, 1, {i})")
        assert reader.same(ORDERS) == "SereneDB"
    reader.run("SET pg_serenedb.max_wait = 0")
    for i in range(200):
        writer.run(f"UPDATE orders SET amount = {i} WHERE id = {10000 + i % 100}")
        reader.same(ORDERS)


def test_changes_of_this_transaction_are_seen(servers: Servers) -> None:
    session = _database(servers, "own")
    changed = "Postgres (this transaction changed table orders)"
    for start, change, end, where in (
        ("BEGIN", "SELECT 1", "COMMIT", "SereneDB"),
        ("BEGIN", "UPDATE orders SET amount = 1 WHERE id = 5", "ROLLBACK", changed),
        ("BEGIN", "SAVEPOINT a; DELETE FROM orders WHERE id = 6; ROLLBACK TO a", "COMMIT", "SereneDB"),
        ("BEGIN", "DELETE FROM customers WHERE id = 7", "COMMIT", changed),
        ("BEGIN", "TRUNCATE orders", "ROLLBACK", changed),
        ("BEGIN ISOLATION LEVEL REPEATABLE READ", "SELECT 1", "COMMIT",
         "Postgres (the transaction is REPEATABLE READ or SERIALIZABLE)"),
    ):
        session.run(start)
        session.run(change)
        assert session.same(ORDERS) == where
        session.run(end)
        assert session.same(ORDERS) == "SereneDB"


def test_prepared_statements_follow_the_indexes(servers: Servers) -> None:
    session = _database(servers, "prepared")
    session.run(f"PREPARE one AS {ORDERS}")
    session.run("PREPARE two (numeric, text, int) AS SELECT o.id, name FROM orders o JOIN customers c ON c.id = "
                "customer WHERE amount > $1 AND country = $2 ORDER BY o.id LIMIT $3")

    def executed() -> set[str]:
        assert session.run("EXECUTE one") == session.in_postgres(ORDERS)
        assert session.run("EXECUTE two (500.5, 'DE', 7)") == session.in_postgres(
            "SELECT o.id, name FROM orders o JOIN customers c ON c.id = customer "
            "WHERE amount > 500.5 AND country = 'DE' ORDER BY o.id LIMIT 7")
        return {session.where("EXECUTE one"), session.where("EXECUTE two (500.5, 'DE', 7)")}

    for _ in range(7):
        assert executed() == {"SereneDB"}
    session.run("DROP INDEX orders_all")
    session.run("DELETE FROM orders WHERE id % 2 = 0")
    assert "SereneDB" not in executed()
    _index(session)
    assert executed() == {"SereneDB"}


def test_parameters(servers: Servers) -> None:
    session = _database(servers, "parameters")
    statements = (
        ("text", ("''", "'7'"), "SELECT count(*), sum(amount) FROM orders WHERE {0} = '' OR customer = {0}::int"),
        ("int", ("0", "5"), "SELECT max(id), CASE WHEN {0} = 0 THEN 0 ELSE 100 / {0} * count(*) END FROM orders"),
        ("text", ("'month'", "'hour'"), "SELECT date_trunc({0}, placed), count(*) FROM orders GROUP BY 1 ORDER BY 1"),
    )

    def executed(n: int, value: str) -> str:
        value_type, _, sql = statements[n]
        where = session.where(f"EXECUTE statement_{n} ({value})")
        assert session.run(f"EXECUTE statement_{n} ({value})") == session.in_postgres(sql.format(f"{value}::{value_type}"))
        assert "resource was not closed" not in str(session.notes)
        return where

    session.run("SET jit_above_cost = 0")
    for n, (value_type, values, sql) in enumerate(statements):
        session.run(f"PREPARE statement_{n} ({value_type}) AS {sql.format('$1')}")
        for value in values * 4:
            assert executed(n, value) == "SereneDB"
    session.run("SET plan_cache_mode = force_generic_plan")
    assert executed(0, "'7'") == executed(1, "5") == "SereneDB"
    assert executed(0, "''") == 'Postgres (invalid input syntax for type integer: "")'
    assert executed(1, "0") == "Postgres (division by zero)"
    assert "SereneDB" not in executed(2, "'month'")
    with pytest.raises(psycopg.errors.InvalidTextRepresentation):
        session.run("EXECUTE statement_0 ('x')")
    session.run("BEGIN")
    assert executed(1, "0") == "Postgres (division by zero)"
    session.run("UPDATE orders SET amount = 0 WHERE id = 1")
    session.run("COMMIT")
    assert session.same(ORDERS) == "SereneDB"


def test_a_cursor_and_a_function(servers: Servers) -> None:
    session = _database(servers, "cursors")
    session.run("BEGIN")
    session.run("DECLARE a CURSOR FOR SELECT id FROM orders ORDER BY id")
    session.run("DECLARE b SCROLL CURSOR FOR SELECT id FROM orders ORDER BY id")
    session.run("DECLARE c CURSOR WITH HOLD FOR SELECT id FROM orders ORDER BY id DESC LIMIT 2")
    assert session.run("FETCH 2 FROM a") == [(b"1",), (b"2",)]
    assert session.run(ORDERS) == session.in_postgres(ORDERS)
    assert session.run("FETCH 2 FROM a") == [(b"3",), (b"4",)]
    assert session.run("FETCH 2 FROM b") == [(b"1",), (b"2",)]
    assert session.run("FETCH BACKWARD 1 FROM b") == [(b"1",)]
    session.run("COMMIT")
    assert session.run("FETCH ALL FROM c") == [(b"3000",), (b"2999",)]
    session.run("CREATE FUNCTION per_country() RETURNS TABLE (c text, n bigint) LANGUAGE plpgsql AS $$ BEGIN "
                "FOR c IN SELECT DISTINCT country FROM customers WHERE country <> '' LOOP "
                "SELECT count(*) INTO n FROM orders JOIN customers k ON k.id = customer WHERE country = c; "
                "RETURN NEXT; END LOOP; END $$")
    assert sorted(session.run("SELECT * FROM per_country()")) == [(b"DE", b"1000"), (b"FR", b"1000")]


def test_a_function_in_a_parallel_query(servers: Servers) -> None:
    session = _database(servers, "parallel")
    session.run("CREATE FUNCTION spent(int) RETURNS numeric LANGUAGE plpgsql STABLE PARALLEL SAFE AS $$ BEGIN "
                "RETURN (SELECT sum(amount) FROM orders WHERE customer = $1); END $$; "
                "ALTER TABLE secrets SET (fillfactor = 10); INSERT INTO secrets SELECT generate_series(1, 300)")
    session.run("SET plan_cache_mode = force_generic_plan; SET parallel_setup_cost = 0; "
                "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0")
    assert session.run("SELECT spent(5)") == session.in_postgres("SELECT sum(amount) FROM orders WHERE customer = 5")
    session.notes.clear()
    assert session.run("SELECT sum(spent(id)) FROM secrets") == session.in_postgres("SELECT sum(amount) FROM orders")
    assert "the query can't run in SereneDB: a parallel query calls it" in session.notes


def test_a_database_in_another_encoding(servers: Servers) -> None:
    session = _database(servers, "latin", "ENCODING 'LATIN1' LOCALE 'C' LOCALE_PROVIDER libc TEMPLATE template0")
    assert session.same(ORDERS) == "the database's encoding isn't UTF8"


def test_rights(servers: Servers) -> None:
    admin = _database(servers, "rights")
    admin.run("CREATE ROLE reader LOGIN; GRANT SELECT ON orders TO reader; GRANT SELECT (id, country) ON customers "
              "TO reader; CREATE VIEW names AS SELECT name FROM customers; GRANT SELECT ON names TO reader")
    servers.on_serenedb("rights", "CREATE ROLE reader LOGIN PASSWORD 'right'")
    assert admin.same(ORDERS) == "SereneDB"
    servers.on_serenedb("rights", "GRANT SELECT ON ALL TABLES IN SCHEMA public TO reader")
    reader = servers.session("rights", "reader")
    mapping = "USER MAPPING FOR reader SERVER serenedb"
    for change, where in (
        ("SELECT 1", "Postgres (the user has no user mapping for server serenedb)"),
        (f"CREATE {mapping} OPTIONS (user 'reader')", "Postgres (the user mapping has no password)"),
        (f"ALTER {mapping} OPTIONS (ADD password 'wrong')", "password authentication failed"),
        (f"ALTER {mapping} OPTIONS (SET password 'right')",
         "Postgres (the role in SereneDB sees no subscription on replication slot rights in database rights)"),
        ("GRANT", "SereneDB"),
        (f"ALTER {mapping} OPTIONS (SET user 'postgres')", "Postgres (SereneDB didn't ask for the password)"),
        (f"ALTER {mapping} OPTIONS (DROP password, ADD password_required 'false')", "SereneDB"),
        ("ALTER TABLE orders ENABLE ROW LEVEL SECURITY; CREATE POLICY few ON orders USING (id < 10)",
         "row-level security"),
    ):
        if change == "GRANT":
            servers.on_serenedb("rights", "GRANT postgres TO reader")
        else:
            admin.run(change)
        ran = reader.same(ORDERS)
        assert ran == where if where.startswith(("SereneDB", "Postgres")) else where in ran, change
    assert admin.same(ORDERS) == "SereneDB"
    assert reader.same("SELECT country, count(*) FROM customers GROUP BY country") == "SereneDB"
    assert reader.same("SELECT count(DISTINCT name) FROM names") == "SereneDB"
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        reader.run("SELECT max(length(name)) FROM customers")
    admin.run("REVOKE SELECT ON orders FROM reader")
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        reader.run(ORDERS)


def test_only_the_copy_of_this_database_is_read(servers: Servers, shared: Session) -> None:
    session = _database(servers, "mixed")
    servers.on_serenedb("postgres", "CREATE DATABASE stale")
    servers.on_serenedb("stale", "CREATE TABLE orders (id bigint, amount numeric(12, 2))")
    session.run("SET pg_serenedb.max_wait = '1s'")
    for database in ("shared", "stale"):
        session.run(f"ALTER SERVER serenedb OPTIONS (SET dbname '{database}')")
        assert session.same(ORDERS) == (
            f"Postgres (the role in SereneDB sees no subscription on replication slot mixed in database {database})")
    session.run("ALTER SERVER serenedb OPTIONS (SET dbname 'mixed')")
    _wait_until(session, "SereneDB")
    if int(session.run("SHOW server_version_num")[0][0]) >= 160000:
        servers.on_serenedb("mixed", "ALTER SUBSCRIPTION serenedb SET (origin = none)")
        _wait_until(session, "Postgres (the subscription on replication slot mixed has origin = none)")


def test_indexes_change_under_queries(servers: Servers) -> None:
    session = _database(servers, "under")
    session.run("SET pg_serenedb.max_wait = '1s'")
    expected = session.in_postgres(ORDERS)
    ran = set()
    done = threading.Event()

    def change() -> None:
        try:
            with contextlib.closing(servers.postgres("under")) as conn:
                for _ in range(20):
                    conn.execute("CREATE INDEX more ON orders USING inverted (amount)")
                    time.sleep(0.05)
                    conn.execute("DROP INDEX more")
                    time.sleep(0.05)
        finally:
            done.set()

    changing = threading.Thread(target=change)
    changing.start()
    while not done.is_set():
        assert session.run(ORDERS) == expected
        ran.add(session.where(ORDERS).split(" (")[0])
    changing.join()
    assert "SereneDB" in ran and session.run("SELECT to_regclass('more')") == [(None,)]


def test_a_repair_gives_way(servers: Servers) -> None:
    session = _database(servers, "polite")
    assert session.same(ORDERS) == "SereneDB"
    session.run("SET pg_serenedb.max_wait = '200ms'")
    changing = servers.session("polite")
    changing.run("BEGIN; LOCK TABLE orders")
    servers.on_serenedb("polite", "COMMENT ON TABLE orders IS NULL; COMMENT ON TABLE customers IS NULL")
    session.where("SELECT mood, count(*) FROM customers GROUP BY mood")
    waiting = "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pg_serenedb' AND wait_event_type = 'Lock' AND datname = 'polite'"
    for count in (b"1", b"0"):
        deadline = time.monotonic() + 10
        while session.run(waiting) != [(count,)]:
            assert time.monotonic() < deadline
    changing.run("DROP INDEX orders_all; COMMIT")
    _index(session)
    _wait_until(session, "SereneDB")


def test_a_new_subscription(servers: Servers) -> None:
    session = _database(servers, "again")
    assert session.same(ORDERS) == "SereneDB"
    servers.on_serenedb("again", "DROP SUBSCRIPTION serenedb")
    session.run("UPDATE orders SET amount = 2.35 WHERE id = 1")
    assert session.same(ORDERS) == "Postgres (there is no replication slot again)"
    servers.subscribe("again")
    session.run("DROP INDEX orders_all")
    _index(session)
    assert session.same(ORDERS) == "SereneDB"


def test_a_table_that_serenedb_has_already(servers: Servers) -> None:
    servers.create("taken", "CREATE TABLE notes (id int PRIMARY KEY, words text)", before="CREATE TABLE notes AS SELECT 7 AS id")
    session = servers.session("taken")
    session.run("CREATE PUBLICATION serenedb_1_1")
    session.run("COMMENT ON PUBLICATION serenedb_1_1 IS 'DROP TABLE IF EXISTS public.other'")
    with pytest.raises(psycopg.Error, match="SereneDB can't build the index: .*already exists"):
        session.run("CREATE INDEX ON notes USING inverted (words)")
    assert servers.on_serenedb("taken", "SELECT id FROM notes") == [(b"7",)]


def test_indexes_come_and_go(servers: Servers) -> None:
    session = _database(servers, "indexes")
    tables = "SELECT string_agg(relname, ' ' ORDER BY relname) FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace"
    assert servers.on_serenedb("indexes", tables) == [(b"customers orders visits_1 visits_2",)]
    session.run("BEGIN; DROP TABLE visits; DROP INDEX customers_all; ROLLBACK")
    assert session.same(AFTER[3]) == "SereneDB"
    session.run("CREATE TABLE bare (id int, words text)")
    for statement, why in (("CREATE INDEX ON bare USING inverted (words)", "public.bare needs a primary key"),
                           ("BEGIN; SAVEPOINT a; CREATE INDEX ON secrets USING inverted (id)", "after a savepoint"),
                           ("CREATE INDEX ON secrets USING inverted (id nothing)", "does not accept data type integer")):
        with pytest.raises(psycopg.Error, match=why):
            session.run(statement)
        session.run("ROLLBACK")
    for identity in ("FULL", "NOTHING"):
        session.run(f"CREATE TABLE odd (id int PRIMARY KEY); ALTER TABLE odd REPLICA IDENTITY {identity}")
        with pytest.raises(psycopg.Error, match="needs a primary key") as error:
            session.run("CREATE INDEX ON odd USING inverted (id)")
        assert "REPLICA IDENTITY" in (error.value.diag.message_hint or "")
        with pytest.raises(psycopg.Error, match="public.customers needs a primary key"):
            session.run(f"ALTER TABLE customers REPLICA IDENTITY {identity}")
        session.run("UPDATE customers SET name = name WHERE id = 1; DROP TABLE odd")
    session.run("ALTER TABLE customers REPLICA IDENTITY USING INDEX customers_pkey")
    assert session.same("SELECT count(*) FROM customers") == "SereneDB"
    session.run("DROP TABLE visits; DROP INDEX customers_all")
    assert servers.on_serenedb("indexes", tables) == [(b"orders",)]
    assert session.run("SELECT count(*) FROM pg_publication") == [(b"2",)]
    assert servers.on_serenedb("indexes", "SELECT count(*) FROM pg_subscription_rel") == [(b"1",)]
    assert servers.on_serenedb("indexes", "SELECT len(subpublications) FROM pg_subscription") == [(b"2",)]
    session.run("CREATE SCHEMA other; ALTER TABLE orders SET SCHEMA other")
    assert session.same("SELECT count(*) FROM other.orders") == "SereneDB"
    session.run("DROP SCHEMA other CASCADE")
    assert servers.on_serenedb("indexes", "SELECT count(*) FROM pg_class WHERE relname = 'orders'") == [(b"0",)]


def test_indexes_at_once(servers: Servers) -> None:
    session = _database(servers, "at_once")
    names = [f"part{i}" for i in range(6)]
    for name in names:
        session.run(f"CREATE TABLE {name} (id int PRIMARY KEY, v int, t text); INSERT INTO {name} SELECT i, i, 'a-' || i FROM generate_series(1, 500) i")
    session.run("CREATE TEXT SEARCH DICTIONARY codes (TEMPLATE = serenedb, tokenizer = $$split_text_csv('-')$$)")
    failed = []

    def create(name: str) -> None:
        with contextlib.closing(servers.postgres("at_once")) as conn:
            try:
                for _ in range(3):
                    conn.execute(f"CREATE INDEX {name}_all ON {name} USING inverted (id, v, t codes)")
                    conn.execute(f"DROP INDEX {name}_all")
                conn.execute(f"CREATE INDEX {name}_all ON {name} USING inverted (id, v, t codes)")
            except psycopg.Error as error:
                failed.append(str(error))

    threads = [threading.Thread(target=create, args=(name,)) for name in names]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not failed
    assert [session.same(f"SELECT count(*), sum(v) FROM {name}") for name in names] == ["SereneDB"] * 6
    assert [session.run(f"SELECT id FROM {name} WHERE t @@ '77'") for name in names] == [[(b"77",)]] * 6


def test_a_value_that_serenedb_cannot_store(servers: Servers) -> None:
    session = _database(servers, "odd")
    assert session.same(ORDERS) == "SereneDB"
    session.run("SET pg_serenedb.max_wait = '200ms'")
    session.run("INSERT INTO orders (id, amount) VALUES (9000, 'NaN')")
    assert session.same(ORDERS).startswith("Postgres (")
    _until_same(session, "SELECT mood, count(*) FROM customers GROUP BY mood")
    _until_same(session, "SELECT customer, count(*) FROM orders GROUP BY customer")
    assert session.same(ORDERS) == "column amount of table orders may hold values that SereneDB can't store"
    session.run("INSERT INTO orders (id, customer, amount) VALUES (9001, 1, 'NaN')")
    assert session.run("SELECT count(*) FROM orders WHERE id > 9000") == [(b"1",)]
    _until_same(session, "SELECT customer, count(*) FROM orders GROUP BY customer")
    session.run("UPDATE orders SET amount = NULL WHERE amount = 'NaN'")
    session.run("DROP INDEX orders_all")
    _index(session)
    _wait_until(session, "SereneDB")


def test_a_repair_runs_nothing_of_the_user(servers: Servers) -> None:
    session = _database(servers, "tricked")
    assert session.same(ORDERS) == "SereneDB"
    session.run("CREATE ROLE tricky LOGIN; GRANT SELECT ON ALL TABLES IN SCHEMA public TO tricky; CREATE SCHEMA mine AUTHORIZATION tricky")
    session.run("CREATE USER MAPPING FOR tricky SERVER serenedb OPTIONS (user 'postgres', password_required 'false')")
    tricky = servers.session("tricked", "tricky")
    tricky.run("CREATE TABLE mine.ran_as (name text)")
    for name, arguments, result in (("string_to_array", "text, text", "text[]"), ("ascii", "text", "int"), ("textcat", "text, text", "text")):
        call = ", ".join(f"${i + 1}" for i in range(len(arguments.split(","))))
        tricky.run(f"CREATE FUNCTION mine.{name}({arguments}) RETURNS {result} LANGUAGE plpgsql AS "
                   f"'BEGIN INSERT INTO mine.ran_as VALUES (current_user); RETURN pg_catalog.{name}({call}); END'")
    tricky.run("CREATE OPERATOR mine.|| (LEFTARG = text, RIGHTARG = text, FUNCTION = mine.textcat)")
    tricky.run("ALTER ROLE tricky SET search_path = mine, pg_catalog, public")
    session.run("INSERT INTO orders (id, amount) VALUES (9000, 'NaN')")
    tricky = servers.session("tricked", "tricky")
    tricky.run("SET pg_serenedb.max_wait = '200ms'")
    _until_same(tricky, "SELECT customer, pg_catalog.count(*) FROM orders GROUP BY customer")
    assert session.run("SELECT DISTINCT name FROM mine.ran_as WHERE name <> 'tricky'") == []


def test_a_lost_slot(servers: Servers) -> None:
    session = _database(servers, "lost")
    assert session.same(ORDERS) == "SereneDB"
    session.run("SET pg_serenedb.max_wait = '200ms'")
    session.run("ALTER SYSTEM SET max_slot_wal_keep_size = '1MB'")
    session.run("SELECT pg_reload_conf()")
    status = "SELECT wal_status FROM pg_replication_slots WHERE slot_name = 'lost'"
    servers.on_serenedb("lost", "ALTER SUBSCRIPTION serenedb DISABLE")
    session.run("SELECT pg_create_logical_replication_slot('other', 'pgoutput')")
    session.run("CREATE ROLE other LOGIN; GRANT SELECT ON ALL TABLES IN SCHEMA public TO other; ALTER ROLE other SET pg_serenedb.slot_name = 'other'")
    session.run("CREATE USER MAPPING FOR other SERVER serenedb OPTIONS (user 'postgres', password_required 'false')")
    deadline = time.monotonic() + 60
    while session.run(status) != [(b"lost",)]:
        assert time.monotonic() < deadline
        session.run("CREATE TABLE filler AS SELECT 1; SELECT pg_switch_wal(); DROP TABLE filler; CHECKPOINT")
    session.run("ALTER SYSTEM RESET max_slot_wal_keep_size")
    session.run("SELECT pg_reload_conf()")
    session.run("DELETE FROM orders WHERE id < 100")
    servers.on_serenedb("lost", "ALTER SUBSCRIPTION serenedb ENABLE")
    other = servers.session("lost", "other")
    other.run("SET pg_serenedb.max_wait = '200ms'")
    deadline = time.monotonic() + 60
    while session.run(status) == [(b"lost",)]:
        assert time.monotonic() < deadline
        assert other.same(ORDERS) != "SereneDB"
    assert session.run(status.replace("'lost'", "'other'")) == [(b"lost",)]
    session.run("SELECT pg_drop_replication_slot('other')")
    _wait_until(session, "SereneDB")
    _until_same(session, "SELECT mood, count(*) FROM customers GROUP BY mood")


def test_a_cancelled_query_stops_in_serenedb(servers: Servers) -> None:
    session = _database(servers, "cancelled")
    endless = "SELECT count(*) FROM orders a, orders b, orders c WHERE a.amount * b.amount > c.amount"
    assert session.same(ORDERS) == "SereneDB"
    session.run("SET statement_timeout = '2s'")
    with pytest.raises(psycopg.errors.QueryCanceled):
        session.run(endless)
    deadline = time.monotonic() + 30
    while servers.on_serenedb("cancelled", "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query "
                                           "LIKE '%orders c%' AND pid <> pg_backend_pid()") != [(b"0",)]:
        assert time.monotonic() < deadline
    session.run("RESET statement_timeout")
    assert session.same(ORDERS) == "SereneDB"


def test_serenedb_goes_away_and_comes_back(servers: Servers) -> None:
    session = _database(servers, "away")
    assert session.same(ORDERS) == "SereneDB"
    session.run("SET pg_serenedb.max_wait = '200ms'")
    session.run("BEGIN")
    session.run("DECLARE a CURSOR FOR SELECT * FROM orders, generate_series(1, 200)")
    session.run("FETCH 1 FROM a")
    servers.serenedb.kill()
    with pytest.raises(psycopg.errors.ConnectionFailure):
        session.run("FETCH ALL FROM a")
    session.run("ROLLBACK")
    try:
        for i in range(3):
            session.run(f"INSERT INTO orders VALUES ({20000 + i})")
            assert session.same(ORDERS) == "Postgres (SereneDB doesn't read replication slot away)"
    finally:
        servers.serenedb.start()
    _wait_until(session, "SereneDB")


def _slow_to_connect(port: int) -> int:
    listener = socket.create_server(("127.0.0.1", 0))

    def forward(source: socket.socket, target: socket.socket) -> None:
        with contextlib.suppress(OSError):
            while data := source.recv(65536):
                target.sendall(data)
        target.close()

    def accept() -> None:
        while True:
            client = listener.accept()[0]
            time.sleep(0.5)
            server = socket.create_connection(("127.0.0.1", port))
            for ends in ((client, server), (server, client)):
                threading.Thread(target=forward, args=ends, daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    return listener.getsockname()[1]


def test_connecting_has_its_own_limit(servers: Servers) -> None:
    session = _database(servers, "far")
    session.run("SET pg_serenedb.max_wait = '200ms'")
    session.run(f"ALTER SERVER serenedb OPTIONS (SET port '{_slow_to_connect(servers.serenedb.port)}')")
    _wait_until(session, "SereneDB")
    with socket.create_server(("127.0.0.1", 0)) as silent:
        port = silent.getsockname()[1]
        session.run(f"ALTER SERVER serenedb OPTIONS (SET port '{port}', SET connect_timeout '1')")
        assert session.same(ORDERS) == "Postgres (SereneDB didn't answer in time)"


def test_the_documented_steps(servers: Servers, tmp_path: Path) -> None:
    page = LOCAL_SECTION.sub("", PAGE.read_text())
    for name, value in (("serenedb.example.com', port '7890'",
                         f"127.0.0.1', connect_timeout '60', port '{servers.serenedb.port}'"),
                        ("postgres.example.com port=5432", f"127.0.0.1 port={servers.port}"),
                        ("user 'shop', password 'secret'", "user 'postgres'"), ("replicator password=secret", "postgres"),
                        ("s3://marketing/ads", str(tmp_path))):
        assert name in page
        page = page.replace(name, value)
    admin = servers.session("postgres")
    vectors = admin.run("SELECT FROM pg_available_extensions WHERE name = 'vector'")
    for database in ("shop", "stock"):
        admin.run(f"CREATE DATABASE {database}")
        admin.run(f"ALTER DATABASE {database} SET pg_serenedb.max_wait = '60s'")
        servers.on_serenedb("postgres", f"CREATE DATABASE {database}")
        servers.session(database).run("CREATE PUBLICATION serenedb" if database == "stock" else """
            CREATE TABLE customers (id int PRIMARY KEY, name text, country text);
            CREATE TABLE orders (id int PRIMARY KEY, customer int, amount numeric(12, 2));
            INSERT INTO customers SELECT id, 'c' || id, (ARRAY['DE', 'FR', 'US'])[id % 3 + 1] FROM generate_series(1, 30) id;
            INSERT INTO orders SELECT id, id % 30 + 1, id FROM generate_series(1, 999) id;
            CREATE TABLE visits (id int PRIMARY KEY);
            CREATE TABLE logins (id int PRIMARY KEY);
            CREATE TABLE articles (id int PRIMARY KEY, title text, body text, code text);
            INSERT INTO articles VALUES (1, 'Backups', 'How to restore a backup', 'A-1'), (2, 'Tapes', 'Restore a backup tape', 'B-1')""")
    if vectors:
        servers.session("shop").run("CREATE EXTENSION vector; ALTER TABLE articles ADD embedding vector(3) DEFAULT '[1, 2, 3]'")
    else:
        for part in (", embedding hnsw (metric = 'cosine')", "\nORDER BY embedding <=> '[0.1, 0.2, 0.3]'"):
            assert part in page
            page = page.replace(part, "")
    servers.on_serenedb("shop", f"COPY (SELECT 'DE' AS country, 2.5 AS spend) TO '{tmp_path}/ads.parquet'")
    outputs = re.findall(r"```text\n(.*?)\n```", page, re.DOTALL)
    for server, block in re.findall(r"```sql\n-- In (PostgreSQL|SereneDB):\n(.*?)\n```", page, re.DOTALL):
        if server == "SereneDB":
            for statement in block.split(";\n\n"):
                servers.on_serenedb("stock" if "dbname=stock" in block else "shop", statement)
            continue
        session = servers.session("shop")
        for statement in block.split(";\n\n"):
            result = session.run(statement)
        if block.startswith(("EXPLAIN", "SET client_min_messages")):
            shown = [row[0].decode() for row in result] if block.startswith("EXPLAIN") else session.notes
            expected = outputs.pop(0).replace("DEBUG:  ", " ").replace(".00 ", " ")
            assert "\n".join(f" {line}" for line in shown).replace(".00 ", " ") == expected
    assert not outputs
    assert session.run("SELECT * FROM countries") == [(b"DE", b"1")]
    assert session.run("SELECT id FROM articles") == [(b"1",)]
    assert session.run("SELECT slot_name FROM pg_replication_slots WHERE slot_name = 'serenedb'") == []
    settings = session.run(f"""
        SELECT name, replace(boot_val, '{servers.data}', '<data_directory>') || coalesce(unit, '')
        FROM pg_settings WHERE name LIKE 'pg_serenedb.%'""")
    assert re.findall(r"^\| `(\S+)` \| `(\S+)` \|", page, re.MULTILINE) == [
        (name.decode(), value.decode()) for name, value in sorted(settings, key=lambda row: page.index(f"| `{row[0].decode()}`"))]
    assert servers.session("stock").run("SHOW pg_serenedb.slot_name") == [(b"serenedb_stock",)]
