"""Command tags of CREATE DATABASE, triggers and dictionaries match PostgreSQL."""

from __future__ import annotations

import os

import psycopg
from spec_loader import conn_kwargs


def test_ddl_command_tags():
    suffix = os.getpid()
    database = f"cmdtag_db_{suffix}"
    prefix = f"cmdtag_{suffix}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE TEXT SEARCH DICTIONARY {prefix}_dict AS [keyword()]")
            cur.execute(f"CREATE ROLE {prefix}_r")
            cur.execute(f"CREATE ROLE {prefix}_u")
            for statement, tag in (
                (f"CREATE DATABASE {database}", "CREATE DATABASE"),
                (f"ALTER DATABASE {database} WITH CONNECTION LIMIT 5", "ALTER DATABASE"),
                (f"ALTER DATABASE {database} SET search_path = public", "ALTER DATABASE"),
                (f"ALTER ROLE {prefix}_r IN DATABASE {database} SET search_path = public", "ALTER ROLE"),
                (f"ALTER ROLE ALL IN DATABASE {database} RESET search_path", "ALTER ROLE"),
                (f"ALTER DATABASE {database} OWNER TO {prefix}_r", "ALTER DATABASE"),
                (f"ALTER DATABASE {database} OWNER TO CURRENT_USER", "ALTER DATABASE"),
                (f"CREATE TABLE {prefix}_t (id INT)", "CREATE TABLE"),
                (f"CREATE TABLE {prefix}_log (id INT)", "CREATE TABLE"),
                (f"CREATE PROPERTY GRAPH {prefix}_g VERTEX TABLES ({prefix}_t KEY (id))", "CREATE PROPERTY GRAPH"),
                (f"ALTER PROPERTY GRAPH {prefix}_g ALTER VERTEX TABLE {prefix}_t "
                 f"ADD LABEL {prefix}_l PROPERTIES (id AS lid)", "ALTER PROPERTY GRAPH"),
                (f"ALTER PROPERTY GRAPH {prefix}_g ALTER VERTEX TABLE {prefix}_t "
                 f"ALTER LABEL {prefix}_l DROP PROPERTIES (lid)", "ALTER PROPERTY GRAPH"),
                (f"ALTER PROPERTY GRAPH {prefix}_g RENAME TO {prefix}_g2", "ALTER PROPERTY GRAPH"),
                (f"DROP PROPERTY GRAPH {prefix}_g2", "DROP PROPERTY GRAPH"),
                (f"CREATE TRIGGER {prefix}_trg AFTER INSERT ON {prefix}_t FOR EACH ROW "
                 f"INSERT INTO {prefix}_log VALUES (NEW.id)", "CREATE TRIGGER"),
                (f"DROP TRIGGER {prefix}_trg ON {prefix}_t", "DROP TRIGGER"),
                (f"DROP TEXT SEARCH DICTIONARY {prefix}_dict", "DROP TEXT SEARCH DICTIONARY"),
                (f"CREATE FUNCTION {prefix}_f(x INT) RETURNS INT AS $$ SELECT x $$ LANGUAGE sql", "CREATE FUNCTION"),
                (f"CREATE PROCEDURE {prefix}_p(x INT) AS $$ INSERT INTO {prefix}_log VALUES (x) $$ LANGUAGE sql",
                 "CREATE PROCEDURE"),
                (f"CREATE OR REPLACE PROCEDURE {prefix}_p(x INT) AS $$ INSERT INTO {prefix}_log VALUES (x + 1) $$ "
                 "LANGUAGE sql", "CREATE PROCEDURE"),
                (f"CALL {prefix}_p(1)", "CALL"),
                (f"DROP PROCEDURE {prefix}_p", "DROP PROCEDURE"),
                (f"DROP FUNCTION {prefix}_f", "DROP FUNCTION"),
                (f"GRANT SELECT ON {prefix}_t TO {prefix}_r", "GRANT"),
                (f"REVOKE SELECT ON {prefix}_t FROM {prefix}_r", "REVOKE"),
                (f"GRANT {prefix}_r TO {prefix}_u", "GRANT ROLE"),
                (f"REVOKE {prefix}_r FROM {prefix}_u", "REVOKE ROLE"),
                (f"ALTER GROUP {prefix}_r ADD USER {prefix}_u", "ALTER ROLE"),
                (f"ALTER GROUP {prefix}_r DROP USER {prefix}_u", "ALTER ROLE"),
                (f"ALTER ROLE {prefix}_r WITH LOGIN", "ALTER ROLE"),
                (f"ANALYZE {prefix}_t", "ANALYZE"),
                (f"VACUUM ANALYZE {prefix}_t", "VACUUM"),
                (f"DROP TABLE {prefix}_t", "DROP TABLE"),
                (f"DROP TABLE {prefix}_log", "DROP TABLE"),
            ):
                cur.execute(statement)
                assert cur.statusmessage == tag
                assert cur.description is None
            with psycopg.connect(**{**conn_kwargs(), "dbname": database}, autocommit=True) as d, d.cursor() as dcur:
                for statement in (
                    f"ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO {prefix}_r",
                    f"ALTER DEFAULT PRIVILEGES REVOKE SELECT ON TABLES FROM {prefix}_r",
                ):
                    dcur.execute(statement)
                    assert dcur.statusmessage == "ALTER DEFAULT PRIVILEGES"
                    assert dcur.description is None
            cur.execute(f"DROP ROLE {prefix}_u")
            cur.execute(f"DROP ROLE {prefix}_r")
            cur.execute(f"DROP DATABASE {database}")
    finally:
        c.close()


def test_add_column_with_a_volatile_default_command_tag():
    prefix = f"cmdtag_add_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE TABLE {prefix}_t (i INT)")
            cur.execute(f"INSERT INTO {prefix}_t VALUES (1), (2)")
            cur.execute(f"CREATE SEQUENCE {prefix}_s")
            for column, definition, prepare in (
                ("simple_next", f"INT DEFAULT nextval('{prefix}_s')", False),
                ("simple_serial", "SERIAL", False),
                ("extended_next", f"INT DEFAULT nextval('{prefix}_s')", True),
                ("extended_serial", "SERIAL", True),
            ):
                cur.execute(f"ALTER TABLE {prefix}_t ADD COLUMN {column} {definition}", prepare=prepare)
                assert (cur.statusmessage, cur.rowcount) == ("ALTER TABLE", -1), (column, cur.statusmessage)
                assert cur.description is None
            cur.execute(
                f"SELECT min(simple_next), max(simple_next), min(extended_next), max(extended_next) FROM {prefix}_t"
            )
            assert cur.fetchone() == (1, 2, 3, 4)
            cur.execute(f"DROP TABLE {prefix}_t")
            cur.execute(f"DROP SEQUENCE {prefix}_s")
    finally:
        c.close()


def test_checkpoint_export_and_import_command_tags(tmp_path):
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for prepare in (False, True):
                database = f"cmdtag_io_{os.getpid()}_{int(prepare)}"
                empty = tmp_path / f"empty_{int(prepare)}"
                view = tmp_path / f"view_{int(prepare)}"
                cur.execute(f"CREATE DATABASE {database}")
                with psycopg.connect(**{**conn_kwargs(), "dbname": database}, autocommit=True) as d, d.cursor() as dcur:
                    for statement, tag in (
                        ("CHECKPOINT", "CHECKPOINT"),
                        (f"EXPORT DATABASE '{empty}'", "EXPORT DATABASE"),
                        (f"IMPORT DATABASE '{empty}'", "IMPORT DATABASE"),
                        ("CREATE VIEW cmdtag_v AS SELECT 1 AS x", "CREATE VIEW"),
                        (f"EXPORT DATABASE '{view}'", "EXPORT DATABASE"),
                        ("DROP VIEW cmdtag_v", "DROP VIEW"),
                        (f"IMPORT DATABASE '{view}'", "IMPORT DATABASE"),
                    ):
                        dcur.execute(statement, prepare=prepare)
                        assert dcur.statusmessage == tag, (prepare, statement, dcur.statusmessage)
                    dcur.execute("SELECT x FROM cmdtag_v")
                    assert dcur.fetchone() == (1,)
                    dcur.execute("CREATE MACRO checkpoint() AS TABLE SELECT 42 AS x")
                    dcur.execute("SELECT * FROM checkpoint()", prepare=prepare)
                    assert (dcur.statusmessage, dcur.fetchone()) == ("SELECT 1", (42,)), prepare
                    dcur.execute("CHECKPOINT", prepare=prepare)
                    assert (dcur.statusmessage, dcur.description) == ("CHECKPOINT", None), prepare
                cur.execute(f"DROP DATABASE {database}")
    finally:
        c.close()


def test_vacuum_and_reindex_command_tags(tmp_path):
    name = f"cmdtag_mnt_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE TABLE {name}_t (id INT)")
            cur.execute(f"COPY (SELECT 1 AS id, 'one' AS body) TO '{tmp_path}/{name}.parquet'")
            cur.execute(
                f"CREATE VIEW {name}_v AS SELECT id, any_value(body) AS body "
                f"FROM read_parquet('{tmp_path}/{name}.parquet') GROUP BY id OFFSET 0")
            cur.execute(
                f"CREATE INDEX {name}_idx ON {name}_v USING inverted (id, body) "
                "WITH (reindex_interval = 0, compaction_interval = 0)")
            for prepare in (False, True):
                for statement, tag in (
                    (f"VACUUM (FLUSH_TABLE) {name}_t", "VACUUM"),
                    (f"VACUUM (COMPACT_TABLE) {name}_t", "VACUUM"),
                    (f"REINDEX INDEX {name}_idx", "REINDEX"),
                ):
                    cur.execute(statement, prepare=prepare)
                    assert (cur.statusmessage, cur.description) == (tag, None), (prepare, statement)
    finally:
        with c.cursor() as cur:
            cur.execute(f"DROP INDEX IF EXISTS {name}_idx")
            cur.execute(f"DROP VIEW IF EXISTS {name}_v")
            cur.execute(f"DROP TABLE IF EXISTS {name}_t")
        c.close()


def test_create_table_as_pivot_command_tag():
    prefix = f"cmdtag_pivot_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE TABLE {prefix}_src (k TEXT, v INT)")
            cur.execute(f"INSERT INTO {prefix}_src VALUES ('a', 1), ('b', 2), ('a', 3)")
            for name, temporary, prepare in (
                (f"{prefix}_simple", "", False),
                (f"{prefix}_extended", "", True),
                (f"{prefix}_temp_simple", "TEMP ", False),
                (f"{prefix}_temp_extended", "TEMP ", True),
            ):
                cur.execute(f"CREATE {temporary}TABLE {name} AS PIVOT {prefix}_src ON k USING sum(v)", prepare=prepare)
                assert (cur.statusmessage, cur.rowcount) == ("SELECT 1", 1), (name, cur.statusmessage)
                cur.execute(f"SELECT a, b FROM {name}")
                assert cur.fetchone() == (4, 2)
                cur.execute(f"DROP TABLE {name}")
            cur.execute(f"DROP TABLE {prefix}_src")
    finally:
        c.close()


def test_create_table_as_without_query_command_tag():
    name = f"cmdtag_ctas_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for prepare in (False, True):
                for statement, tag, rowcount in (
                    (f"CREATE TABLE {name} AS SELECT 1 AS a WITH NO DATA", "CREATE TABLE AS", -1),
                    (f"CREATE TABLE IF NOT EXISTS {name} AS SELECT 2 AS a", "CREATE TABLE AS", -1),
                    (f"DROP TABLE {name}", "DROP TABLE", -1),
                    (f"CREATE TABLE IF NOT EXISTS {name} AS SELECT 2 AS a", "SELECT 1", 1),
                    (f"DROP TABLE {name}", "DROP TABLE", -1),
                    (f"CREATE TABLE {name} AS SELECT 1 AS a LIMIT 0", "SELECT 0", 0),
                    (f"DROP TABLE {name}", "DROP TABLE", -1),
                    (f"CREATE TABLE {name} AS SELECT 1 AS a WITH DATA", "SELECT 1", 1),
                    (f"DROP TABLE {name}", "DROP TABLE", -1),
                ):
                    cur.execute(statement, prepare=prepare)
                    assert (cur.statusmessage, cur.rowcount) == (tag, rowcount), (prepare, statement)
    finally:
        with c.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {name}")
        c.close()


def test_prepared_create_table_as_command_tag_of_each_run():
    name = f"cmdtag_ctas_again_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    other = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        other.execute(f"CREATE TABLE {name} (a INT)")
        for tag, rowcount in (("CREATE TABLE AS", -1), ("SELECT 2", 2), ("CREATE TABLE AS", -1)):
            cur = c.execute(f"CREATE TABLE IF NOT EXISTS {name} AS SELECT * FROM generate_series(1, 2)", prepare=True)
            assert (cur.statusmessage, cur.rowcount) == (tag, rowcount)
            if tag == "CREATE TABLE AS":
                other.execute(f"DROP TABLE {name}")
    finally:
        other.execute(f"DROP TABLE IF EXISTS {name}")
        other.close()
        c.close()


def test_permission_command_tags():
    prefix = f"cmdtag_priv_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for statement, tag in (
                (f"CREATE ROLE {prefix}_r", "CREATE ROLE"),
                (f"CREATE TABLE {prefix}_t (a INT)", "CREATE TABLE"),
                (f"CREATE SEQUENCE {prefix}_s", "CREATE SEQUENCE"),
                (f"CREATE SCHEMA {prefix}_sch", "CREATE SCHEMA"),
                (f"GRANT USAGE ON SCHEMA {prefix}_sch TO {prefix}_r", "GRANT"),
                (f"REVOKE USAGE ON SCHEMA {prefix}_sch FROM {prefix}_r", "REVOKE"),
                (f"ALTER TABLE {prefix}_t OWNER TO {prefix}_r", "ALTER TABLE"),
                (f"ALTER SEQUENCE {prefix}_s OWNER TO {prefix}_r", "ALTER SEQUENCE"),
                (f"ALTER SCHEMA {prefix}_sch OWNER TO {prefix}_r", "ALTER SCHEMA"),
                (f"CREATE TYPE {prefix}_ty AS ENUM ('a')", "CREATE TYPE"),
                (f"ALTER TYPE {prefix}_ty OWNER TO {prefix}_r", "ALTER TYPE"),
                (f"DROP TYPE {prefix}_ty", "DROP TYPE"),
                (f"CREATE DOMAIN {prefix}_d AS INT", "CREATE DOMAIN"),
                (f"ALTER DOMAIN {prefix}_d OWNER TO {prefix}_r", "ALTER DOMAIN"),
                (f"DROP DOMAIN {prefix}_d", "DROP DOMAIN"),
                (f"CREATE VIEW {prefix}_v AS SELECT 1 AS a", "CREATE VIEW"),
                (f"CREATE FUNCTION {prefix}_f() RETURNS INT AS $$ SELECT 1 $$ LANGUAGE sql", "CREATE FUNCTION"),
                (f"CREATE PROCEDURE {prefix}_p() AS $$ SELECT 1 $$ LANGUAGE sql", "CREATE PROCEDURE"),
                (f"ALTER VIEW {prefix}_v OWNER TO {prefix}_r", "ALTER VIEW"),
                (f"ALTER TABLE {prefix}_v OWNER TO {prefix}_r", "ALTER TABLE"),
                (f"ALTER FUNCTION {prefix}_f() OWNER TO {prefix}_r", "ALTER FUNCTION"),
                (f"ALTER PROCEDURE {prefix}_p() OWNER TO {prefix}_r", "ALTER PROCEDURE"),
                (f"ALTER ROUTINE {prefix}_f() OWNER TO {prefix}_r", "ALTER ROUTINE"),
                (f"ALTER FUNCTION {prefix}_f() SECURITY DEFINER", "ALTER FUNCTION"),
                (f"ALTER PROCEDURE {prefix}_p() SECURITY DEFINER", "ALTER PROCEDURE"),
                (f"ALTER ROUTINE {prefix}_f() SECURITY INVOKER", "ALTER ROUTINE"),
                (f"ALTER PROCEDURE {prefix}_p() RENAME TO {prefix}_p2", "ALTER PROCEDURE"),
                (f"ALTER ROUTINE {prefix}_p2() RENAME TO {prefix}_p", "ALTER ROUTINE"),
                (f"ALTER FUNCTION {prefix}_f() RENAME TO {prefix}_f2", "ALTER FUNCTION"),
                (f"ALTER FUNCTION {prefix}_f2() RENAME TO {prefix}_f", "ALTER FUNCTION"),
                (f"DROP PROCEDURE {prefix}_p", "DROP PROCEDURE"),
                (f"DROP FUNCTION {prefix}_f", "DROP FUNCTION"),
                (f"DROP VIEW {prefix}_v", "DROP VIEW"),
                (f"DROP SEQUENCE {prefix}_s", "DROP SEQUENCE"),
                (f"DROP TABLE {prefix}_t", "DROP TABLE"),
                (f"DROP SCHEMA {prefix}_sch", "DROP SCHEMA"),
                (f"DROP ROLE {prefix}_r", "DROP ROLE"),
            ):
                cur.execute(statement)
                assert cur.statusmessage == tag, (statement, cur.statusmessage)
    finally:
        c.close()


def test_import_database_returns_no_rows(tmp_path):
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            for prepare in (False, True):
                database = f"cmdtag_seq_{os.getpid()}_{int(prepare)}"
                export = tmp_path / f"sequence_{int(prepare)}"
                cur.execute(f"CREATE DATABASE {database}")
                with psycopg.connect(**{**conn_kwargs(), "dbname": database}, autocommit=True) as d, d.cursor() as dcur:
                    dcur.execute("CREATE SEQUENCE cmdtag_s START 10")
                    dcur.execute("SELECT nextval('cmdtag_s')")
                    dcur.execute(f"EXPORT DATABASE '{export}'")
                    dcur.execute("DROP SEQUENCE cmdtag_s")
                    dcur.execute(f"IMPORT DATABASE '{export}'", prepare=prepare)
                    assert (dcur.statusmessage, dcur.description, dcur.nextset()) == (
                        "IMPORT DATABASE",
                        None,
                        None,
                    ), prepare
                    dcur.execute("SELECT nextval('cmdtag_s')")
                    assert dcur.fetchone() == (11,), prepare
                cur.execute(f"DROP DATABASE {database}")
    finally:
        c.close()


def test_execute_reports_the_prepared_statement_tag(tmp_path):
    prefix = f"cmdtag_exec_{os.getpid()}"
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE TABLE {prefix}_t (id INT PRIMARY KEY, v TEXT)")
            cur.execute(f"CREATE TABLE {prefix}_s (id INT, v TEXT)")
            cur.execute(f"INSERT INTO {prefix}_s VALUES (1, 'x'), (3, 'y')")
            cur.execute(
                f"PREPARE {prefix}_merge AS MERGE INTO {prefix}_t t USING {prefix}_s s ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)"
            )
            cur.execute(f"PREPARE {prefix}_copy AS COPY {prefix}_t TO '{tmp_path / 'rows.csv'}'")
            cur.execute(f"PREPARE {prefix}_truncate AS TRUNCATE {prefix}_t")
            for prepare in (False, True):
                for name, tag, rowcount in (
                    ("merge", "MERGE 2", 2),
                    ("copy", "COPY 2", 2),
                    ("truncate", "TRUNCATE TABLE", -1),
                ):
                    cur.execute(f"EXECUTE {prefix}_{name}", prepare=prepare)
                    assert (cur.statusmessage, cur.rowcount) == (tag, rowcount), (prepare, name, cur.statusmessage)
            cur.execute(f"DROP TABLE {prefix}_t")
            cur.execute(f"DROP TABLE {prefix}_s")
    finally:
        c.close()
