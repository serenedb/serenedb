from __future__ import annotations

import psycopg
import pytest
from spec_loader import conn_kwargs


@pytest.fixture()
def conn():
    c = psycopg.connect(**conn_kwargs(), autocommit=True)
    try:
        yield c
    finally:
        c.close()


def run(conn, *statements):
    with conn.cursor() as cur:
        for sql in statements:
            cur.execute(sql)


def error_of(conn, sql, cursor_factory=psycopg.Cursor):
    with cursor_factory(conn) as cur, pytest.raises(psycopg.Error) as raised:
        cur.execute(sql)
    return raised.value.diag


def notices_of(conn, *statements):
    notices = []

    def collect(diag):
        notices.append((diag.severity, diag.sqlstate, diag.message_primary))

    conn.add_notice_handler(collect)
    try:
        run(conn, *statements)
    finally:
        conn.remove_notice_handler(collect)
    return notices


def test_position_counts_characters(conn):
    assert error_of(conn, "SELECT nosuchcol FROM (SELECT 1 AS a) t").statement_position == "8"
    multibyte = "SELECT 'жж', nosuchcol FROM (SELECT 1 AS a) t"
    assert error_of(conn, multibyte).statement_position == "14"
    assert error_of(conn, multibyte, psycopg.ClientCursor).statement_position == "14"


def test_position_in_the_second_statement_of_a_query(conn):
    sql = "SELECT 1; SELECT nosuchcol FROM (SELECT 1 AS a) t"
    assert error_of(conn, sql, psycopg.ClientCursor).statement_position == "18"


@pytest.mark.parametrize(
    "sql, sqlstate, at",
    [
        ("SELECT '2147483648 days'::interval", "22015", "'2147483648 days'::interval"),
        ("SELECT '(1,2'::point", "22P02", "'(1,2'::point"),
        ("SELECT 'ef_nosuch'::regclass", "42P01", "'ef_nosuch'::regclass"),
        ("SELECT b'102'", "22P02", "b'102'"),
        ("SELECT x'1G'", "22P02", "x'1G'"),
        ("INSERT INTO ef_nosuch VALUES (1)", "42P01", "ef_nosuch VALUES (1)"),
        ("INSERT INTO ef_pos VALUES (1, 'x', 3)", "42601", "3)"),
        ("INSERT INTO ef_pos (a) VALUES (1, 2)", "42601", "2)"),
        ("INSERT INTO ef_pos (a) SELECT 1, 2", "42601", "2"),
        ("SELECT 1, 2 UNION SELECT 1", "42601", "1"),
        ("SELECT a FROM ef_pos GROUP BY 9", "42P10", "9"),
        (
            "SELECT count(*) OVER w FROM ef_pos WINDOW w AS (ORDER BY a), w AS (ORDER BY a)",
            "42P20",
            "(ORDER BY a)",
        ),
        ("SELECT * FROM (SELECT 1 INTO ef_into) s", "42601", "ef_into) s"),
        ("SELECT min(generate_series(1, 3)) OVER () FROM ef_pos", "0A000", "generate_series(1, 3)) OVER () FROM ef_pos"),
        ("SELECT row_number() FROM ef_pos", "42809", "row_number() FROM ef_pos"),
        ("SELECT '192.168.1.2/24'::cidr", "22P02", "'192.168.1.2/24'::cidr"),
        ("SELECT 'incorrect type name syntax'::regtype", "42601", "'incorrect type name syntax'::regtype"),
        (
            "SELECT width_bucket('5'::text, ARRAY[3, 4]::integer[])",
            "42883",
            "width_bucket('5'::text, ARRAY[3, 4]::integer[])",
        ),
        ("UPDATE ef_pos SET a = 1, nosuch = 2", "42703", "nosuch = 2"),
        ("SELECT array_agg(DISTINCT a ORDER BY b) FROM ef_pos", "42P10", "b) FROM ef_pos"),
        ("INSERT INTO ef_pos (a, nosuch) VALUES (1, 2)", "42703", "nosuch) VALUES (1, 2)"),
        ("INSERT INTO ef_pos (a, a) VALUES (1, 1)", "42701", "a) VALUES (1, 1)"),
        ("INSERT INTO ef_pos (a, b) VALUES (1)", "42601", "b) VALUES (1)"),
        ("INSERT INTO ef_pos (a, b) SELECT 1", "42601", "b) SELECT 1"),
        ("CALL ef_noproc()", "42883", "ef_noproc()"),
    ],
)
def test_errors_point_at_their_part_of_the_statement(conn, sql, sqlstate, at):
    run(conn, "DROP TABLE IF EXISTS ef_pos", "CREATE TABLE ef_pos (a int, b text)")
    try:
        diag = error_of(conn, sql)
        assert diag.sqlstate == sqlstate
        assert sql[int(diag.statement_position) - 1 :] == at
    finally:
        run(conn, "DROP TABLE ef_pos")


def test_ambiguous_table_reference_points_at_the_reference(conn):
    run(
        conn,
        "DROP SCHEMA IF EXISTS ef_amb CASCADE",
        "CREATE SCHEMA ef_amb",
        "CREATE TABLE ef_amb.excluded (key int PRIMARY KEY, data text)",
    )
    try:
        sql = "INSERT INTO ef_amb.excluded VALUES (1, 'x') ON CONFLICT (key) DO UPDATE SET data = excluded.data"
        diag = error_of(conn, sql)
        assert diag.sqlstate == "42P09"
        assert sql[int(diag.statement_position) - 1 :] == "excluded.data"
    finally:
        run(conn, "DROP SCHEMA ef_amb CASCADE")


def test_constraint_violations_name_their_objects(conn):
    run(
        conn,
        "DROP TABLE IF EXISTS ef_fk",
        "DROP TABLE IF EXISTS ef_p",
        "DROP TABLE IF EXISTS ef_u",
        "DROP TABLE IF EXISTS ef_n",
        "DROP TABLE IF EXISTS ef_c",
        "CREATE TABLE ef_u (a int PRIMARY KEY)",
        "CREATE TABLE ef_n (a int NOT NULL)",
        "CREATE TABLE ef_c (a int CHECK (a > 0))",
        "CREATE TABLE ef_p (a int PRIMARY KEY)",
        "CREATE TABLE ef_fk (a int REFERENCES ef_p (a))",
    )
    unique = error_of(conn, "INSERT INTO ef_u VALUES (1), (1)")
    assert (unique.sqlstate, unique.schema_name, unique.table_name, unique.constraint_name) == (
        "23505",
        "public",
        "ef_u",
        "ef_u_pkey",
    )
    not_null = error_of(conn, "INSERT INTO ef_n VALUES (NULL)")
    assert (
        not_null.sqlstate,
        not_null.schema_name,
        not_null.table_name,
        not_null.column_name,
        not_null.message_detail,
    ) == ("23502", "public", "ef_n", "a", "Failing row contains (null).")
    check = error_of(conn, "INSERT INTO ef_c VALUES (-1)")
    assert (
        check.sqlstate,
        check.schema_name,
        check.table_name,
        check.constraint_name,
        check.message_detail,
    ) == ("23514", "public", "ef_c", "ef_c_a_check", "Failing row contains (-1).")
    foreign = error_of(conn, "INSERT INTO ef_fk VALUES (5)")
    assert (foreign.sqlstate, foreign.schema_name, foreign.table_name, foreign.constraint_name) == (
        "23503",
        "public",
        "ef_fk",
        "ef_fk_a_fkey",
    )


def test_errors_carry_their_source_location(conn):
    diag = error_of(conn, "SELECT nosuchcol FROM (SELECT 1 AS a) t")
    assert diag.source_file and diag.source_function
    assert diag.source_line and diag.source_line.isdigit()
    anonymous = error_of(conn, "SELECT 'incorrect type name syntax'::regtype")
    assert anonymous.source_function.split("::")[-1].isidentifier(), anonymous.source_function


def test_skipped_ddl_sends_notices(conn):
    run(conn, "DROP TABLE IF EXISTS ef_t", "CREATE TABLE ef_t (a int)")
    assert notices_of(conn, "DROP TABLE IF EXISTS ef_missing") == [
        ("NOTICE", "00000", 'table "ef_missing" does not exist, skipping')
    ]
    assert notices_of(conn, "DROP TABLE IF EXISTS ef_nosch.ef_missing") == [
        ("NOTICE", "00000", 'schema "ef_nosch" does not exist, skipping')
    ]
    assert notices_of(conn, "CREATE TABLE IF NOT EXISTS ef_t (a int)") == [
        ("NOTICE", "42P07", 'relation "ef_t" already exists, skipping')
    ]
    assert notices_of(conn, "CREATE SCHEMA IF NOT EXISTS public") == [
        ("NOTICE", "42P06", 'schema "public" already exists, skipping')
    ]
    assert notices_of(conn, "ALTER TABLE IF EXISTS ef_missing ADD COLUMN b int") == [
        ("NOTICE", "00000", 'relation "ef_missing" does not exist, skipping')
    ]
    assert notices_of(
        conn,
        "ALTER TABLE ef_t ADD COLUMN IF NOT EXISTS a int",
        "ALTER TABLE ef_t DROP COLUMN IF EXISTS b",
        "ALTER TABLE ef_t DROP CONSTRAINT IF EXISTS ef_k",
    ) == [
        ("NOTICE", "42701", 'column "a" of relation "ef_t" already exists, skipping'),
        ("NOTICE", "00000", 'column "b" of relation "ef_t" does not exist, skipping'),
        ("NOTICE", "00000", 'constraint "ef_k" of relation "ef_t" does not exist, skipping'),
    ]
    assert notices_of(conn, "DROP FUNCTION IF EXISTS ef_nofn(int)", "DROP PROCEDURE IF EXISTS ef_noproc()") == [
        ("NOTICE", "00000", "function ef_nofn(INTEGER) does not exist, skipping"),
        ("NOTICE", "00000", "procedure ef_noproc() does not exist, skipping"),
    ]
    assert notices_of(
        conn,
        "DROP TRIGGER IF EXISTS ef_tg ON ef_t",
        "DROP TRIGGER IF EXISTS ef_tg ON ef_missing",
    ) == [
        ("NOTICE", "00000", 'trigger "ef_tg" for relation "ef_t" does not exist, skipping'),
        ("NOTICE", "00000", 'relation "ef_missing" does not exist, skipping'),
    ]
    assert notices_of(conn, "DROP ROLE IF EXISTS ef_norole") == [
        ("NOTICE", "00000", 'role "ef_norole" does not exist, skipping')
    ]


def test_comment_on_missing_database_warns(conn):
    assert notices_of(conn, "COMMENT ON DATABASE ef_nodb IS 'x'") == [
        ("WARNING", "3D000", 'database "ef_nodb" does not exist')
    ]


def test_role_membership_notices(conn):
    run(
        conn,
        "DROP ROLE IF EXISTS ef_member",
        "DROP ROLE IF EXISTS ef_group",
        "CREATE ROLE ef_group",
        "CREATE ROLE ef_member",
        "GRANT ef_group TO ef_member",
    )
    assert notices_of(conn, "GRANT ef_group TO ef_member") == [
        (
            "NOTICE",
            "00000",
            'role "ef_member" has already been granted membership in role "ef_group" by role "postgres"',
        )
    ]
    run(conn, "REVOKE ef_group FROM ef_member")
    assert notices_of(conn, "REVOKE ef_group FROM ef_member") == [
        (
            "WARNING",
            "01000",
            'role "ef_member" has not been granted membership in role "ef_group" by role "postgres"',
        )
    ]
    run(conn, "DROP ROLE ef_member", "DROP ROLE ef_group")


def test_job_errors_name_the_job_and_statement(conn):
    run(
        conn,
        "DROP JOB IF EXISTS ef_job",
        "CREATE JOB ef_job AFTER 1 HOUR SUSPENDED AS $$SELECT 1; SELECT 1 / 0;$$",
    )
    try:
        diag = error_of(conn, "EXECUTE JOB ef_job")
        assert diag.sqlstate == "22012"
        assert diag.context == 'job "ef_job" statement 2'
    finally:
        run(conn, "DROP JOB ef_job")


def test_client_min_messages_filters_notices(conn):
    assert notices_of(conn, "SET client_min_messages = warning", "DROP TABLE IF EXISTS ef_missing") == []
    assert notices_of(conn, "RESET client_min_messages", "DROP TABLE IF EXISTS ef_missing") == [
        ("NOTICE", "00000", 'table "ef_missing" does not exist, skipping')
    ]
