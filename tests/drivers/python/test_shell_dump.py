# fmt: off

import pytest
import subprocess
import sys
from typing import List
import os
from pathlib import Path
from shell_harness import ShellTest, shell  # noqa: F401

def test_dump_create(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (i INTEGER);")
        .statement(".changes off")
        .statement("INSERT INTO a VALUES (42);")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout('CREATE TABLE a(i INTEGER)')
    result.check_stdout('INSERT INTO a VALUES(42);')
    result.check_stdout('COMMIT')

@pytest.mark.parametrize("pattern", [
    "a",
    "a%"
])
def test_dump_specific(shell, pattern):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (i INTEGER);")
        .statement("CREATE TABLE b (i INTEGER);")
        .statement(".changes off")
        .statement("INSERT INTO a VALUES (42);")
        .statement(f".dump {pattern}")
    )
    result = test.run()
    result.check_stdout('CREATE TABLE a(i INTEGER)')
    result.check_not_exist('CREATE TABLE b')

# Original comment: more types, tables and views
def test_dump_mixed(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (d DATE, k FLOAT, t TIMESTAMP);")
        .statement("CREATE TABLE b (c INTEGER);")
        .statement(".changes off")
        .statement("INSERT INTO a VALUES (DATE '1992-01-01', 0.3, NOW());")
        .statement("INSERT INTO b SELECT * FROM range(0,10);")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout('CREATE TABLE a(d DATE, k FLOAT, t TIMESTAMP);')

@pytest.mark.skip(reason="a '\\xAA\\xBB' literal is PostgreSQL's hex bytea input in serened, which has no per-byte escapes")
def test_dump_blobs(shell):
    test = (
        ShellTest(shell)
        .statement("create table test(t VARCHAR, b BLOB);")
        .statement(".changes off")
        .statement("insert into test values('literal blob', '\\x07\\x08\\x09');")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout("'\\x07\\x08\\x09'")

def test_dump_newline(shell):
    test = (
        ShellTest(shell)
        .statement("create table newline_data as select concat(chr(10), '\n') s;")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout("concat")
    result.check_stdout("chr(10)")

def test_dump_indexes(shell):
    test = (
        ShellTest(shell)
        .statement("create table integer(i int);")
        .statement("create index i_index on integer(i);")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout("CREATE INDEX i_index")

def test_dump_views(shell):
    test = (
        ShellTest(shell)
        .statement("create table integer(i int);")
        .statement("create view v1 as select * from integer;")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout("CREATE VIEW v1")

def _database(shell):
    return ShellTest(shell).statement("CREATE DATABASE shop;").statement("USE shop;")

def test_dump_schema_qualified(shell):
    test = (
        _database(shell)
        .statement("CREATE SCHEMA other;")
        .statement("CREATE TABLE other.t_in_other(a INT);")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout('CREATE SCHEMA IF NOT EXISTS other;')
    result.check_stdout('CREATE TABLE other.t_in_other(a INTEGER);')
    result.check_stdout('COMMIT')

def test_dump_schema_with_data(shell):
    test = (
        _database(shell)
        .statement("CREATE SCHEMA test_schema;")
        .statement("CREATE TABLE test_schema.tbl(x INT, y VARCHAR);")
        .statement(".changes off")
        .statement("INSERT INTO test_schema.tbl VALUES (1, 'hello'), (2, 'world');")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout('CREATE SCHEMA IF NOT EXISTS test_schema;')
    result.check_stdout('CREATE TABLE test_schema.tbl(x INTEGER, y VARCHAR);')
    result.check_stdout("INSERT INTO test_schema.tbl VALUES(1,'hello');")
    result.check_stdout('COMMIT')

def test_dump_multiple_schemas(shell):
    test = (
        _database(shell)
        .statement("CREATE SCHEMA s1;")
        .statement("CREATE SCHEMA s2;")
        .statement("CREATE TABLE s1.t1(a INT);")
        .statement("CREATE TABLE s2.t2(b INT);")
        .statement(".changes off")
        .statement("INSERT INTO s1.t1 VALUES (10);")
        .statement("INSERT INTO s2.t2 VALUES (20);")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout('CREATE SCHEMA IF NOT EXISTS s1;')
    result.check_stdout('CREATE SCHEMA IF NOT EXISTS s2;')
    result.check_stdout('INSERT INTO s1.t1 VALUES(10);')
    result.check_stdout('INSERT INTO s2.t2 VALUES(20);')

def test_dump_quoted_schema(shell):
    test = (
        _database(shell)
        .statement('CREATE SCHEMA "my-schema";')
        .statement('CREATE TABLE "my-schema"."my-table"(a INT);')
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout('CREATE SCHEMA IF NOT EXISTS "my-schema";')
    result.check_stdout('CREATE TABLE "my-schema"."my-table"(a INTEGER);')

def test_dump_if_not_exists(shell):
    test = (
        _database(shell)
        .statement("CREATE SCHEMA other;")
        .statement("CREATE TABLE IF NOT EXISTS other.tbl(x INT);")
        .statement(".changes off")
        .statement("INSERT INTO other.tbl VALUES (42);")
        .statement(".dump")
    )
    result = test.run()
    result.check_stdout('CREATE SCHEMA IF NOT EXISTS other;')
    result.check_stdout('INSERT INTO other.tbl VALUES(42);')
    result.check_stdout('COMMIT')

def test_dump_creates_the_database_again(shell):
    made = (
        _database(shell)
        .statement("CREATE SCHEMA s;")
        .statement("CREATE TABLE s.parent(id INT PRIMARY KEY);")
        .statement("CREATE TABLE child(id SERIAL, parent INT REFERENCES s.parent (id));")
        .statement("CREATE VIEW both_tables AS SELECT c.id, p.id AS parent FROM child c JOIN s.parent p ON p.id = c.parent;")
        .statement("CREATE TABLE pg_temp.left_out(a INT);")
        .statement(".changes off")
        .statement("INSERT INTO s.parent VALUES (7);")
        .statement("INSERT INTO child (parent) VALUES (7), (7);")
        .statement(".dump")
    ).run()
    assert made.status_code == 0, made.stderr
    made.check_not_exist("left_out")
    again = (
        _database(shell)
        .statement(".mode csv")
        .statement(".changes off")
        .statement(made.stdout)
        .statement("INSERT INTO public.child (parent) VALUES (7)")
        .statement("SELECT max(id) AS id, count(*) AS n, min(parent) AS parent FROM public.both_tables")
    ).run()
    assert again.status_code == 0, again.stderr
    again.check_stdout("3,3,7")

def test_dump_keeps_every_table_and_no_generated_value(shell):
    made = (
        _database(shell)
        .statement("CREATE SCHEMA s;")
        .statement("CREATE TABLE same(x INT);")
        .statement("CREATE TABLE s.same(x INT);")
        .statement("CREATE TABLE computed(x INT, y INT GENERATED ALWAYS AS (x + 1) STORED);")
        .statement(".changes off")
        .statement("INSERT INTO same VALUES (1);")
        .statement("INSERT INTO s.same VALUES (2), (3);")
        .statement("INSERT INTO computed (x) VALUES (4);")
        .statement(".dump")
    ).run()
    assert made.status_code == 0, made.stderr
    made.check_not_exist(";;")
    made.check_not_exist("CREATE SCHEMA IF NOT EXISTS public")
    again = (
        _database(shell)
        .statement(".mode csv")
        .statement(".changes off")
        .statement(made.stdout)
        .statement(
            "SELECT (SELECT sum(x) FROM public.same) AS a, (SELECT sum(x) FROM s.same) AS b, "
            "(SELECT sum(y) FROM public.computed) AS c")
    ).run()
    assert again.status_code == 0, again.stderr
    again.check_stdout("1,5,5")

def test_dump_follows_the_text_of_a_function(shell):
    made = (
        _database(shell)
        .statement("CREATE FUNCTION added(x INT) RETURNS INT LANGUAGE sql IMMUTABLE RETURN x + 1;")
        .statement("CREATE FUNCTION by_text(x INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT added(x)';")
        .statement("CREATE TABLE made(a INT CHECK (by_text(a) > 1), b INT DEFAULT by_text(1));")
        .statement(".changes off")
        .statement("INSERT INTO made (a) VALUES (1);")
        .statement(".dump")
    ).run()
    assert made.status_code == 0, made.stderr
    again = (
        _database(shell)
        .statement(".mode csv")
        .statement(".changes off")
        .statement(made.stdout)
        .statement("SELECT a, b FROM public.made")
    ).run()
    assert again.status_code == 0, again.stderr
    again.check_stdout("1,2")

def test_dump_creates_the_objects_of_a_session_again(shell):
    made = (
        ShellTest(shell)
        .statement("CREATE TABLE a(i INT);")
        .statement("CREATE MACRO rows_of_a() AS (SELECT count(*) FROM a);")
        .statement(".changes off")
        .statement("INSERT INTO a VALUES (42);")
        .statement(".dump")
    ).run()
    assert made.status_code == 0, made.stderr
    again = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement(".changes off")
        .statement(made.stdout)
        .statement("SELECT rows_of_a() AS n, i FROM a")
    ).run()
    assert again.status_code == 0, again.stderr
    again.check_stdout("1,42")
