# fmt: off

import pytest
import subprocess
import sys
from typing import List
import os
from pathlib import Path
from shell_harness import ShellTest, shell  # noqa: F401


def test_many_tables(shell):
    test = (
        ShellTest(shell)
        .statement('''
CREATE TABLE customer(c_custkey BIGINT NOT NULL, c_name VARCHAR NOT NULL, c_address VARCHAR NOT NULL, c_nationkey INTEGER NOT NULL, c_phone VARCHAR NOT NULL, c_acctbal DECIMAL(15,2) NOT NULL, c_mktsegment VARCHAR NOT NULL, c_comment VARCHAR NOT NULL);
CREATE TABLE lineitem(l_orderkey BIGINT NOT NULL, l_partkey BIGINT NOT NULL, l_suppkey BIGINT NOT NULL, l_linenumber BIGINT NOT NULL, l_quantity DECIMAL(15,2) NOT NULL, l_extendedprice DECIMAL(15,2) NOT NULL, l_discount DECIMAL(15,2) NOT NULL, l_tax DECIMAL(15,2) NOT NULL, l_returnflag VARCHAR NOT NULL, l_linestatus VARCHAR NOT NULL, l_shipdate DATE NOT NULL, l_commitdate DATE NOT NULL, l_receiptdate DATE NOT NULL, l_shipinstruct VARCHAR NOT NULL, l_shipmode VARCHAR NOT NULL, l_comment VARCHAR NOT NULL);
CREATE TABLE nation(n_nationkey INTEGER NOT NULL, n_name VARCHAR NOT NULL, n_regionkey INTEGER NOT NULL, n_comment VARCHAR NOT NULL);
CREATE TABLE orders(o_orderkey BIGINT NOT NULL, o_custkey BIGINT NOT NULL, o_orderstatus VARCHAR NOT NULL, o_totalprice DECIMAL(15,2) NOT NULL, o_orderdate DATE NOT NULL, o_orderpriority VARCHAR NOT NULL, o_clerk VARCHAR NOT NULL, o_shippriority INTEGER NOT NULL, o_comment VARCHAR NOT NULL);
CREATE TABLE part(p_partkey BIGINT NOT NULL, p_name VARCHAR NOT NULL, p_mfgr VARCHAR NOT NULL, p_brand VARCHAR NOT NULL, p_type VARCHAR NOT NULL, p_size INTEGER NOT NULL, p_container VARCHAR NOT NULL, p_retailprice DECIMAL(15,2) NOT NULL, p_comment VARCHAR NOT NULL);
CREATE TABLE partsupp(ps_partkey BIGINT NOT NULL, ps_suppkey BIGINT NOT NULL, ps_availqty BIGINT NOT NULL, ps_supplycost DECIMAL(15,2) NOT NULL, ps_comment VARCHAR NOT NULL);
CREATE TABLE region(r_regionkey INTEGER NOT NULL, r_name VARCHAR NOT NULL, r_comment VARCHAR NOT NULL);
CREATE TABLE supplier(s_suppkey BIGINT NOT NULL, s_name VARCHAR NOT NULL, s_address VARCHAR NOT NULL, s_nationkey INTEGER NOT NULL, s_phone VARCHAR NOT NULL, s_acctbal DECIMAL(15,2) NOT NULL, s_comment VARCHAR NOT NULL);''')
        .statement('.tables')
        .statement('describe lineitem')
        .statement('show tables')
    )

    result = test.run()
    result.check_stdout("decimal")
    result.check_stdout("not null")

def test_long_table_name(shell):
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement(f'create table "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"(i int);')
        .statement('.tables')
    )

    result = test.run()
    result.check_stdout("\u2026")

def test_long_column_name(shell):
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement(f'describe select 42 as "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz";')
    )

    result = test.run()
    result.check_stdout("\u2026")

@pytest.mark.parametrize("name_length", [1, 50, 62, 65, 200])
@pytest.mark.parametrize("default_length", [1, 200])
def test_long_names_and_defaults_fit_the_width(shell, name_length, default_length):
    name = 'n' * name_length
    default = 'd' * default_length
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement(f"CREATE TABLE heroes(\"{name}\" TEXT DEFAULT '{default}', b INTEGER NOT NULL);")
        .statement("DESCRIBE heroes;")
    )

    result = test.run()
    result.check_stderr(None)
    frame = [line for line in result.stdout.splitlines() if line.startswith(('\u250c', '\u2502', '\u2514'))]
    assert len(frame) == 6
    assert len({len(line) for line in frame}) == 1
    assert len(frame[0]) <= 80

def test_long_type_name(shell):
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement('describe select {"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz": 42} as a;')
    )

    result = test.run()
    result.check_stdout("\u2026")

def test_long_type_and_column_name(shell):
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement('describe select {"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz": 42} as "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz";')
    )

    result = test.run()
    result.check_stdout("\u2026")

def test_table_rendering_db(shell):
    test = (
        ShellTest(shell)
        .statement('create database first')
        .statement('create schema first.s1')
        .statement('create database mydb')
        .statement('create schema mydb.s2')
        .statement('create table first.s1.my_tbl(i integer)')
        .statement('create table mydb.s2.other_tbl(i integer)')
        .statement('.tables')
    )

    result = test.run()
    result.check_stdout("first")
    result.check_stdout("s1")
    result.check_stdout("my_tbl")
    result.check_stdout("mydb")
    result.check_stdout("s2")
    result.check_stdout("other_tbl")

def test_search_path_influences_table_name(shell):
    test = (
        ShellTest(shell)
        .statement('create database mydb')
        .statement('create schema mydb.s2')
        .statement('create table mydb.s2.other_tbl(i integer)')
        .statement('use mydb.s2')
        .statement('.tables')
    )

    result = test.run()
    result.check_not_exist("mydb.s2")


def test_qualified_show_tables(shell):
    test = (
        ShellTest(shell)
        .statement("create database shop")
        .statement("create table shop.public.t1 as from range(10)")
        .statement('show tables from shop.public')
    )

    result = test.run()
    result.check_stdout("t1")

def test_a_table_beside_others_is_shown_once(shell):
    columns = ', '.join(f'"a column with quite a long name {i}" INTEGER' for i in range(3))
    test = (
        ShellTest(shell)
        .statement('.maxwidth 80')
        .statement(f'CREATE TABLE first({columns})')
        .statement(f'CREATE TABLE second({columns})')
        .statement('CREATE TABLE narrow(i INTEGER)')
        .statement('.tables')
    )

    result = test.run()
    assert [result.stdout.count(table) for table in ('first', 'second', 'narrow')] == [1, 1, 1], result.stdout

def test_table_frames(shell):
    test = (
        ShellTest(shell)
        .statement('CREATE TABLE t1(a INTEGER NOT NULL, name VARCHAR NOT NULL)')
        .statement('.tables')
        .statement('DESCRIBE t1')
    )

    result = test.run()
    result.check_stdout([
        "── pg_temp ─── ",
        "┌──────────────┐",
        "│      t1      │",
        "│              │",
        "│ a    integer │",
        "│ name varchar │",
        "│              │",
        "│    0 rows    │",
        "└──────────────┘",
    ])
    result.check_stdout([
        "┌───────────────────────┐",
        "│          t1           │",
        "│                       │",
        "│ a    integer not null │",
        "│ name varchar not null │",
        "└───────────────────────┘",
    ])

def test_tables_rendering_large_database(shell):
    test = (
        ShellTest(shell)
        .statement("create database thisisanenormousdatabasenamethatmightoverflowthetablerendering;")
        .statement("create table thisisanenormousdatabasenamethatmightoverflowthetablerendering.public.tbl(i int);")
        .statement('.tables')
    )

    result = test.run()
    result.check_stdout("thisisanenormousdatabasenamethatmightoverflowthetablerendering")
