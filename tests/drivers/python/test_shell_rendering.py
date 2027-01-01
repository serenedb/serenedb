# fmt: off

import pytest
import subprocess
import sys
from typing import List
import os
from pathlib import Path
from shell_harness import ShellTest, shell  # noqa: F401


@pytest.mark.parametrize("dot_command", [
    ".mode box",
    ""
])
def test_left_align(shell, dot_command):
    args = ['-box'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement(".width 5")
        .statement(f'select 100 AS r')
    )

    result = test.run()
    result.check_stdout("│ 100   │")

def test_right_align(shell):
    test = (
        ShellTest(shell)
        .statement(".mode box")
        .statement(".width -5")
        .statement(f'select 100 AS r')
    )

    result = test.run()
    result.check_stdout("│   100 │")

@pytest.mark.parametrize("dot_command", [
    ".mode table",
    ""
])
def test_table(shell, dot_command):
    args = ['-table'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("select 42 a, 'hello' str")
    )

    result = test.run()
    result.check_stdout([
        "+----+-------+",
        "| a  |  str  |",
        "+----+-------+",
        "| 42 | hello |",
        "+----+-------+",
    ])

@pytest.mark.parametrize("dot_command", [
    ".mode markdown",
    ""
])
def test_markdown(shell, dot_command):
    args = ['-markdown'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("select 42 a, 'hello' str")
    )

    result = test.run()
    result.check_stdout("| a  |  str  |")

@pytest.mark.parametrize("mode, expected", [
    ("column", [
        "id    name        total",
        "----  -------  --------",
        "1     été            25",
        "20    NULL         1000",
        "300   漢字         -125",
    ]),
    ("table", [
        "+------+---------+----------+",
        "|  id  |  name   |  total   |",
        "+------+---------+----------+",
        "| 1    | été     |       25 |",
        "| 20   | NULL    |     1000 |",
        "| 300  | 漢字    |     -125 |",
        "+------+---------+----------+",
    ]),
    ("box", [
        "┌──────┬─────────┬──────────┐",
        "│  id  │  name   │  total   │",
        "├──────┼─────────┼──────────┤",
        "│ 1    │ été     │       25 │",
        "│ 20   │ NULL    │     1000 │",
        "│ 300  │ 漢字    │     -125 │",
        "└──────┴─────────┴──────────┘",
    ]),
    ("markdown", [
        "|  id  |  name   |  total   |",
        "|-----:|---------|---------:|",
        "| 1    | été     |       25 |",
        "| 20   | NULL    |     1000 |",
        "| 300  | 漢字    |     -125 |",
    ]),
])
def test_column_widths_and_alignment(shell, mode, expected):
    test = (
        ShellTest(shell)
        .statement(f".mode {mode}")
        .statement(".width 4 7 -8")
        .statement(
            "SELECT * FROM (VALUES (1, 'été', 25), (20, NULL, 1000), (300, '漢字', -125)) t(id, name, total)")
    )

    result = test.run()
    result.check_stdout(expected)

def test_duckbox_hidden_rows(shell):
    test = (
        ShellTest(shell)
        .statement(".maxrows 4")
        .statement(
            "SELECT i AS id, CASE WHEN i <> 2 THEN 'customer ' || i END AS name, i * 100 AS total FROM range(1, 13) t(i)")
    )

    result = test.run()
    result.check_stdout([
        "┌───────┬─────────────┬───────┐",
        "│  id   │    name     │ total │",
        "│ int64 │   varchar   │ int64 │",
        "├───────┼─────────────┼───────┤",
        "│     1 │ customer 1  │   100 │",
        "│     2 │ NULL        │   200 │",
        "│     · │  ·          │    ·  │",
        "│     · │  ·          │    ·  │",
        "│     · │  ·          │    ·  │",
        "│    11 │ customer 11 │  1100 │",
        "│    12 │ customer 12 │  1200 │",
        "└───────┴─────────────┴───────┘",
        "  12 rows (4 shown) 3 columns",
    ])

def test_duckbox_last_rows_of_two_chunks(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT i AS id, CASE WHEN i <> 2040 THEN 'row ' || i END AS name FROM range(2058) t(i)")
    )

    result = test.run()
    result.check_stdout([
        *(f"│  {i} │ {'NULL' if i == 2040 else f'row {i}':<8} │" for i in range(2038, 2058)),
        "└───────┴──────────┘",
    ])

def test_duckbox_hidden_columns(shell):
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement(
            "SELECT repeat('abcde', 10) AS column_1, 'value 2' AS column_2, 3000 AS column_3, 'value 4' AS column_4, "
            "5000 AS column_5, 'value 6' AS column_6, 7000 AS column_7, 'value 8' AS column_8")
    )

    result = test.run()
    result.check_stdout([
        "┌──────────────────────────────┬──────────┬──────────┬───┬──────────┬──────────┐",
        "│           column_1           │ column_2 │ column_3 │ \u2026 │ column_7 │ column_8 │",
        "│           varchar            │ varchar  │  int32   │ \u2026 │  int32   │ varchar  │",
        "├──────────────────────────────┼──────────┼──────────┼───┼──────────┼──────────┤",
        "│ abcdeabcdeabcdeabcdeabcdeab\u2026 │ value 2  │     3000 │ \u2026 │     7000 │ value 8  │",
        "└──────────────────────────────┴──────────┴──────────┴───┴──────────┴──────────┘",
        "  1 rows          use .last to show entire result          8 columns (5 shown)",
    ])

def test_duckbox_hidden_rows_beside_hidden_columns(shell):
    columns = ', '.join(f"'some longer text ' || i AS t{t}" for t in range(1, 8))
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement(".maxrows 4")
        .statement(f"SELECT i, {columns} FROM range(12) t(i);")
    )

    result = test.run()
    dots = "\u2502     \u00b7 \u2502         \u00b7           \u2502 \u2026 \u2502         \u00b7           \u2502         \u00b7           \u2502\n"
    result.check_stdout(dots * 3)

def test_latex_aligns_by_type(shell):
    test = (
        ShellTest(shell)
        .statement(".mode latex")
        .statement(
            "SELECT 42 AS a, 'hello' AS str, 5::HUGEINT AS h, 1.5::DECIMAL(2,1) AS d, 2.5::DOUBLE AS f, true AS b")
    )

    result = test.run()
    result.check_stdout([
        "\\begin{tabular}{|rllrrl|}",
        "\\hline",
        "a  &  str  & h &  d  &  f  &  b   \\\\",
        "\\hline",
        "42 & hello & 5 & 1.5 & 2.5 & true \\\\",
        "\\hline",
        "\\end{tabular}",
    ])

def test_mode_insert_table(shell):
    test = (
        ShellTest(shell)
        .statement(".mode box mytable")
    )

    result = test.run()
    result.check_stderr("TABLE argument can only be used with .mode insert")

def test_mode_insert_statements(shell):
    test = (
        ShellTest(shell)
        .statement(".mode insert my_table")
        .statement("SELECT 1 AS id, 'it''s' AS \"Name\", 'a' || chr(10) || 'b''c' || chr(13) AS s, NULL AS n, '' AS e")
        .statement(".headers off")
        .statement("SELECT 2.5 AS x, true AS b, chr(10) AS s")
    )

    result = test.run()
    result.check_stdout([
        "INSERT INTO my_table(id,\"Name\",s,n,e) "
        "VALUES(1,'it''s',concat('a', chr(10), 'b''c', chr(13), ''),NULL,'');",
        "INSERT INTO my_table VALUES(2.5,'true',concat('', chr(10), ''));",
    ])

def test_mode_box_newline(shell):
    test = (
        ShellTest(shell)
        .statement(".mode box")
        .statement("select '\n' c;")
    )

    result = test.run()
    result.check_stdout("\\n")

def test_mode_markdown_pipe(shell):
    test = (
        ShellTest(shell)
        .statement(".mode markdown")
        .statement("select 'val || other_val' c;")
    )

    result = test.run()
    result.check_stdout("\\|\\|")

def test_mode_json_null(shell):
    test = (
        ShellTest(shell)
        .statement(".mode json")
        .statement("select NULL as my_val;")
    )

    result = test.run()
    result.check_stdout("null")

def test_mode_json_escapes(shell):
    test = (
        ShellTest(shell)
        .statement(".mode jsonlines")
        .statement("select 'test' as name, [4, 5, 6] a, {'key': 7} s;")
    )

    result = test.run()
    result.check_stdout('{"name":"test","a":[4,5,6],"s":{"key":7}}')


def test_mode_json_nested_variant(shell):
    test = (
        ShellTest(shell)
        .statement(".mode json")
        .statement("SELECT [{'a': 1, 'b': [1]}::VARIANT] AS v;")
    )

    result = test.run()
    result.check_stdout('{"v":[{"a":1,"b":[1]}]}')


def test_mode_json_empty_result(shell):
    test = (
        ShellTest(shell)
        .statement(".mode json")
        .statement("SELECT 42 AS x WHERE 1=0;")
    )

    result = test.run()
    result.check_stdout("[]")


def test_mode_json_boolean(shell):
    test = (
        ShellTest(shell)
        .statement(".mode json")
        .statement("SELECT true AS pos, false AS neg;")
    )

    result = test.run()
    result.check_stdout('"pos":true')
    result.check_stdout('"neg":false')


@pytest.mark.parametrize("mode, before, between, after", [
    ("json", "[", ",\n", "]"),
    ("jsonlines", "", "\n", ""),
])
def test_mode_json_rows(shell, mode, before, between, after):
    test = (
        ShellTest(shell)
        .statement(f".mode {mode}")
        .statement(
            "SELECT i AS \"a\"\"b\", (i + 0.5)::DOUBLE AS f, i::HUGEINT AS h, 2.50::DECIMAL(3,2) AS d, "
            "[i, NULL] AS l, 'x\"y' || chr(10) AS s, '{\"k\":1}'::JSON AS j, nullif(i, 1) AS n "
            "FROM range(2) t(i) ORDER BY i")
    )

    result = test.run()
    assert result.stdout == before + between.join([
        r'{"a\"b":0,"f":0.5,"h":"0","d":"2.50","l":[0,null],"s":"x\"y\n","j":{"k":1},"n":0}',
        r'{"a\"b":1,"f":1.5,"h":"1","d":"2.50","l":[1,null],"s":"x\"y\n","j":{"k":1},"n":null}',
    ]) + after

def test_long_type_empty_result(shell):
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement("select * from (values ({'thisisalongfieldnamethatresultsinalongtypename': 42, 'thisisyetanotherlongfieldname': 84})) t(s) limit 0;")
    )

    result = test.run()
    result.check_stdout("thisisalongfieldnamethatresultsinalongtypename")
