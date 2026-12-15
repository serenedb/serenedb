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

def test_mode_insert_table(shell):
    test = (
        ShellTest(shell)
        .statement(".mode box mytable")
    )

    result = test.run()
    result.check_stderr("TABLE argument can only be used with .mode insert")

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

@pytest.mark.parametrize("mode,expected", [
    ("duckbox", "3 rows\n1 row\n0 rows"),
    ("box", "3 rows\n1 row\n0 rows"),
    ("table", "3 rows\n1 row\n0 rows"),
    ("column", "3 rows\n1 row\n0 rows"),
    ("markdown", "3 rows\n1 row\n0 rows"),
    ("latex", "3 rows\n1 row\n0 rows"),
    ("json", "[{},\n{},\n{}]\n[{}]\n[]"),
    ("jsonlines", "{}\n{}\n{}\n{}"),
    ("html", "<tr></tr>\n" * 6 + "<tr></tr>"),
    ("insert t", "INSERT INTO t DEFAULT VALUES;\n" * 3 + "INSERT INTO t DEFAULT VALUES;"),
])
def test_result_without_columns(shell, mode, expected):
    test = (
        ShellTest(shell)
        .statement(f".mode {mode}")
        .statement("SELECT FROM range(3)")
        .statement("SELECT")
        .statement("SELECT WHERE false")
    )

    result = test.run()
    assert result.stdout == expected


def test_csv_without_columns(shell):
    test = ShellTest(shell, ["-csv"]).statement("SELECT FROM range(3)").statement("SELECT 1 AS a")
    result = test.run_raw("\n".join(s + ";" for s in test.statements))
    assert result.stdout == "a\n1"


def test_long_result_without_columns(shell):
    test = (
        ShellTest(shell)
        .statement(".large_number_rendering footer")
        .statement("SELECT FROM range(5000000)")
    )

    result = test.run()
    result.check_stdout("5.00 million rows (5000000 total)")


def test_long_type_empty_result(shell):
    test = (
        ShellTest(shell)
        .statement(".maxwidth 80")
        .statement("select * from (values ({'thisisalongfieldnamethatresultsinalongtypename': 42, 'thisisyetanotherlongfieldname': 84})) t(s) limit 0;")
    )

    result = test.run()
    result.check_stdout("thisisalongfieldnamethatresultsinalongtypename")
