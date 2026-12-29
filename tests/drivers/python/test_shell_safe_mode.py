# fmt: off

import os
import pytest
import subprocess
import sys
from typing import List
from shell_harness import ShellTest, shell  # noqa: F401


@pytest.mark.parametrize("command", [".sh ls", "!ls", "! ls", ".cd ..", ".log file", ".import file.csv tbl", ".output out", ".once out", ".excel out", ".read myfile.sql", ".pager more", ".edit", ".web"])
def test_safe_mode_command(shell, command):
    test = (
        ShellTest(shell, ['-safe'])
        .statement(command)
    )
    result = test.run()
    result.check_stderr('cannot be used in -safe mode')


def test_safe_mode_dot_command(shell):
    test = (
        ShellTest(shell)
        .statement('.safe_mode')
        .statement('.sh ls')
    )
    result = test.run()
    result.check_stderr('cannot be used in -safe mode')


def fake_openers(tmp_path, script):
    openers = tmp_path / "bin"
    openers.mkdir()
    for name in ("xdg-open", "open"):
        opener = openers / name
        opener.write_text(f"#!/bin/sh\n{script}\n")
        opener.chmod(0o755)
    return f"{openers}{os.pathsep}{os.environ['PATH']}"


@pytest.mark.parametrize("command", [".once -x", ".once -e", ".output -e", ".excel"])
def test_safe_mode_cancels_an_opener_set_before_it(shell, tmp_path, command):
    marker = tmp_path / "opened"
    test = (
        ShellTest(shell)
        .env_var("PATH", fake_openers(tmp_path, f'touch "{marker}"'))
        .statement(command)
        .statement('.safe_mode')
        .statement('SELECT 42 AS answer')
    )
    result = test.run()
    result.check_stdout('42')
    assert not marker.exists()


def test_an_opener_gets_the_output_outside_safe_mode(shell, tmp_path):
    opened = tmp_path / "opened"
    test = (
        ShellTest(shell)
        .env_var("PATH", fake_openers(tmp_path, f'cp "$1" "{opened}"'))
        .statement('.once -x')
        .statement('SELECT 42 AS answer')
    )
    test.run()
    assert '42' in opened.read_text()


def test_web_opens_the_last_profile(shell, tmp_path):
    opened = tmp_path / "opened.html"
    test = (
        ShellTest(shell)
        .env_var("PATH", fake_openers(tmp_path, f'cp "$1" "{opened}"'))
        .env_var("TEMP", str(tmp_path))
        .statement('EXPLAIN ANALYZE SELECT 42 AS answer')
        .statement('.web')
    )
    result = test.run()
    result.check_stdout('Opening query profile in browser: ')
    assert 'answer' in opened.read_text()


def test_web_without_a_profile(shell):
    result = ShellTest(shell).statement('.web').run()
    assert result.status_code == 1
    result.check_stderr('No query profile available - run EXPLAIN ANALYZE first.')

def test_safe_mode_database_basic(shell):
    test = (
        ShellTest(shell, ['-safe'])
        .statement('CREATE TABLE integers(i INT)')
        .statement('INSERT INTO integers VALUES (1), (2), (3)')
        .statement('SELECT SUM(i) FROM integers')
    )
    result = test.run()
    result.check_stdout("6")

@pytest.mark.parametrize("sql, refusal", [
    ("COPY (SELECT 42) TO 'test.csv'", 'disabled'),
    ("ATTACH '' AS remote (TYPE postgres)", 'enable_external_access is off'),
])
def test_safe_mode_query(shell, sql, refusal):
    test = (
        ShellTest(shell, ['-safe'])
        .statement(sql)
    )
    result = test.run()
    result.check_stderr(refusal)


def test_lock_config(shell):
    arguments = ['-safe']
    test = (
        ShellTest(shell, arguments)
        .statement("SET memory_limit='-1'")
    )
    result = test.run()
    result.check_stderr('locked')

def test_safe_mode_agent_mode(shell):
    result = (
        ShellTest(shell, ['-safe', '-agent'])
        .statement("SELECT current_setting('errors_as_json') AS v")
        .run()
    )
    result.check_stdout("| on |")
    assert "Failed to execute query" not in result.stderr, result.stderr
    assert "configuration has been locked" not in result.stderr, result.stderr

@pytest.mark.parametrize("sql", [
    "PRAGMA disable_optimizer",
    "PRAGMA enable_progress_bar",
    "PRAGMA disable_print_progress_bar",
    "PRAGMA enable_profiling",
    "PRAGMA disable_profiling",
    "PRAGMA verify_parallelism",
    "CALL enable_profiling(format='json')",
    "CALL disable_profiling()",
    "CALL enable_logging('QueryLog')",
    "CALL disable_logging()",
])
def test_lock_config_pragma_and_call(shell, sql):
    test = (
        ShellTest(shell, ['-safe'])
        .statement(sql)
    )
    result = test.run()
    result.check_stderr('the configuration has been locked')

# fmt: on
