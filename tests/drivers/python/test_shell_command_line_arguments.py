# fmt: off

import pytest
import subprocess
import sys
from typing import List
import os
from pathlib import Path
from shell_harness import ShellTest, shell  # noqa: F401

def test_missing_arg(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT 42")
        .add_argument("-xyz")
    )
    result = test.run()
    result.check_stderr("Unrecognized option")
    result.check_stderr("xyz")

def test_headers(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT 42 as wilbur")
        .add_argument("-csv", "-header")
    )
    result = test.run()
    result.check_stdout("wilbur")

def test_no_headers(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT 42 as wilbur")
        .add_argument("-csv", "-noheader")
    )
    result = test.run()
    result.check_not_exist("wilbur")

def test_command(shell):
    test = (
        ShellTest(shell)
        .add_argument("-c", "SELECT 42")
    )
    result = test.run()
    result.check_stdout("42")

def test_command_unterminated_block_comment(shell):
    test = ShellTest(shell).add_argument("-c", "SELECT 1/*;")
    result = test.run()
    assert result.status_code == 1
    assert result.stdout == ""
    result.check_stderr('Parser Error: unterminated /* comment at or near "/*;"')

def test_version(shell):
    test = (
        ShellTest(shell)
        .add_argument("-version")
    )
    result = test.run()
    result.check_stdout("SereneDB ")

def test_secrets_are_shown_only_with_unredacted(shell):
    query = "SELECT secret_string FROM sdb_secrets(redact=false)"
    secret = "CREATE SECRET shown (TYPE s3, KEY_ID 'some_id', SECRET 'some_secret')"
    result = ShellTest(shell).statement(secret).statement(query).run()
    assert result.status_code == 1
    result.check_stderr("Displaying unredacted secrets is disabled")
    result = ShellTest(shell).add_argument("-unredacted").statement(secret).statement(query).run()
    result.check_stdout("secret=some_secret")

def test_secrets_are_shown_only_with_unredacted(shell):
    query = "SELECT secret_string FROM sdb_secrets(redact=false)"
    secret = "CREATE SECRET shown (TYPE s3, KEY_ID 'some_id', SECRET 'some_secret')"
    result = ShellTest(shell).statement(secret).statement(query).run()
    assert result.status_code == 1
    result.check_stderr("Displaying unredacted secrets is disabled")
    result = ShellTest(shell).add_argument("-unredacted").statement(secret).statement(query).run()
    result.check_stdout("secret=some_secret")

def test_csv_options(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT 42 a, NULL b")
        .add_argument("-csv", "-nullvalue", "MYNULL", "-separator", "MYSEP")
    )
    result = test.run()
    result.check_stdout("42MYSEPMYNULL")

def test_echo(shell):
    test = (
        ShellTest(shell, ['-echo'])
        .statement("SELECT 42;")
    )
    result = test.run()
    result.check_stdout("SELECT 42")

def test_file_argument_is_refused(shell, tmp_path):
    db = tmp_path / "some.db"
    result = ShellTest(shell).add_argument(str(db), "SELECT 42").run()
    assert result.status_code == 1
    result.check_stderr(f'cannot open "{db}": the shell works in memory and opens no database files')
    assert not db.exists()

# fmt: on
