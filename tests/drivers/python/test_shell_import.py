# fmt: off

import pytest
import subprocess
import sys
from typing import List
import os
from pathlib import Path
from shell_harness import ShellTest, shell, TEST_RESOURCES  # noqa: F401


# test import from a parquet file
def test_import_parquet(shell):
    test = (
        ShellTest(shell)
        .statement(f'.import {TEST_RESOURCES}/duckdb/data/parquet-testing/unsigned.parquet a')
        .statement("SELECT MAX(d) FROM a")
    )

    result = test.run()
    result.check_stdout("18446744073709551615")

# test import from a json file
def test_import_json(shell):
    test = (
        ShellTest(shell)
        .statement(f'.import {TEST_RESOURCES}/duckdb/data/json/example_n.ndjson a')
        .statement("SELECT name FROM a")
    )

    result = test.run()
    result.check_stdout("Broadcast News")


# fmt: on
