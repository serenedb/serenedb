# fmt: off

import pytest
import subprocess
import sys
from typing import List
import os
from shell_harness import ShellTest, shell  # noqa: F401

lineitem_ddl = 'CREATE TABLE lineitem(l_orderkey BIGINT NOT NULL, l_partkey BIGINT NOT NULL, l_suppkey BIGINT NOT NULL, l_linenumber BIGINT NOT NULL, l_quantity DECIMAL(15,2) NOT NULL, l_extendedprice DECIMAL(15,2) NOT NULL, l_discount DECIMAL(15,2) NOT NULL, l_tax DECIMAL(15,2) NOT NULL, l_returnflag VARCHAR NOT NULL, l_linestatus VARCHAR NOT NULL, l_shipdate DATE NOT NULL, l_commitdate DATE NOT NULL, l_receiptdate DATE NOT NULL, l_shipinstruct VARCHAR NOT NULL, l_shipmode VARCHAR NOT NULL, l_comment VARCHAR NOT NULL);'

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
@pytest.mark.skip(reason="checks the colours of DuckDB's highlighting; the shell tests run with NO_COLOR")
def test_incorrect_column(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_errors on")
        .statement(".highlight_color error red bold")
        .statement(lineitem_ddl)
        .statement('select * from lineitem where l_extendedpric=5;')
    )
    result = test.run()
    result.check_stderr('\x1b[31ml_extendedprice')

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
@pytest.mark.skip(reason="checks the colours of DuckDB's highlighting; the shell tests run with NO_COLOR")
def test_missing_table(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_errors on")
        .statement(".highlight_color error red bold")
        .statement(lineitem_ddl)
        .statement('select * from lineite where l_extendedprice=5;')
    )
    result = test.run()
    result.check_stderr('\x1b[31mlineitem')

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
@pytest.mark.skip(reason="checks the colours of DuckDB's highlighting; the shell tests run with NO_COLOR")
def test_long_error(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_errors on")
        .statement(".highlight_color error red bold")
        .statement(lineitem_ddl)
        .statement('''SELECT
      l_returnflag,
      l_linestatus,
      sum(l_quantity) AS sum_qty,
      sum(l_extendedprice) AS sum_base_price,
      sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
      sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
      avg(l_quantity) AS avg_qty,
      avg(l_extendedprice) AS avg_price,
      avg(l_discount) AS avg_disc,
      count(*) AS count_order
  FROM
      lineitem
  WHERE
      l_shipdate <= CAST('1998-09-02' AS date) + timestamp '2020-01-01'
  GROUP BY
      l_returnflag,
      l_linestatus
  ORDER BY
      l_returnflag,
      l_linestatus;''')
    )
    result = test.run()
    result.check_stderr('\x1b[31m')

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
@pytest.mark.skip(reason="checks the colours of DuckDB's highlighting; the shell tests run with NO_COLOR")
def test_single_quotes_in_error(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_errors on")
        .statement(".highlight_color error red bold")
        .statement("select \"I'm an error\"")
    )
    result = test.run()
    result.check_stderr('\x1b[31m')

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
@pytest.mark.skip(reason="checks the colours of DuckDB's highlighting; the shell tests run with NO_COLOR")
def test_double_quotes_in_error(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_errors on")
        .statement(".highlight_color error red bold")
        .statement("select error('''I\"m an error''')")
    )
    result = test.run()
    result.check_stderr('\x1b[31m')

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
def test_unterminated_quote(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_errors on")
        .statement(".highlight_color error red bold")
        .statement("select error('I''m an error')")
    )
    result = test.run()
    result.check_stderr('I\'m an error')

@pytest.mark.parametrize("mode", ["-csv", "-list", "-json", "-jsonlines", "-html", "-markdown", "-agent"])
def test_query_failing_before_its_first_row_prints_nothing(shell, mode):
    result = ShellTest(shell, [mode, "-c", "SELECT printf('%d') AS x"]).run()
    assert result.status_code == 1
    assert result.stdout == ""
    result.check_stderr('Argument index')

@pytest.mark.parametrize("mode, expected", [("-csv", "x"), ("-list", "x"), ("-json", "[]")])
def test_empty_result_still_prints_its_header(shell, mode, expected):
    result = ShellTest(shell, [mode, "-c", "SELECT 42 AS x WHERE false"]).run()
    assert result.stdout == expected

def test_an_aborted_transaction_takes_no_statement_until_rollback(shell):
    test = (
        ShellTest(shell, ["-csv", "-noheader"])
        .statement("BEGIN")
        .statement("SELECT * FROM missing_table")
        .statement("SELECT 'inside'")
        .statement("ROLLBACK")
        .statement("SELECT 'after'")
    )
    result = test.run()
    result.check_stderr("current transaction is aborted, commands ignored until end of transaction block")
    assert result.stdout == "after"
