import pytest
from shell_harness import ShellTest, shell  # noqa: F401



def test_trace(shell, tmp_path):
    temp_dir = tmp_path / 'http_logging_dir'
    temp_dir.mkdir()
    temp_file = temp_dir / 'myfile'

    test = (
        ShellTest(shell)
        .statement("CALL enable_logging('FileSystem', level = 'trace', storage = 'shell_log_storage');")
        .statement(f"copy (select 1 as a) to '{temp_file}'")
    )
    result = test.run()
    result.check_stdout("TRACE:")


# FIXME: DUCKDB_LOG_DEBUG hasn't been used anywhere yet.
# def test_debug(shell):
#     test = (
#         ShellTest(shell)
#         .statement("CALL enable_logging(level = 'debug', storage = 'shell_log_storage');")
#         .statement("SELECT 42;")
#     )
#
#     result = test.run()
#     result.check_stdout("DEBUG:")


@pytest.mark.skip(reason='serened logs queries at DEBUG level, with their duration; DuckDB at INFO')
def test_info(shell):
    probe = ShellTest(shell).statement("LOAD HTTP;").run()
    if probe.status_code != 0:
        pytest.skip("DuckDB HTTP extension not installed/available")

    test = (
        ShellTest(shell)
        .statement("CALL enable_logging(level = 'info', storage = 'shell_log_storage');")
        .statement("LOAD HTTP;")
    )

    result = test.run()
    result.check_stdout("INFO:")
    result.check_stdout("LOAD HTTP")


def test_warning(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement("COMMIT")
        .statement("SELECT 1 AS one")
    )

    result = test.run()
    assert result.stderr == "WARNING:\nthere is no transaction in progress"
    assert result.stdout.splitlines() == ["one", "1"]
    assert result.status_code == 0


@pytest.mark.parametrize("statement, warning", [
    ("SELECT write_log('a deprecated call', level := 'warning')", "a deprecated call"),
    ("COMMIT", "there is no transaction in progress"),
])
def test_warning_as_error(shell, statement, warning):
    test = ShellTest(shell)
    test.statement("SET warnings_as_errors = true")
    test.statement(statement)
    result = test.run()
    result.check_stderr(warning)
    assert "WARNING" not in result.stderr
    assert result.status_code == 1


# Make sure that the same warning is not printed multiple times
def test_multiple_warnings(shell):
    values = "(VALUES (1.5::DECIMAL(38,24)), (NULL::NUMERIC))"
    test = ShellTest(shell).statement(
        f"SELECT count(*) AS n FROM {values} a, {values} b, {values} c"
    )

    result = test.run()
    assert result.stderr.count("WARNING:") == 1
    result.check_stderr("Potential loss of decimal precision while resolving a VALUES column")
    result.check_stdout("8")
