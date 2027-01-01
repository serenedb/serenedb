# fmt: off

import os
import re

import pytest
from shell_harness import ShellTest, shell, random_filepath, generated_file, TEST_RESOURCES  # noqa: F401


def test_basic(shell):
    test = ShellTest(shell).statement("select 'asdf' as a")
    result = test.run()
    result.check_stdout("asdf")


def test_range(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement("select * from range(10000)")
    )
    result = test.run()
    result.check_stdout("9999")


@pytest.mark.parametrize('generated_file', ["col_1,col_2\n1,2\n10,20"], indirect=True)
def test_import(shell, generated_file):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement(f'.import "{generated_file.as_posix()}" test_table')
        .statement("select * FROM test_table")
    )

    result = test.run()
    result.check_stdout("col_1,col_2\r\n1,2\r\n10,20")


@pytest.mark.parametrize('generated_file', ["42\n84"], indirect=True)
def test_import_sum(shell, generated_file):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (i INTEGER)")
        .statement(f'.import "{generated_file.as_posix()}" a')
        .statement("SELECT SUM(i) FROM a")
    )

    result = test.run()
    result.check_stdout("126")


def test_describe(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement(".headers off")
        .statement(".sep |")
        .statement('.nullvalue ""')
        .statement("CREATE TABLE t0(c0 INT);")
        .statement("DESCRIBE t0;")
    )

    result = test.run()
    result.check_stdout("c0|INTEGER|YES|||")


def test_system_functions(shell):
    test = ShellTest(shell).statement("SELECT 1, current_query() as my_column")

    result = test.run()
    result.check_stdout("SELECT 1, current_query() as my_column")


@pytest.mark.parametrize(
    ["input", "output"],
    [
        ("select LIST_VALUE(1, 2)", "[1, 2]"),
        ("select STRUCT_PACK(x := 3, y := 3)", "{'x': 3, 'y': 3}"),
        ("select STRUCT_PACK(x := 3, y := LIST_VALUE(1, 2))", "{'x': 3, 'y': [1, 2]}"),
    ],
)
def test_nested_types(shell, input, output):
    test = ShellTest(shell).statement(input)
    result = test.run()
    result.check_stdout(output)


def test_invalid_cast(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (i STRING)")
        .statement("INSERT INTO a VALUES ('XXXX')")
        .statement("SELECT CAST(i AS INTEGER) FROM a")
    )
    result = test.run()
    result.check_stderr("Could not convert")

def test_newline_in_value(shell):
    test = (
        ShellTest(shell)
        .statement("""select 'hello
world' as a""")
    )

    result = test.run()
    result.check_stdout("hello\\nworld")

def test_newline_in_column_name(shell):
    test = (
        ShellTest(shell)
        .statement("""select 42 as "hello
world" """)
    )

    result = test.run()
    result.check_stdout("hello\\nworld")

def test_bail_on_stops_after_error(shell):
    test = (
        ShellTest(shell)
        .statement(".bail on")
        .statement("invalid sql;")
        .statement("select 'should not reach here'")
    )

    result = test.run()
    assert result.status_code == 1
    assert result.stdout == ""


def test_bail_off_continues_after_error(shell):
    test = (
        ShellTest(shell)
        .statement(".bail off")
        .statement("invalid sql;")
        .statement("select 'reached here'")
    )

    result = test.run()
    result.check_stderr("Error: syntax error at or near")
    assert "reached here" in str(result.stdout)

def test_bail_on_missing_init(shell):
    test = (
        ShellTest(shell, ['-init', '___thisfiledoesnotexist'])
        .statement("select 'reached here'")
    )

    result = test.run()
    result.check_stderr("___thisfiledoesnotexist")
    assert "reached here" not in str(result.stdout)

@pytest.mark.parametrize('generated_file', ["selec 42;"], indirect=True)
def test_bail_within_init(shell, generated_file):
    test = (
        ShellTest(shell, ['-init', generated_file.as_posix()])
        .statement("select 'reached here'")
    )

    result = test.run()
    result.check_stderr("selec")
    assert "reached here" not in str(result.stdout)

@pytest.mark.parametrize('generated_file', ["selec 42;\nselect 'reached here'"], indirect=True)
def test_bail_within_read(shell, generated_file):
    test = (
        ShellTest(shell)
        .statement(".read \"" + generated_file.as_posix() + "\"")
    )

    result = test.run()
    result.check_stderr("selec")
    assert "reached here" not in str(result.stdout)
@pytest.mark.parametrize('generated_file', [".bail off\nselec 42;"], indirect=True)
def test_explicit_bail_within_init(shell, generated_file):
    test = (
        ShellTest(shell, ['-init', generated_file.as_posix()])
        .statement("select 'reached here'")
    )

    result = test.run()
    result.check_stderr("selec")
    assert "reached here" in str(result.stdout)

@pytest.mark.parametrize('generated_file', ["selec 42;\nselect 'reached here'"], indirect=True)
def test_explicit_bail_within_read(shell, generated_file):
    test = (
        ShellTest(shell)
        .statement(".bail off")
        .statement(".read \"" + generated_file.as_posix() + "\"")
    )

    result = test.run()
    result.check_stderr("selec")
    assert "reached here" in str(result.stdout)

@pytest.mark.skipif(os.name == 'nt', reason="Skipped on windows")
def test_shell_command(shell):
    test = (
        ShellTest(shell)
        .statement(".shell echo quack")
    )
    result = test.run()
    result.check_stdout("quack")

@pytest.mark.parametrize("command", [".shell ", ".system ", "!", "! "])
def test_system_shell_gets_the_line_as_it_is(shell, command):
    test = (
        ShellTest(shell)
        .statement(f"{command}echo 'quack quack' | tr a-z A-Z")
        .statement(f'{command}DUCK=mallard; echo "$DUCK"')
        .statement(f'{command}printf "%s\\n" "a  b"')
    )
    result = test.run()
    assert result.stdout == "QUACK QUACK\nmallard\na  b"
    assert result.stderr == ""

@pytest.mark.skipif(os.name == 'nt', reason="Skipped on windows")
def test_a_prepared_query_reads_the_file_as_it_is_when_it_runs(shell, tmp_path):
    source = tmp_path / "rows.csv"
    source.write_text("id\n1\n")
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement("BEGIN")
        .statement(f"PREPARE total AS SELECT sum(id) AS total FROM read_csv('{source}')")
        .statement(f".shell printf 'id\\n20\\n22\\n' > '{source}'")
        .statement("EXECUTE total")
    )
    result = test.run()
    result.check_stdout("total\r\n42")

@pytest.mark.parametrize("command", [".shell exit 3", "!exit 3"])
def test_system_shell_exit_code(shell, command):
    result = ShellTest(shell).statement(command).statement("SELECT 'next' AS a").run()
    result.check_stderr("System command returns 3")
    result.check_stdout("next")

def test_system_shell_output_order(shell):
    result = ShellTest(shell, ["-csv"]).statement("SELECT 1 AS a").statement("!echo quack").statement("SELECT 2 AS b").run()
    assert result.stdout == "a\n1\nquack\nb\n2"

@pytest.mark.parametrize("option", ["-c", "-cmd"])
def test_system_shell_command_argument(shell, option):
    result = ShellTest(shell).add_argument(option, "!echo quack").run()
    assert result.stdout == "quack"

def test_system_shell_positional_argument(shell):
    result = ShellTest(shell).add_argument(":memory:", "!echo quack", "SELECT 'next' AS a").run()
    result.check_stdout("quack")
    result.check_stdout("next")

def test_system_shell_without_a_command(shell):
    result = ShellTest(shell).statement("!").run()
    result.check_stderr("Usage: '!CMD ARGS...'")

def test_system_shell_echo(shell):
    result = ShellTest(shell).statement(".echo on").statement("!echo quack").run()
    assert result.stdout == "!echo quack\nquack"

@pytest.mark.skip(reason='expects a DuckDB checkout as the working directory')
def test_cd(shell, tmp_path):
    pwd_dir = os.getcwd()

    pwd_test = (
        ShellTest(shell)
        .statement(".shell pwd")
    )
    pwd_result = pwd_test.run()
    pwd_result.check_stdout('duckdb')

    random_dir_test = (
        ShellTest(shell)
        .statement(f".cd {tmp_path.as_posix()}")
    )
    random_dir_result = random_dir_test.run()
    random_dir_result.check_not_exist(pwd_dir)
    random_dir_result.check_stderr(None)

def test_changes_on(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (I INTEGER)")
        .statement(".changes on")
        .statement("INSERT INTO a VALUES (42)")
        .statement("INSERT INTO a VALUES (42)")
        .statement("INSERT INTO a VALUES (42)")
        .statement("DROP TABLE a")
    )
    result = test.run()
    result.check_stdout("total_changes: 3")

def test_changes_off(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (I INTEGER);")
        .statement(".changes off")
        .statement("INSERT INTO a VALUES (42);")
        .statement("DROP TABLE a;")
    )
    result = test.run()
    result.check_not_exist("changes:")
    result.check_stdout(None)

def test_echo(shell):
    test = (
        ShellTest(shell)
        .statement(".echo on")
        .statement("SELECT 42;")
    )
    result = test.run()
    result.check_stdout("SELECT 42")

def test_invalid_sql(shell):
    test = ShellTest(shell).statement("invalid command;")
    result = test.run()
    assert result.status_code == 1
    result.check_stderr("Error: syntax error at or near")

@pytest.mark.parametrize("alias", ["exit", "quit"])
def test_exit(shell, alias):
    test = ShellTest(shell).statement(f".{alias}").statement("invalid command;")
    result = test.run()
    # Shows that the exit & quit dot commands exit the shell prior to the error
    # Still indirect but ensures a failure if they do not work as expected
    assert result.status_code == 0

def test_exit_rc(shell):
    test = ShellTest(shell).statement(".exit 17")
    result = test.run()
    assert result.status_code == 17

def test_print(shell):
    test = ShellTest(shell).statement(".print asdf")
    result = test.run()
    result.check_stdout("asdf")

def test_headers(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement(".headers on")
        .statement("SELECT 42 as wilbur")
    )
    result = test.run()
    result.check_stdout("wilbur")

def test_like(shell):
    test = ShellTest(shell).statement("select 'yo' where 'abc' like 'a%c'")
    result = test.run()
    result.check_stdout("yo")

def test_regexp_matches(shell):
    test = ShellTest(shell).statement("select regexp_matches('abc','abc')")
    result = test.run()
    result.check_stdout("true")

def test_help(shell):
    test = (
        ShellTest(shell)
        .statement(".help")
    )
    result = test.run()
    result.check_stdout("Show help text for PATTERN")

def test_load_error(shell, random_filepath):
    test = (
        ShellTest(shell)
        .statement(f".load {random_filepath.as_posix()}")
    )
    result = test.run()
    result.check_stderr("Error")

def test_streaming_error(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT x::INT FROM (SELECT x::VARCHAR x FROM range(10) tbl(x) UNION ALL SELECT 'hello' x) tbl(x);")
    )
    result = test.run()
    result.check_stderr("Could not convert string")

@pytest.mark.parametrize("stmt", [
    "explain select sum(i) from range(1000) tbl(i)",
    "explain analyze select sum(i) from range(1000) tbl(i)"
])
def test_explain(shell, stmt):
    test = (
        ShellTest(shell)
        .statement(stmt)
    )
    result = test.run()
    result.check_stdout("RANGE")

def test_returning_insert(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE table1 (a INTEGER DEFAULT -1, b INTEGER DEFAULT -2, c INTEGER DEFAULT -3);")
        .statement("INSERT INTO table1 VALUES (1, 2, 3) RETURNING *;")
        .statement("SELECT COUNT(*) FROM table1;")
    )
    result = test.run()
    result.check_stdout("1")

def test_pragma_display(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE table1 (mylittlecolumn INTEGER);")
        .statement("INSERT INTO table1 VALUES (1);")
        .statement("pragma storage_info('table1');")
    )
    result = test.run()
    result.check_stdout("mylittlecolumn")

@pytest.mark.skip(reason='SHOW name shows a setting in serened, as in PostgreSQL')
def test_show_display(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE table1 (mylittlecolumn INTEGER);")
        .statement("show table1;")
    )
    result = test.run()
    result.check_stdout("mylittlecolumn")

def test_call_display(shell):
    test = (
        ShellTest(shell)
        .statement("CALL range(4);")
    )
    result = test.run()
    result.check_stdout("3")

def test_execute_display(shell):
    test = (
        ShellTest(shell)
        .statement("PREPARE v1 AS SELECT ?::INT;")
        .statement("EXECUTE v1(42);")
    )
    result = test.run()
    result.check_stdout("42")

@pytest.mark.parametrize('generated_file', ["select 42"], indirect=True)
def test_read(shell, generated_file):
    test = (
        ShellTest(shell)
        .statement(f".read {generated_file.as_posix()}")
    )
    result = test.run()
    result.check_stdout("42")

def test_recursive_read(shell, tmp_path):
    sql_file = tmp_path / "recursive_read.sql"
    sql_file.write_text(f".read {sql_file.as_posix()}")
    result = ShellTest(shell).statement(f".read {sql_file.as_posix()}").run()
    result.check_stderr("recursive .read")

@pytest.mark.parametrize('generated_file', ["select 42"], indirect=True)
def test_execute_file(shell, generated_file):
    test = (
        ShellTest(shell, ['-f', generated_file.as_posix()])
    )
    result = test.run()
    result.check_stdout("42")

def test_execute_non_existent_file(shell):
    test = (
        ShellTest(shell, ['-f', '____this_file_does_not_exist'])
    )
    result = test.run()
    result.check_stderr("____this_file_does_not_exist")

@pytest.mark.parametrize('generated_file', ["insert into tbl values (42)"], indirect=True)
def test_execute_files(shell, generated_file):
    test = (
        ShellTest(shell, ['-c', 'CREATE TABLE tbl(i INT)', '-f', generated_file.as_posix(), '-f', generated_file.as_posix(), '-c', 'SELECT SUM(i) FROM tbl'])
    )
    result = test.run()
    result.check_stdout("84")

def test_show_basic(shell):
    test = (
        ShellTest(shell)
        .statement(".show")
    )
    result = test.run()
    result.check_stdout("rowseparator")

@pytest.mark.parametrize("cmd", [
    "vfsinfo",
    "vfsname",
    "vfslist",
])
def test_volatile_commands(shell, cmd):
    test = (
        ShellTest(shell)
        .statement(f".{cmd}")
    )
    result = test.run()
    assert result.status_code == 1
    result.check_stderr("Unknown Command Error")

@pytest.mark.parametrize("pattern", [
    "test",
    "tes%",
    "tes*",
    ""
])
def test_schema(shell, pattern):
    # .schema pretty-prints the statements using the SQL formatter by default
    test = (
        ShellTest(shell)
        .statement("create table test (a int, b varchar);")
        .statement("insert into test values (1, 'hello');")
        .statement(f".schema {pattern}")
    )
    result = test.run()
    result.check_stdout("CREATE TABLE test(\n    a INTEGER,\n    b VARCHAR\n);")

def test_schema_indent(shell):
    test = (
        ShellTest(shell)
        .statement("create table test (a int, b varchar, c int, d int, k int, primary key(a, b));")
        .statement(".schema -indent")
    )
    result = test.run()
    result.check_stdout("CREATE TABLE test(\n")

@pytest.mark.parametrize("option", ["--no-indent", "--no-format"])
def test_schema_no_indent(shell, option):
    # --no-indent / --no-format prints the statements as they are stored (single line)
    test = (
        ShellTest(shell)
        .statement("create table test (a int, b varchar);")
        .statement(f".schema {option}")
    )
    result = test.run()
    result.check_stdout("CREATE TABLE test(a INTEGER, b VARCHAR);")

def test_schema_unknown_option(shell):
    test = (
        ShellTest(shell)
        .statement("create table test (a int, b varchar);")
        .statement(".schema -x")
    )
    result = test.run()
    assert result.status_code == 1
    result.check_stderr('unknown option "-x"')

def test_tables(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE asda (i INTEGER);")
        .statement("CREATE TABLE bsdf (i INTEGER);")
        .statement("CREATE TABLE csda (i INTEGER);")
        .statement(".tables")
    )
    result = test.run()
    result.check_stdout("asda")
    result.check_stdout("bsdf")
    result.check_stdout("csda")

def test_tables_pattern(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE asda (i INTEGER);")
        .statement("CREATE TABLE bsdf (i INTEGER);")
        .statement("CREATE TABLE csda (i INTEGER);")
        .statement(".tables %da")
    )
    result = test.run()
    result.check_stdout("asda")
    result.check_stdout("csda")

def test_tables_schema_disambiguation(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE DATABASE shop;")
        .statement("USE shop;")
        .statement("CREATE SCHEMA a;")
        .statement("CREATE SCHEMA b;")
        .statement("CREATE TABLE a.foobar(name VARCHAR);")
        .statement("CREATE TABLE b.foobar(name VARCHAR);")
        .statement(".tables")
    )
    result = test.run()
    result.check_stdout("foobar")

def test_tables_schema_filtering(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE DATABASE shop;")
        .statement("USE shop;")
        .statement("CREATE SCHEMA a;")
        .statement("CREATE SCHEMA b;")
        .statement("CREATE TABLE a.foobar(name VARCHAR);")
        .statement("CREATE TABLE b.foobar(name VARCHAR);")
        .statement("CREATE TABLE a.unique_table(x INTEGER);")
        .statement("CREATE TABLE b.other_table(y INTEGER);")
        .statement(".tables a.%")
    )
    result = test.run()
    result.check_stdout("foobar")
    result.check_stdout("unique_table")

def test_tables_backward_compatibility(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE main_table(i INTEGER);")
        .statement("CREATE TABLE unique_table(x INTEGER);")
        .statement(".tables")
    )
    result = test.run()
    result.check_stdout("main_table")
    result.check_stdout("unique_table")

def test_tables_with_views(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE DATABASE shop;")
        .statement("USE shop;")
        .statement("CREATE SCHEMA a;")
        .statement("CREATE SCHEMA b;")
        .statement("CREATE TABLE a.foobar(name VARCHAR);")
        .statement("CREATE TABLE b.foobar(name VARCHAR);")
        .statement("CREATE VIEW a.test_view AS SELECT 1 AS x;")
        .statement("CREATE VIEW b.test_view AS SELECT 2 AS y;")
        .statement(".tables")
    )
    result = test.run()
    result.check_stdout("foobar")
    result.check_stdout("test_view")
    result.check_stdout("foobar")
    result.check_stdout("test_view")

def test_indexes(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (i INTEGER);")
        .statement("CREATE INDEX a_idx ON a(i);")
        .statement(".indexes a%")
    )
    result = test.run()
    result.check_stdout("a_idx")

def test_indexes_align_names_beyond_ascii(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE a (i INTEGER);")
        .statement("CREATE INDEX a_idx ON a(i);")
        .statement('CREATE INDEX "\u00e4_idx" ON a(i);')
        .statement(".indexes")
    )
    result = test.run()
    result.check_stdout("a_idx  \u00e4_idx")

def test_schema_pattern_no_result(shell):
    test = (
        ShellTest(shell)
        .statement("create table testp (a integer)")
        .statement("create table test_p (b integer)")
        .statement(".schema %z%")
    )
    result = test.run()
    result.check_not_exist("CREATE TABLE")

def test_schema_pattern(shell):
    test = (
        ShellTest(shell)
        .statement("create table duckdb_p (a int, b varchar, c BIT);")
        .statement("create table p_duck(d INT, f DATE);")
        .statement(".schema %p")
    )
    result = test.run()
    result.check_stdout("CREATE TABLE duckdb_p(\n    a INTEGER,\n    b VARCHAR,\n    c BIT\n);")

@pytest.mark.skipif(os.name == 'nt', reason="Windows treats newlines in a problematic manner")
def test_schema_pattern_extended(shell):
    test = (
        ShellTest(shell)
        .statement("create table duckdb_p (a int, b varchar, c BIT);")
        .statement("create table p_duck(d INT, f DATE);")
        .statement(".schema %p%")
    )
    result = test.run()
    expected = [
        "CREATE TABLE duckdb_p(\n    a INTEGER,\n    b VARCHAR,\n    c BIT\n);",
        "CREATE TABLE p_duck(\n    d INTEGER,\n    f DATE\n);"
    ]
    result.check_stdout(expected)

def test_clone_error(shell):
    test = (
        ShellTest(shell)
        .statement(".clone")
    )
    result = test.run()
    result.check_stderr('Unrecognized command')

def test_sha3sum(shell):
    test = (
        ShellTest(shell)
        .statement(".sha3sum")
    )
    result = test.run()
    result.check_stderr('Unknown Command Error')

@pytest.mark.skip(reason='an unnamed column is ?column? in serened, as in PostgreSQL')
def test_jsonlines(shell):
    test = (
        ShellTest(shell)
        .statement(".mode jsonlines")
        .statement("SELECT 42,43;")
    )
    result = test.run()
    result.check_stdout('{"42":42,"43":43}')

@pytest.mark.skip(reason='an unnamed column is ?column? in serened, as in PostgreSQL')
def test_jsonlines_cmdline(shell):
    test = (
        ShellTest(shell, ['-jsonlines'])
        .statement("SELECT 42,43;")
    )
    result = test.run()
    result.check_stdout('{"42":42,"43":43}')

def test_nested_jsonlines(shell):
    test = (
        ShellTest(shell)
        .statement(".mode jsonlines")
        .statement("SELECT [1,2,3]::JSON AS x;")
    )
    result = test.run()
    result.check_stdout('{"x":[1,2,3]}')

def test_separator(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement(".separator XX")
        .statement("SELECT 42,43;")
    )
    result = test.run()
    result.check_stdout('42XX43')

def test_timer(shell):
    test = (
        ShellTest(shell)
        .statement(".timer on")
        .statement("SELECT NULL;")
    )
    result = test.run()
    result.check_stdout('Run Time (s):')

def test_timer_digits(shell):
    test = (
        ShellTest(shell)
        .statement(".timer on 6")
        .statement("SELECT NULL;")
    )
    result = test.run()
    result.check_stdout('Run Time (s):')
    assert re.search(r'real \d\.\d{6} ', result.stdout)

@pytest.mark.parametrize("digits", ["10", "-1"])
def test_timer_digits_out_of_range(shell, digits):
    test = (
        ShellTest(shell)
        .statement(f".timer on {digits}")
        .statement("SELECT NULL;")
    )
    result = test.run()
    result.check_stderr('.timer DIGITS must be between 0 and 9')
    assert 'Run Time (s):' not in result.stdout

def test_output_csv_mode(shell, random_filepath):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement(f".output {random_filepath.as_posix()}")
        .statement("SELECT 42;")
    )
    result = test.run()
    result.stdout = open(random_filepath, 'rb').read()
    result.check_stdout(b'42')

def test_issue_6204(shell, random_filepath):
    test = (
        ShellTest(shell)
        .statement(f".output {random_filepath.as_posix()}")
        .statement("select * from range(2049);")
    )
    result = test.run()
    result.check_stdout(None)

    with open(random_filepath, 'r', encoding='utf-8') as f:
        output = f.read()
        nums = set(int(x) for x in re.findall(r'\d+', output))

        assert all(i in nums for i in range(2049))

def test_once(shell, random_filepath):
    test = (
        ShellTest(shell)
        .statement(f".once {random_filepath.as_posix()}")
        .statement("SELECT 43;")
    )
    result = test.run()
    result.stdout = open(random_filepath, 'rb').read()
    result.check_stdout(b'43')

def test_output_off_no_error(shell):
    # .output off should suppress output without printing an error to stderr
    test = (
        ShellTest(shell)
        .statement(".output off")
    )
    result = test.run()
    assert "Error" not in result.stderr

def test_output_invalid_path_error(shell, tmp_path):
    # .output to an invalid path should print an error to stderr
    invalid_path = (tmp_path / "nonexistent_dir" / "file.txt").as_posix()
    test = (
        ShellTest(shell)
        .statement(f".output {invalid_path}")
    )
    result = test.run()
    result.check_stderr("Error: cannot write to")

def test_once_temp_file_cleanup(shell, tmp_path):
    # Verify that temp files created by .once are cleaned up
    # when a new temp file is created via NewTempFile -> ClearTempFile
    filepath1 = tmp_path / "first.txt"
    filepath2 = tmp_path / "second.txt"
    test = (
        ShellTest(shell)
        .statement(f".once {filepath1.as_posix()}")
        .statement("SELECT 'first'")
        .statement(f".once {filepath2.as_posix()}")
        .statement("SELECT 'second'")
        .statement(".output stdout")
        .statement("SELECT 'done'")
    )
    result = test.run()
    result.check_stdout("done")
    assert filepath2.exists()
    result.stdout = open(filepath2, 'rb').read()
    result.check_stdout(b'second')

@pytest.mark.parametrize("dot_command", [
    ".mode ascii",
    ""
])
def test_mode_ascii(shell, dot_command):
    args = ['-ascii'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT NULL, 42, 'fourty-two', 42.0;")
    )
    result = test.run()
    result.check_stdout('fourty-two')

@pytest.mark.parametrize("dot_command", [
    ".mode csv",
    ""
])
def test_mode_csv(shell, dot_command):
    args = ['-csv'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT NULL, 42, 'fourty-two', 42.0;")
    )
    result = test.run()
    result.check_stdout(',fourty-two,')

@pytest.mark.parametrize("dot_command", [
    ".mode column",
    ""
])
def test_mode_column(shell, dot_command):
    args = ['-column'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT NULL, 42, 'fourty-two', 42.0;")
    )
    result = test.run()
    result.check_stdout('  fourty-two  ')

def test_mode_html(shell):
    test = (
        ShellTest(shell)
        .statement(".mode html")
        .statement("SELECT NULL, 42, 'fourty-two', 42.0;")
    )
    result = test.run()
    result.check_stdout('<td>fourty-two</td>')

@pytest.mark.parametrize("dot_command", [
    ".mode html",
    ""
])
def test_mode_html_escapes(shell, dot_command):
    args = ['-html'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT '<&>\"\'\'' AS \"&><\"\"\'\";")
    )
    result = test.run()
    result.check_stdout('<tr><th>&amp;&gt;&lt;&quot;&#39;</th>')

def test_mode_tcl_escapes(shell):
    test = (
        ShellTest(shell)
        .statement(".mode tcl")
        .statement("SELECT '<&>\"\'\'' AS \"&><\"\"\'\";")
    )
    result = test.run()
    result.check_stdout('"&><\\"\'"')

def test_mode_csv_escapes(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement("SELECT 'BEGINVAL,\n\"ENDVAL' AS \"BEGINHEADER\"\",\nENDHEADER\";")
    )
    result = test.run()
    result.check_stdout('"BEGINHEADER"",\nENDHEADER"\r\n"BEGINVAL,\n""ENDVAL"')


@pytest.mark.parametrize("dot_command", [
    ".mode json",
    ""
])
def test_mode_json_infinity(shell, dot_command):
    args = ['-json'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT 'inf'::DOUBLE AS inf, '-inf'::DOUBLE AS ninf, 'nan'::DOUBLE AS nan, '-nan'::DOUBLE AS nnan;")
    )
    result = test.run()
    result.check_stdout('[{"inf":"Infinity","ninf":"-Infinity","nan":"NaN","nnan":"NaN"}]')

def test_mode_insert(shell):
    test = (
        ShellTest(shell)
        .statement(".mode insert")
        .statement("SELECT NULL, 42, 'fourty-two', 42.0, 3.14, 2.71;")
    )
    result = test.run()
    result.check_stdout('fourty-two')
    result.check_stdout('3.14')
    result.check_stdout('2.71')
    result.check_not_exist('3.140000')
    result.check_not_exist('2.709999')
    result.check_not_exist('3.139999')
    result.check_not_exist('2.710000')

def test_mode_insert_table(shell):
    test = (
        ShellTest(shell)
        .statement(".mode insert my_table")
        .statement("SELECT 42;")
    )
    result = test.run()
    result.check_stdout('my_table')

@pytest.mark.parametrize("dot_command", [
    ".mode line",
    ""
])
def test_mode_line(shell, dot_command):
    args = ['-line'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT NULL, 42, 'fourty-two' x, 42.0;")
    )
    result = test.run()
    result.check_stdout('x = fourty-two')

def test_mode_line_aligns_names_beyond_ascii(shell):
    test = (
        ShellTest(shell)
        .statement(".mode line")
        .statement('SELECT 1 AS "gr\u00f6\u00dfe", 2 AS a, 3 AS "\u82f1\u96c4";')
    )
    result = test.run()
    result.check_stdout('gr\u00f6\u00dfe = 1\n    a = 2\n \u82f1\u96c4 = 3')

@pytest.mark.parametrize("dot_command", [
    ".mode list",
    ""
])
def test_mode_list(shell, dot_command):
    args = ['-list'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT NULL, 42, 'fourty-two' x, 42.0;")
    )
    result = test.run()
    result.check_stdout('|fourty-two|')

# Original comment: FIXME sqlite3_column_blob and %! format specifier

@pytest.mark.parametrize("dot_command", [
    ".mode quote",
    ""
])
def test_mode_quote(shell, dot_command):
    args = ['-quote'] if len(dot_command) == 0 else []
    test = (
        ShellTest(shell, args)
        .statement(dot_command)
        .statement("SELECT NULL, 42, 'fourty-two' x, 42.0;")
    )
    result = test.run()
    result.check_stdout('fourty-two')

def test_mode_tabs(shell):
    test = (
        ShellTest(shell)
        .statement(".mode tabs")
        .statement("SELECT NULL, 42, 'fourty-two' x, 42.0;")
    )
    result = test.run()
    result.check_stdout('fourty-two')

def test_enable_profiling(shell):
    test = (
        ShellTest(shell)
        .statement("PRAGMA enable_profiling")
    )
    result = test.run()
    result.check_stderr(None)

def test_profiling_select(shell):
    test = (
        ShellTest(shell)
        .statement("PRAGMA enable_profiling")
        .statement("select 42")
    )
    result = test.run()
    result.check_stderr('Total Time')
    result.check_stdout('42')

@pytest.mark.skipif(os.name == 'nt', reason="echo does not exist on Windows")
@pytest.mark.parametrize("command", [
    "system",
    "shell"
])
def test_echo_command(shell, command):
    test = (
        ShellTest(shell)
        .statement(f".{command} echo 42")
    )
    result = test.run()
    result.check_stdout('42')

def test_edit_from_a_script(shell):
    test = (
        ShellTest(shell)
        .statement(".edit")
    )
    result = test.run()
    result.check_stderr('Command "edit" is unsupported')

def test_dot_command_with_the_wrong_argument_count(shell):
    test = (
        ShellTest(shell)
        .statement(".bail")
        .statement("SELECT 42;")
    )
    result = test.run()
    result.check_stderr("Invalid usage of command '.bail'")
    result.check_stderr("Usage: '.bail on|off'")
    assert '42' in result.stdout

@pytest.mark.parametrize("command, usage", [
    (".multiline on", ".multiline "),
    (".read_line_version editline", ".read_line_version linenoise|fallback"),
    (".display_colors italic", ".display_colors [bold|underline]"),
    (".progress_bar", ".progress_bar OPTIONS"),
    (".progress_bar --clear all", ".progress_bar OPTIONS"),
    (".progress_bar --add", ".progress_bar OPTIONS"),
    (".progress_bar --remove", ".progress_bar OPTIONS"),
])
def test_dot_command_with_wrong_arguments_prints_its_usage(shell, command, usage):
    result = ShellTest(shell).statement(command).run()
    assert result.status_code == 1
    result.check_stderr(f"Usage: '{usage}'")

@pytest.mark.parametrize("command", [
    ".binary on",
    ".binary off",
    ".multiline",
    ".singleline",
    ".render_errors off",
    ".render_completion off",
    ".read_line_version linenoise",
    ".read_line_version fallback",
    ".progress_bar --clear",
    ".progress_bar --add done",
])
def test_terminal_settings_are_accepted_in_a_script(shell, command):
    result = ShellTest(shell).statement(command).statement("SELECT 42 AS a").run()
    result.check_stderr(None)
    result.check_stdout("42")

def test_progress_bar_with_an_unknown_component(shell):
    result = ShellTest(shell).statement('.progress_bar --add "{nosuch}"').run()
    result.check_stderr("Unknown bracket type nosuch")

def test_display_colors_lists_every_color_once(shell):
    result = ShellTest(shell).statement(".display_colors").run()
    result.check_stderr(None)
    names = result.stdout.split()
    assert len(names) == len(set(names)) == 256
    assert names[0] == "darkred1"
    assert names[-1] == "cornsilk1"

@pytest.mark.parametrize("arguments, codes", [
    ("", ""),
    ("bold", "\x1b[1m"),
    ("underline", "\x1b[4m"),
    ("bold underline", "\x1b[1m\x1b[4m"),
])
def test_display_colors_uses_the_colors(shell, arguments, codes):
    result = ShellTest(shell).env_var("NO_COLOR", "").statement(f".display_colors {arguments}").run()
    result.check_stdout(f"{codes}\x1b[31mred\x1b[00m ")

@pytest.mark.skip(reason='expects a DuckDB checkout as the working directory')
def test_system_pwd_command(shell):
    test = (
        ShellTest(shell)
        .statement(f".sh pwd")
    )
    result = test.run()
    result.check_stdout('duckdb')

def test_profiling_optimizer(shell):
    test = (
        ShellTest(shell)
        .statement("SET enable_profiling=query_tree_optimizer;")
        .statement("SELECT 42;")
    )
    result = test.run()
    result.check_stderr('Total Time')
    result.check_stdout('42')

def test_profiling_optimizer_json(shell):
    test = (
        ShellTest(shell)
        .statement("SET enable_profiling=json;")
        .statement("SELECT 42;")
    )
    result = test.run()
    result.check_stderr('optimizer')
    result.check_stdout('42')


# Original comment: this fails because db_config is missing
@pytest.mark.skip(reason="db_config is not supported (yet?)")
def test_eqp(shell):
    test = (
        ShellTest(shell)
        .statement(".eqp full")
        .statement("SELECT 42;")
    )
    result = test.run()
    result.check_stdout('DUMMY_SCAN')

def test_databases(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE DATABASE xx")
        .statement(".databases")
    )
    result = test.run()
    result.check_stdout('xx')

def test_a_schema_needs_a_database(shell):
    for statement in ("CREATE SCHEMA s;", "CREATE TABLE public.t(i INTEGER);"):
        result = ShellTest(shell).statement(statement).run()
        assert result.status_code == 1
        result.check_stderr("CREATE DATABASE")

@pytest.mark.parametrize("statement, hint", [
    ("CREATE ROLE r;", "HINT: This session has one role"),
    ("CREATE TABLESPACE ts LOCATION '/ts';", "HINT: Set temp_directory"),
    ("CREATE SUBSCRIPTION s CONNECTION 'host=localhost' PUBLICATION p;", "HINT: Use ATTACH"),
    ("CREATE SERVER s FOREIGN DATA WRAPPER postgres_fdw;", "HINT: Use ATTACH"),
    ("CREATE PERSISTENT SECRET s (TYPE s3);", "HINT: Use CREATE SECRET"),
])
def test_what_belongs_to_an_instance_needs_a_server(shell, statement, hint):
    result = ShellTest(shell).statement(statement).run()
    assert result.status_code == 1
    result.check_stderr("needs a server")
    result.check_stderr(hint)

def test_an_error_shows_its_place_and_its_hint(shell):
    result = (
        ShellTest(shell)
        .statement("CREATE TABLE events(i INTEGER);")
        .statement("SELECT * FROM event;")
    ).run()
    assert result.status_code == 1
    result.check_stderr('Error: relation "event" does not exist')
    result.check_stderr("LINE 1: SELECT * FROM event;")
    result.check_stderr("^")
    result.check_stderr('HINT: Did you mean "events"?')

@pytest.mark.parametrize(("statement", "marked"), [
    ("SELECT * FROM missing", "missing"),
    ("SELECT missing(1)", "missing(1)"),
    ("SELECT 1::missing", "missing"),
    ("SELECT 1 = ANY(2)", "1 = ANY(2)"),
    ("SELECT CASE WHEN true THEN 1 ELSE DATE '2020-01-01' END", "CASE WHEN true THEN 1 ELSE DATE '2020-01-01' END"),
    ("SELECT 1 IN (SELECT DATE '2020-01-01')", "(SELECT DATE '2020-01-01')"),
    ("SELECT named, count(*) FROM (VALUES (1)) t(named)", "named"),
])
def test_an_error_marks_all_of_what_it_is_about(shell, statement, marked):
    result = ShellTest(shell).statement(statement).run()
    assert result.status_code == 1
    place = " " * (len("LINE 1: ") + statement.index(marked))
    result.check_stderr(f"LINE 1: {statement};\n{place}{'^' * len(marked)}\n")

def test_what_the_shell_creates_is_temporary(shell):
    test = (
        ShellTest(shell)
        .statement(".mode csv")
        .statement("CREATE TABLE t(i INTEGER);")
        .statement("CREATE FUNCTION twice(x INTEGER) RETURNS INTEGER RETURN x * 2;")
        .statement("INSERT INTO pg_temp.t VALUES (21);")
        .statement("SELECT twice(i) AS n FROM t;")
    )
    result = test.run()
    result.check_stdout("42")

def test_invalid_csv(shell, tmp_path):
    # import ignores errors
    file = tmp_path / 'nonsencsv.csv'
    with open(file, 'wb+') as f:
        f.write(b'\xFF\n42\n')
    test = (
        ShellTest(shell)
        .statement(".nullvalue NULL")
        .statement("CREATE TABLE test(i INTEGER);")
        .statement(f".import {file.as_posix()} test")
        .statement("SELECT * FROM test;")
    )
    result = test.run()
    result.check_stdout('42')

def test_mode_latex(shell):
    test = (
        ShellTest(shell)
        .statement(".mode latex")
        .statement("CREATE TABLE a (I INTEGER);")
        .statement(".changes off")
        .statement("INSERT INTO a VALUES (42);")
        .statement("SELECT * FROM a;")
    )
    result = test.run()
    result.check_stdout('\\begin{tabular}')

def test_mode_trash(shell):
    test = (
        ShellTest(shell)
        .statement(".mode trash")
        .statement("select 1")
    )
    result = test.run()
    result.check_stdout(None)

def test_mode_trash_runs_to_completion(shell):
    # the rows are discarded, but the query must still run to completion
    test = (
        ShellTest(shell)
        .statement("CREATE SEQUENCE seq")
        .statement(".mode trash")
        .statement("SELECT nextval('seq') FROM range(1000000)")
        .statement(".mode csv")
        .statement("SELECT currval('seq')")
    )
    result = test.run()
    result.check_stdout("1000000")

def test_sqlite_comments(shell):
    # Using /* <comment> */
    test = (
        ShellTest(shell)
        .statement("""/*
;
*/""")
        .statement("select 42")
    )
    result = test.run()
    result.check_stdout('42')

    # Using -- <comment>
    test = (
        ShellTest(shell)
        .statement("""-- this is a comment ;
select 42;
""")
    )
    result = test.run()
    result.check_stdout('42')

    # More extreme: -- <comment>
    test = (
        ShellTest(shell)
        .statement("""--;;;;;;
select 42;
""")
    )
    result = test.run()
    result.check_stdout('42')

    # More extreme: /* <comment> */
    test = (
        ShellTest(shell)
        .statement('/* ;;;;;; */ select 42;')
    )
    result = test.run()
    result.check_stdout('42')

def test_duckbox(shell):
    test = (
        ShellTest(shell)
        .statement(".mode duckbox")
        .statement("select 42 limit 0;")
    )
    result = test.run()
    result.check_stdout('0 rows')

def test_duckbox_enum_type_rendering(shell):
    test = (
        ShellTest(shell)
        .statement(".mode duckbox")
        .statement("SELECT 'A'::ENUM('A','a') AS upper_a, 'A'::ENUM('a','A') AS lower_a LIMIT 0")
    )
    result = test.run()
    result.check_stdout("enum('A', 'a')")
    result.check_stdout("enum('a', 'A')")
    result.check_not_exist("enum('a', 'a')")

def test_duckbox_malformed_json(shell):
    test = (
        ShellTest(shell)
        .statement(".mode duckbox")
        .statement("select union_value(\"c1\" := '}');")
    )
    result = test.run()
    result.check_stdout('}')

    # nested object
    test = (
        ShellTest(shell)
        .statement(".mode duckbox")
        .statement("select union_value(\"c1\" := '[\"a\", {]');")
    )
    result = test.run()
    result.check_stdout('[\"a\", {]')

# Original comment: #5411 - with maxrows=2, we still display all 4 rows (hiding them would take up more space)
def test_maxrows(shell):
    test = (
        ShellTest(shell)
        .statement(".maxrows 2")
        .statement("select * from range(4);")
    )
    result = test.run()
    result.check_stdout('1')

def test_maxrows_outfile(shell, random_filepath):
    file = random_filepath
    test = (
        ShellTest(shell)
        .statement(".maxrows 2")
        .statement(f".output {file.as_posix()}")
        .statement("SELECT * FROM range(100);")
    )
    result = test.run()
    result.stdout = open(file, 'rb').read().decode('utf8')
    result.check_stdout('50')

def test_columns_to_file(shell, random_filepath):
    columns = ', '.join([str(x) for x in range(100)])
    test = (
        ShellTest(shell)
        .statement(f".output {random_filepath.as_posix()}")
        .statement(f"SELECT {columns}")
    )
    result = test.run()
    result.stdout = open(random_filepath, 'rb').read().decode('utf8')
    result.check_stdout('99')

def test_columnar_mode(shell):
    test = (
        ShellTest(shell)
        .statement(".col")
        .statement("select * from range(4);")
    )
    result = test.run()
    result.check_stdout('Row 1')

def test_columnar_mode_truncate(shell):
    test = (
        ShellTest(shell)
        .statement(".col")
        .statement(".maxwidth 100")
        .statement("select * from range(100,200);")
    )
    result = test.run()
    result.check_stdout('Row 98')
    result.check_stdout('198')

def test_rows_undoes_columns(shell):
    query = "SELECT 1 AS a, 2 AS b"
    rows = ShellTest(shell).statement(query).run().stdout
    result = ShellTest(shell).statement(".columns").statement(query).statement(".rows").statement(query).run()
    result.check_stdout("│ Column │")
    assert result.stdout.endswith(rows), result.stdout

def test_empty_result(shell):
    test = (
        ShellTest(shell)
        .statement("select 42 empty_result where 1=0;")
    )
    result = test.run()
    result.check_stdout('''┌──────────────┐
│ empty_result │
│    int32     │
└──────────────┘
     0 rows''')

def test_columnar_mode_constant(shell):
    columns = ','.join(["'MyValue" + str(x) + "'" for x in range(100)])
    test = (
        ShellTest(shell)
        .statement(".col")
        .statement(f"select {columns};")
    )
    result = test.run()
    result.check_stdout('MyValue50')

    test = (
        ShellTest(shell)
        .statement(".col")
        .statement(f"select {columns} from range(1000);")
    )
    result = test.run()
    result.check_stdout('100 columns')

def test_nullbyte_rendering(shell):
    test = (
        ShellTest(shell)
        .statement("select varchar from test_all_types();")
    )
    result = test.run()
    result.check_stdout('goo\\0se')

def test_nullbyte_error_rendering(shell):
    test = (
        ShellTest(shell)
        .statement("select chr(0)::int")
    )
    result = test.run()
    result.check_stderr('INT32')

def test_thousand_sep(shell):
    test = (
        ShellTest(shell)
        .statement(".thousand_sep space")
        .statement("SELECT 10000")
        .statement(".thousand_sep ,")
        .statement("SELECT 10000")
        .statement(".thousand_sep none")
        .statement("SELECT 10000")
        .statement(".thousand_sep")
    )

    result = test.run()
    result.check_stdout("10 000")
    result.check_stdout("10,000")
    result.check_stdout("10000")
    result.check_stdout("current thousand separator")

def test_thousand_sep_of_negative_numbers(shell):
    test = (
        ShellTest(shell)
        .statement(".thousand_sep ,")
        .statement("SELECT -1234567 AS a, -123 AS b, -1234.5::DOUBLE AS c, '-inf'::DOUBLE AS d, -1234567.25 AS e")
    )

    result = test.run()
    result.check_stdout("\u2502 -1,234,567 \u2502  -123 \u2502 -1,234.5 \u2502 -Infinity \u2502 -1,234,567.25 \u2502")

def test_decimal_sep(shell):
    test = (
        ShellTest(shell)
        .statement(".decimal_sep space")
        .statement("SELECT 10.5")
        .statement(".decimal_sep ,")
        .statement("SELECT 10.5")
        .statement(".decimal_sep none")
        .statement("SELECT 10.5")
        .statement(".decimal_sep")
    )

    result = test.run()
    result.check_stdout("10 5")
    result.check_stdout("10,5")
    result.check_stdout("10.5")
    result.check_stdout("current decimal separator")

def test_prepared_statement(shell):
    test = ShellTest(shell).statement("select ?")
    result = test.run()
    result.check_stderr("Prepared statement parameters cannot be used directly")

def test_tables_invalid_pattern_handling(shell):
    test = (
        ShellTest(shell)
        .statement("CREATE TABLE test_table(i INTEGER);")
        .statement(".tables \"invalid\"pattern\"")
    )
    result = test.run()
    # Should show usage message for invalid pattern
    result.check_stderr("Usage")

@pytest.mark.skip(reason="the help text is serenedb shell's own")
def test_help_prints_to_stdout(shell):
    test = ShellTest(shell, ["--help"])
    result = test.run()
    result.check_stdout("OPTIONS")

def test_about(shell):
    test = ShellTest(shell).statement(".about")

    result = test.run()
    result.check_stdout("SereneDB is a real-time search and analytics database with Postgres wire protocol support.")

def test_version_command(shell):
    result = ShellTest(shell).statement(".version").run()
    assert result.stdout.startswith("SereneDB ")
    result.check_stdout("\nclang-")

@pytest.mark.parametrize("command", [
    ".maxrows 18446744073709551620",
    ".maxrows 0x10000000000000000",
    ".maxrows 9223372036854775807K",
    ".maxrows 10 18446744073709551620",
    ".width 3 18446744073709551620",
    ".timer off 18446744073709551620",
    "\\pset border 18446744073709551620",
])
def test_command_number_out_of_range_changes_nothing(shell, command):
    lines = [".maxrows 5", ".width 7", ".timer on 3", command, ".show", "SELECT * FROM range(10);"]
    result = ShellTest(shell, ["-bail", "-cmd", ".bail off"]).run_raw("\n".join(lines) + "\n")
    assert 'is out of range' in result.stderr
    assert "width: 7" in result.stdout
    assert "(5 shown)" in result.stdout
    assert re.search(r"Run Time \(s\): real \d+\.\d{3} ", result.stdout)

@pytest.mark.parametrize("number, in_range", [
    ("9223372036854775807", True),
    ("9223372036854775808", False),
    ("0x7fffffffffffffff", True),
    ("0x8000000000000000", False),
    ("-9223372036854775808", True),
    ("-9223372036854775809", False),
    ("8589934591GiB", True),
    ("8589934592GiB", False),
    ("-8589934592GiB", True),
])
def test_command_number_limits(shell, number, in_range):
    result = ShellTest(shell).statement(f".timer on {number}").run()
    if in_range:
        result.check_stderr(".timer DIGITS must be between 0 and 9")
    else:
        result.check_stderr(f'The number "{number}" is out of range')

@pytest.mark.parametrize("number, expected", [("7", 7), ("+7", 7), ("0x1f", 31), ("2K", 2000), ("2kib", 2048), ("x", 0)])
def test_command_number_forms(shell, number, expected):
    result = ShellTest(shell).statement(f".maxrows {number}").statement(".maxrows").run()
    result.check_stdout(f"current max rows: {expected}")

# fmt: on
