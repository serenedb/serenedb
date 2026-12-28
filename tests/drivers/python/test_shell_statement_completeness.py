# fmt: off

import pytest
from shell_harness import ShellTest, requires_serenedb, shell  # noqa: F401

pytestmark = requires_serenedb

FUNCTION = (
    "CREATE FUNCTION add_one(n INTEGER) RETURNS INTEGER LANGUAGE sql BEGIN ATOMIC\n"
    "  -- the body ends at END; not here\n"
    "  SELECT CASE WHEN 'END;' = 'END;' THEN n + 1 END;\n"
    "END;\n"
    "SELECT add_one(41) AS answer;\n"
)


def run_lines(shell, text, *arguments):
    return ShellTest(shell, ["-no-init", "-csv", *arguments]).run_raw(text)


@pytest.mark.parametrize("mode", ["stdin", "read", "include", "file", "init"])
def test_function_body_is_one_statement(shell, tmp_path, mode):
    script = tmp_path / "function.sql"
    script.write_text(FUNCTION)
    if mode == "stdin":
        result = run_lines(shell, FUNCTION)
    elif mode == "read":
        result = run_lines(shell, f'.read "{script.as_posix()}"\n')
    elif mode == "include":
        result = run_lines(shell, f"\\i '{script.as_posix()}'\n")
    elif mode == "file":
        result = run_lines(shell, "", "-f", str(script))
    else:
        script.write_text(f".mode csv\n{FUNCTION}")
        result = ShellTest(shell, ["-init", str(script)]).run_raw("")
    assert result.stdout.split() == ["answer", "42"]
    assert result.status_code == 0


def test_statements_after_a_function_body(shell):
    result = run_lines(
        shell,
        "SELECT 1 AS a; CREATE FUNCTION two() RETURNS INTEGER LANGUAGE sql BEGIN ATOMIC\n"
        "  SELECT 2;\n"
        "END; SELECT two() AS b;\n"
        ".print CANARY\n",
    )
    assert result.stdout == "a\n1\nb\n2\nCANARY"
    assert result.stderr == ""


def test_error_inside_a_function_body_is_reported_at_once(shell):
    result = run_lines(
        shell,
        "CREATE FUNCTION broken() RETURNS INTEGER LANGUAGE sql BEGIN ATOMIC\n"
        "  SELEC 1;\n"
        ".print CANARY\n",
        "-cmd", ".bail off",
    )
    assert 'syntax error at or near "SELEC"' in result.stderr
    assert result.stdout == "CANARY"


def test_toplevel_transactions(shell):
    result = run_lines(
        shell,
        "BEGIN TRANSACTION;\n"
        "CREATE TABLE t(i INTEGER);\n"
        "INSERT INTO t VALUES (42);\n"
        "COMMIT;\n"
        "BEGIN;\n"
        "INSERT INTO t VALUES (43);\n"
        "END;\n"
        "SELECT count(*) AS cnt FROM t;\n",
    )
    assert result.stdout == "cnt\n2"


@pytest.mark.parametrize("statement, expected", [
    ("SELECT 1 AS begin;", "begin\n1"),
    ("SELECT 1 AS ébegin;", "ébegin\n1"),
    ("SELECT CASE WHEN 1 = 1 THEN 'yes' ELSE 'no' END AS c;", "c\nyes"),
    ("SELECT $$a; b$$ AS s;", 's\na; b'),
    ("SELECT $end$c; d$end$ AS t;", 't\nc; d'),
    ("SELECT E'it\\'s; fine' AS e;", "e\nit's; fine"),
    ("SELECT 42 AS v; -- done; it's over", "v\n42"),
    ("SELECT 42 AS v /* a /* nested; */ comment */;", "v\n42"),
])
def test_one_line_statements(shell, statement, expected):
    result = run_lines(shell, f"{statement}\n.print CANARY\n", "-separator", "\t")
    assert result.stdout.replace('"', "") == f"{expected}\nCANARY"
    assert result.stderr == ""


@pytest.mark.parametrize("text, expected", [
    ("SELECT $$a;\nb$$ AS s;", "s\na;\nb"),
    ("SELECT 'a;\nb' AS s;", "s\na;\nb"),
    ("SELECT 'a;\n\\x\nb' AS s;", "s\na;\n\\x\nb"),
    ("SELECT 42 AS v; /* note\nmore */;", "v\n42"),
    ("SELECT 42 WHERE 1\n!= 2;", "?column?\n42"),
    ("/*\n/* old */\nSELECT 1 AS dropped;\n*/\nSELECT 42 AS v;", "v\n42"),
    ("/* a /* b */ c */ /**/\nSELECT 42 AS v;", "v\n42"),
])
def test_statements_over_several_lines(shell, text, expected):
    result = run_lines(shell, f"{text}\n.print CANARY\n")
    assert result.stdout.replace('"', "") == f"{expected}\nCANARY"
    assert result.stderr == ""


@pytest.mark.parametrize("statement", ["SELECT FROM WHERE;", "SELECT 1e2e3;", 'SELECT "";', "SELECT 0x;"])
def test_invalid_statements_are_submitted(shell, statement):
    result = run_lines(shell, f"{statement}\n.print CANARY\nSELECT 42 AS v;\n", "-cmd", ".bail off")
    assert result.stderr.count("Parser Error") == 1, result.stderr
    assert result.stdout == "CANARY\nv\n42"

# fmt: on
