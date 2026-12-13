import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness"),
                str(ROOT / "tests" / "pg_regress")]

import regress  # noqa: E402
from testlib import cli  # noqa: E402
from testlib.scheduler import CRASHED, PASSED, STUCK, Outcome, Unit  # noqa: E402
from testlib.servers import private_outcome  # noqa: E402
from testlib.suites import pg_regress  # noqa: E402
from testlib.timing import Timing  # noqa: E402

SQL = "CREATE TABLE t (a int);\nINSERT INTO t VALUES (1);\nSELECT a FROM t;\nSELECT b FROM t;\n"
ANSWER = " a \n---\n 1\n(1 row)\n\n"
EXPECTED = ("CREATE TABLE t (a int);\nINSERT INTO t VALUES (1);\nSELECT a FROM t;\n" + ANSWER
            + 'SELECT b FROM t;\nERROR:  column "b" does not exist\n')
VERBOSE = EXPECTED.replace("ERROR:  column", "ERROR:  42703: column")
WRONG_ANSWER = VERBOSE.replace(" 1\n(1 row)", " 2\n(1 row)")


def ends(sql, echoed=None):
    lines = sql.split("\n")
    found = regress.statements(lines, set(range(len(lines))) if echoed is None else echoed)
    return {k + 1: v for k, v in found.items()}


def regress_tree(tmp_path, outputs, schedule=("test_setup", "t")):
    tree = tmp_path / "regress"
    for name in ("sql", "expected", "data"):
        (tree / name).mkdir(parents=True, exist_ok=True)
    (tree / "parallel_schedule").write_text("".join(f"test: {t}\n" for t in schedule))
    (tree / "sql" / "test_setup.sql").write_text("")
    (tree / "sql" / "t.sql").write_text(SQL)
    for name, text in outputs.items():
        (tree / "expected" / name).write_text(text)
    return tree


def test_a_statement_ends_at_a_semicolon_outside_quotes_comments_and_parentheses():
    sql = ("SELECT 'a;b', E'c\\';d', \"e;f\" -- g;\n"
           "  FROM t /* h; /* i; */ j; */ WHERE f(x, ';') AND $q$ k; $$ l; $q$ = 'm';\n"
           "SELECT 1; SELECT 2;")
    assert {line: len(found) for line, found in ends(sql).items()} == {2: 1, 3: 2}


def test_backslash_semicolon_sends_both_statements_as_one_query():
    assert ends("SELECT 1\\; SELECT 2;") == {1: ["SELECT 1; SELECT 2"]}


def test_meta_commands_that_send_the_buffer_or_print_are_statements_and_the_others_are_not():
    assert ends("SELECT 1 AS one \\gset\n\\set x 1\n\\d t\nSELECT :x;") == {
        1: ["SELECT 1 AS one \\gset"], 3: ["\\d t"], 4: ["SELECT :x"]}


def test_copy_data_is_skipped_only_where_postgresql_entered_copy_mode():
    sql = "COPY t FROM stdin;\n1\t2\n\\.\nSELECT 1;"
    assert set(ends(sql, echoed={0, 3})) == {1, 4}
    assert set(ends(sql)) == {1, 3, 4}


def test_semicolons_inside_a_begin_atomic_body_do_not_end_the_function():
    sql = ("CREATE FUNCTION f() RETURNS int LANGUAGE sql\nBEGIN ATOMIC\n  SELECT 1;\n"
           "  SELECT CASE WHEN true THEN 2 END;\nEND;\nSELECT f();")
    assert set(ends(sql)) == {5, 6}


def test_rows_may_come_in_any_order_unless_the_query_orders_them():
    expected = [" a ", "---", " 1", " 2", "(2 rows)"]
    got = [" a ", "---", " 2", " 1", "(2 rows)"]
    assert regress.verdict("SELECT a FROM t", expected, got, None) is None
    assert regress.verdict("SELECT a FROM (SELECT a FROM t ORDER BY a) s", expected, got, None) is None
    assert regress.verdict("SELECT a FROM t ORDER BY a", expected, got, None) == "result"
    assert regress.verdict("SELECT a FROM t", expected, [*got[:3], " 3", got[4]], None) == "result"


def test_an_expected_error_passes_on_its_sqlstate_whatever_the_message():
    stmt = "SELECT bool 'x'"
    expected = ['ERROR:  invalid input syntax for type boolean: "x"']
    assert regress.verdict(stmt, expected, ["ERROR:  22P02: Could not convert string 'x' to BOOL"],
                           ["22P02"]) is None
    assert regress.verdict(stmt, expected, ['ERROR:  22023: invalid input syntax for type boolean: "x"'],
                           ["22P02"]) == "sqlstate"
    assert regress.verdict(stmt, expected, [" bool ", "------", " t", "(1 row)"], ["22P02"]) == "accepted"
    assert regress.verdict(stmt, expected, ["ERROR:  XX000: anything"], None) is None


def test_a_statement_fails_on_an_error_postgresql_does_not_raise_and_on_other_notices():
    expected = [" a ", "---", " 1", "(1 row)"]
    assert regress.verdict("SELECT 1 AS a", expected, ["ERROR:  0A000: not implemented"], None) == "error"
    assert regress.verdict("SELECT 1 AS a", ["NOTICE:  hello", *expected], expected, None) == "notice"
    assert regress.verdict("EXPLAIN (COSTS OFF) SELECT 1", ["QUERY PLAN", "---", " Result", "(1 row)"],
                           ["QUERY PLAN", "---", " Projection", "(1 row)"], None) is None


def test_errors_about_objects_an_earlier_failure_left_out_are_cascades(tmp_path):
    tree = regress_tree(tmp_path, {"t.out": EXPECTED})
    got = tmp_path / "t.out"
    got.write_text("CREATE TABLE t (a int);\nERROR:  0A000: no tables\n"
                   + "".join(f'{line}\nERROR:  42P01: relation "t" does not exist\n' for line in SQL.split("\n")[1:4]))
    variant, results = regress.compare(tree, "t", got, {4: ["42703"]}, False)
    assert variant == "t.out"
    assert {line: (r["kind"], r["cascade"]) for line, r in results.items()} == {
        1: ("error", False), 2: ("error", True), 3: ("error", True), 4: ("sqlstate", True)}


def test_statements_after_the_output_ends_did_not_run_and_the_closest_expected_variant_counts(tmp_path):
    tree = regress_tree(tmp_path, {"t.out": EXPECTED, "t_1.out": WRONG_ANSWER})
    got = tmp_path / "t.out"
    got.write_text(WRONG_ANSWER[:WRONG_ANSWER.index("SELECT b")])
    variant, results = regress.compare(tree, "t", got, {}, False)
    assert variant == "t_1.out"
    assert {line: r["kind"] for line, r in results.items()} == {1: None, 2: None, 3: None, 4: "not-run"}


def test_against_postgresql_every_statement_must_match_its_expected_output_exactly(tmp_path):
    tree = regress_tree(tmp_path, {"t.out": EXPECTED})
    got = tmp_path / "t.out"
    got.write_text(VERBOSE)
    _, results = regress.compare(tree, "t", got, {}, True)
    assert all(r["kind"] is None for r in results.values())
    assert results[4]["codes"] == ["42703"]
    got.write_text(VERBOSE.replace("(1 row)", "(1 row)\nNOTICE:  extra"))
    _, results = regress.compare(tree, "t", got, {}, True)
    assert [line for line, r in results.items() if r["kind"]] == [3]


def test_a_file_runs_after_test_setup_and_its_setup_files_in_schedule_order(monkeypatch, tmp_path):
    (tmp_path / "setup.txt").write_text("join create_misc create_index\ncreate_misc create_table\nstats *\n")
    monkeypatch.setattr(regress, "HERE", tmp_path)
    order = ["test_setup", "create_table", "create_index", "create_misc", "join", "boolean", "stats"]
    assert regress.setup_files("join", order) == ["test_setup", "create_table", "create_index", "create_misc"]
    assert regress.setup_files("boolean", order) == ["test_setup"]
    assert regress.setup_files("test_setup", order) == []
    assert regress.setup_files("stats", order) == order[:-1]
    assert regress.default_seconds("stats") > regress.default_seconds("join")


@pytest.fixture
def harness(monkeypatch, tmp_path):
    here = tmp_path / "suite"
    here.mkdir()
    (here / "setup.txt").write_text("")
    monkeypatch.setattr(regress, "HERE", here)
    monkeypatch.setattr(regress, "psql_major", lambda psql: 18)
    monkeypatch.setattr(regress, "admin", lambda args, env, sql: SimpleNamespace(returncode=0, stderr=""))
    outputs = {}

    def run_psql(args, env, sql, out):
        out.write_text(outputs.get(sql.stem, ""))
        return 0

    monkeypatch.setattr(regress, "run_psql", run_psql)
    tree = regress_tree(tmp_path, {"t.out": EXPECTED})

    def run(output, *flags):
        outputs["t"] = output
        return regress.main(["t", "--regress", str(tree), "--work", str(tmp_path / "work"), *flags])

    return SimpleNamespace(here=here, run=run, result=tmp_path / "work" / "result.json")


def test_a_new_failure_fails_the_run_until_recorded_and_a_recorded_one_that_passes_is_reported(harness, capsys):
    assert harness.run(WRONG_ANSWER) == 1
    assert "new failing (result) line 3: SELECT a FROM t" in capsys.readouterr().out
    assert harness.run(WRONG_ANSWER, "--record") == 0
    assert (harness.here / "failing" / "t.txt").read_text() == "3\n"
    assert harness.run(WRONG_ANSWER) == 0
    assert json.loads(harness.result.read_text())["failures"][0]["line"] == 3
    assert harness.run(VERBOSE) == 0
    assert "passing now (record with --record): 3" in capsys.readouterr().out
    assert harness.run(VERBOSE, "--record") == 0
    assert not (harness.here / "failing" / "t.txt").exists()


def test_an_unstable_statement_is_never_new_nor_fixed_and_recording_keeps_it(harness, capsys):
    (harness.here / "failing").mkdir()
    (harness.here / "failing" / "t.txt").write_text("3 unstable\n")
    assert harness.run(WRONG_ANSWER) == 0
    assert harness.run(VERBOSE) == 0
    assert "passing now" not in capsys.readouterr().out
    assert harness.run(VERBOSE, "--record") == 0
    assert (harness.here / "failing" / "t.txt").read_text() == "3 unstable\n"


def test_the_postgresql_run_records_the_sqlstate_each_expected_error_must_have(harness):
    assert harness.run(VERBOSE, "--target", "postgres", "--record") == 0
    assert (harness.here / "sqlstates" / "t.txt").read_text() == "4\t42703\n"
    assert harness.run(VERBOSE) == 0
    assert harness.run(VERBOSE.replace("42703", "42P01")) == 1
    assert harness.run(WRONG_ANSWER, "--target", "postgres", "--record") == 1


def test_the_report_counts_statements_failing_on_their_own_apart_from_their_cascades(tmp_path):
    def result(test, total, failures):
        passed = total - sum(f["statements"] for f in failures)
        (tmp_path / f"{test}.json").write_text(json.dumps(
            {"test": test, "total": total, "passed": passed, "failures": failures}))

    def failure(kind, got, cascade=False, error_expected=""):
        return {"kind": kind, "statements": 1, "got": got, "cascade": cascade, "error_expected": error_expected}

    result("a", 4, [failure("error", ['ERROR:  42601: syntax error at or near "PARTITION"']),
                    failure("error", ['ERROR:  42601: syntax error at or near "partition"']),
                    failure("error", ['ERROR:  42P01: relation "t" does not exist'], cascade=True)])
    result("b", 2, [failure("accepted", [" a ", "---", " 1", "(1 row)"],
                            error_expected='ERROR:  value 12 is out of range for "x"')])
    text = regress.report(tmp_path)
    assert text.splitlines()[:3] == [
        "2 files, 2 of 6 statements pass (33.3%)",
        "4 fail: 3 on their own, 1 as cascades of an earlier failure (an aborted transaction, a missing object "
        "or psql variable)",
        "on their own, by kind: error 2, accepted 1"]
    assert '2 ERROR:  42601: syntax error at or near "..."' in text
    assert "2 PARTITION" in text
    assert '1 ERROR:  value N is out of range for "..."' in text
    assert "relation" not in text
    assert (tmp_path / "summary.txt").read_text(encoding="utf-8") == text


def ctx_for(tmp_path, slowdown=1.0):
    return SimpleNamespace(root=ROOT, out_dir=tmp_path / "out", timing=Timing(),
                           config=SimpleNamespace(slowdown=slowdown), timeout_floor=180.0, skips=[])


def unit_dirs(tmp_path, summary):
    log = tmp_path / "log"
    log.write_text(f"{summary}\n")
    (tmp_path / "tmp").mkdir()
    calls = []
    return calls, SimpleNamespace(dir=tmp_path / "unit", tmp=tmp_path / "tmp", log=log, profile_dir=None,
                                  exec=lambda argv: calls.append(argv) or "res",
                                  outcome=lambda res, san_dirs=(): Outcome(PASSED, "exit 0"))


def test_every_scheduled_file_is_a_unit_against_serened_and_against_postgresql(monkeypatch, tmp_path):
    monkeypatch.setattr(regress, "REGRESS", regress_tree(tmp_path, {}, ("test_setup", "boolean", "char")))
    ctx = ctx_for(tmp_path)
    skips = [SimpleNamespace(pattern="pg-regress:char", kind="issue", reason="#1")]
    assert [u.id for u in pg_regress.pg_regress_units(ctx, None, skips)] == ["pg-regress:test_setup",
                                                                             "pg-regress:boolean"]
    assert [uid for uid, _ in ctx.skips] == ["pg-regress:char"]
    control = pg_regress.postgres_units(ctx, None, skips)
    assert [u.id for u in control] == [f"postgres:pg-regress:{t}" for t in ("test_setup", "boolean", "char")]
    assert {u.suite for u in control} == {"postgres"}
    assert len({u.group for u in control}) == 3


@pytest.mark.parametrize("stop,status", [(("exit", 0), PASSED), (("exit", -11), CRASHED)])
def test_a_unit_runs_its_file_against_a_server_of_its_own_in_its_own_directory(monkeypatch, tmp_path, stop,
                                                                                status):
    monkeypatch.setattr(regress, "REGRESS", regress_tree(tmp_path, {}, ("test_setup", "boolean")))
    cwds = []

    class Server:
        host, port, san_dir = "127.0.0.1", 5555, tmp_path / "san"

        def __init__(self, ctx, home, profile_dir=None, cwd=None):
            cwds.append(cwd)

        def start(self):
            return self

        def pid(self):
            return 1

        def stop(self):
            return stop

        def crash_signature(self):
            return "SIGSEGV in Foo"

    monkeypatch.setattr(pg_regress, "Server", Server)
    [_, unit] = pg_regress.pg_regress_units(ctx_for(tmp_path, slowdown=2.0), SimpleNamespace(override=True), [])
    calls, r = unit_dirs(tmp_path, "boolean: 95 of 98 statements pass (boolean.out)")
    out = unit.run(r)
    assert (out.status, out.detail if status == PASSED else out.signature) == (
        status, "boolean: 95 of 98 statements pass (boolean.out)" if status == PASSED else "SIGSEGV in Foo")
    [argv] = calls
    assert argv[argv.index("--statement-timeout") + 1] == "16.0"
    assert argv[argv.index("--target") + 1] == "serenedb" and "--record" in argv
    assert cwds == [r.tmp]


def test_the_reference_server_runs_as_the_runner_as_pg_regress_runs_postgresql(monkeypatch, tmp_path):
    monkeypatch.setattr(regress, "REGRESS", regress_tree(tmp_path, {}, ("test_setup", "boolean")))
    seen = {}

    class ServiceSet:
        def __init__(self, log_dir, prefix):
            pass

        def run(self, name, image, *args, ports, extra):
            seen["args"], seen["extra"] = args, extra
            return "pg"

        def address(self, name, port):
            return "127.0.0.1", 15432

        def stop(self):
            seen["stopped"] = True

    monkeypatch.setattr(pg_regress.services, "ServiceSet", ServiceSet)
    monkeypatch.setattr(pg_regress.services, "wait_for", lambda *args: None)
    monkeypatch.setattr(pg_regress.services, "fixture_image_tag", lambda name: "tag")
    [_, unit] = pg_regress.postgres_units(ctx_for(tmp_path), SimpleNamespace(override=False), [])
    calls, r = unit_dirs(tmp_path, "boolean: 98 of 98 statements pass (boolean.out)")
    assert unit.run(r).status == PASSED
    extra, ids = seen["extra"], f"{os.getuid()}:{os.getgid()}"
    assert extra[extra.index("--user") + 1] == ids
    assert f"{r.tmp / 'passwd'}:/etc/passwd:ro" in extra
    assert f":{ids}:" in (r.tmp / "passwd").read_text()
    assert seen["args"] == ("-c", "synchronous_commit=off", "-c", "backend_flush_after=256kB")
    assert "POSTGRES_INITDB_ARGS=--no-locale --encoding=UTF8 --no-sync" in extra
    assert seen["stopped"]
    [argv] = calls
    assert argv[argv.index("--target") + 1] == "postgres" and "--libdir" in argv
    assert "--statement-timeout" not in argv and "--record" not in argv


@pytest.mark.parametrize("argv,suites", [
    (["--pg-regress"], [*cli.DEFAULT_SUITES, "pg-regress"]),
    (["--suite", "sqllogic", "--pg-regress"], ["sqllogic", "pg-regress"]),
    (["--suite", "gtest", "--postgres", "changed", "--pg-regress"], ["gtest", "postgres", "pg-regress"]),
    (["--suite", "postgres", "--pg-regress"], ["postgres"]),
    (["--suite", "pg-regress"], ["pg-regress"]),
])
def test_the_regression_tests_join_whichever_suites_a_run_has(argv, suites):
    assert cli.run_suites(cli.parse_args(argv)) == suites


def test_a_run_validating_only_the_changed_postgres_tests_keeps_the_regression_tests_it_asked_for():
    units = [Unit(uid, uid.split(":")[0], None) for uid in (
        "postgres:pg-wire-simple:pg/a.test", "postgres:pg-regress:boolean", "pg-regress:boolean")]
    assert cli.keep_changed(units, [], {"postgres"}) == units[1:]


def test_a_private_server_that_hangs_or_dies_when_its_test_ends_fails_the_unit():
    server = SimpleNamespace(crash_signature=lambda: "SIGSEGV in Foo")
    passed = Outcome(PASSED, "fine")
    assert private_outcome(passed, ("exit", 0), server) is passed
    assert private_outcome(passed, None, server) is passed
    assert private_outcome(passed, ("stuck", []), server).status == STUCK
    crashed = private_outcome(passed, ("exit", -11), server)
    assert (crashed.status, crashed.signature) == (CRASHED, "SIGSEGV in Foo")
    stuck = Outcome(STUCK, "hung", signature="watchdog")
    assert private_outcome(stuck, ("exit", -11), server) is stuck
