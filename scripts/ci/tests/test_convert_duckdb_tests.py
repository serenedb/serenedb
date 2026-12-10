import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "convert_duckdb_tests.py"
CASES = Path(__file__).resolve().parent / "convert_duckdb_tests"
IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
SQLLOGIC = Path("tests/sqllogic")


SETTINGS = [
    {"name": "default_null_order", "type": "VARCHAR", "default_scope": "global"},
    {"name": "explain_output", "type": "VARCHAR", "default_scope": "local"},
    {"name": "threads", "type": "BIGINT", "scope": "global_local"},
    {"name": "max_memory", "type": "VARCHAR", "scope": "global", "aliases": ["memory_limit"]},
]
CORE_EXTENSION = """config.AddExtensionOption("demo_global", "a description (with a paren", LogicalType::BOOLEAN,
                          Value::BOOLEAN(false), SetDemo, SetScope::GLOBAL);
config.AddExtensionOption("demo_session", "x", LogicalType::BOOLEAN, Value::BOOLEAN(false),
                          [](ClientContext &context, SetScope scope, Value &value) { Apply(context); });
"""
FORK_EXTENSION = """config.AddExtensionOption("fork_global", "y", LogicalType::BOOLEAN, Value::BOOLEAN(true), nullptr,
                          SetScope::GLOBAL);
"""


@pytest.fixture(scope="module")
def conv(tmp_path_factory):
    spec = importlib.util.spec_from_file_location("convert_duckdb_tests_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    duckdb = tmp_path_factory.mktemp("serened") / "duckdb"
    for path, text in ((duckdb / "src" / "common" / "settings.json", json.dumps(SETTINGS)),
                       (duckdb / "extension" / "demo" / "demo_extension.cpp", CORE_EXTENSION),
                       (duckdb.parent / "duckdb_fork" / "src" / "fork_extension.cpp", FORK_EXTENSION)):
        path.parent.mkdir(parents=True)
        path.write_text(text)
    module.SERENED_DUCKDB = duckdb
    return module


def files(root):
    return {str(p.relative_to(root)): p.read_text() for p in sorted(root.rglob("*")) if p.is_file()}


def test_the_sample_files_convert_to_the_expected_files(conv, tmp_path):
    assert conv.main(["convert", "--duckdb", str(CASES / "duckdb"), "--work", str(tmp_path)]) == 0
    assert files(tmp_path / "converted") == files(CASES / "converted")
    assert json.loads((tmp_path / "converted.json").read_text()) == json.loads((CASES / "converted.json").read_text())


def test_an_import_without_references_places_the_expected_files_and_manifest(conv, tmp_path):
    root = tmp_path / "root"
    assert conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--work", str(tmp_path / "work"),
                      "--root", str(root)]) == 0
    assert files(root) == files(CASES / "root")


FAKE_RUNNER = r"""#!/usr/bin/env python3
import re
import sys

path, engine = sys.argv[1], sys.argv[sys.argv.index("--fake") + 1]
blocks = []
for block in open(path).read().rstrip("\n").split("\n\n"):
    lines = block.split("\n")
    head = next((i for i, line in enumerate(lines) if line.startswith(("statement", "query"))), None)
    if head is not None and f"fails on {engine}" in block:
        sql = lines[head + 1:(lines + ["----"]).index("----")]
        kind = lines[head].split()[0]
        block = "\n".join(lines[:head] + [f"{kind} error", *sql, "----", f"db error: {engine} fails", ""])
    elif head is not None and (m := re.search(rf"answers (\S+) on {engine}\b", block)):
        block = "\n".join(lines[:lines.index("----") + 1] + [m.group(1)])
    blocks.append(block)
open(path, "w").write("\n\n".join(blocks) + "\n")
"""

ENGINE_CASES = {
    "whole_pg.test": "statement ok\nCREATE TABLE t(i INTEGER)\n\nquery I\nSELECT 1\n----\n1\n",
    "whole_duck.test": "query I\nSELECT 2 -- fails on pg, answers 3 on duck\n----\n2\n",
    "split.test": ("# description: a split\nstatement ok\nCREATE TABLE t(i INTEGER)\n\n# portable\nquery I\n"
                   "SELECT 1\n----\n1\n\n# neither\nquery I\nSELECT 4 -- fails on pg, fails on duck\n----\n4\n"),
    "own.test": "query I\nSELECT 5 -- fails on pg, fails on duck\n----\n5\n",
}


def test_an_import_runs_both_references_and_places_each_file_by_the_rule(conv, tmp_path):
    for name, text in ENGINE_CASES.items():
        path = tmp_path / "duckdb" / "test" / "sql" / "x" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    runner = tmp_path / "runner"
    runner.write_text(FAKE_RUNNER)
    runner.chmod(0o755)
    root = tmp_path / "root"
    assert conv.main(["import", "--duckdb", str(tmp_path / "duckdb"), "--work", str(tmp_path / "work"),
                      "--root", str(root), "--runner", str(runner), "--pg", "--fake pg", "--duck",
                      "--fake duck", "--jobs", "2"]) == 0
    files = json.loads((root / SQLLOGIC / "duckdb_import.json").read_text())["files"]
    assert {rel: [(p["dest"], p.get("lines")) for p in e["parts"]] for rel, e in files.items()} == {
        "x/own.test": [("sdb", None)],
        "x/split.test": [("pg", ["1-9"]), ("sdb", ["1-3", "11-15"])],
        "x/whole_duck.test": [("duck", None)],
        "x/whole_pg.test": [("pg", None)],
    }
    assert files["x/whole_duck.test"]["differences"] == {"duck": [
        {"kind": "values", "line": 1, "reference": ["3"], "source": ["2"],
         "sql": "SELECT 2 -- fails on pg, answers 3 on duck"}]}
    placed = root / SQLLOGIC
    assert (placed / "any/duck/x/whole_duck.test").read_text() == \
        "show-column-names false\n\nquery\nSELECT 2 -- fails on pg, answers 3 on duck\n----\n3\n"
    assert (placed / "any/pg/duckdb/x/whole_pg.test").read_text() == ENGINE_CASES["whole_pg.test"].replace(
        "query I", "query")
    assert "SELECT 4" not in (placed / "any/pg/duckdb/x/split.test").read_text()
    assert "SELECT 4" in (placed / "sdb/duck/x/split.test").read_text()


def test_the_report_tells_where_each_file_went_and_how_it_runs_on_serened(conv, tmp_path):
    work, root = tmp_path / "work", tmp_path / "root"
    conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--work", str(work), "--root", str(root)])
    failure = {"line": 5, "sql": "SELECT 1", "outcome": "values", "class": "values"}
    results = {"sdb/duck/types/basic.test": {"status": "failed", "detail": "", "failures": [failure]},
               "sdb/duck/types/loops.test": {"status": "passed", "detail": "", "failures": []}}
    (work / "check").mkdir()
    (work / "check" / "results.json").write_text(json.dumps(results))
    conv.main(["report", "--work", str(work), "--root", str(root)])
    text = (work / "report.md").read_text()
    for line in ("| sdb | 7 |", "| recovery | 3 |", "| dropped | 3 |",
                 "| `*` | pg duck | SQL semantics: PostgreSQL first, then DuckDB | 10 |",
                 "| sdb | 1 | 1 |", "| values | 1 | 1 |",
                 "- why: changes a server-wide setting: a server of its own; area `*`",
                 "- sdb: tests/sqllogic/sdb/duck/types/basic.test fails on serened (1 records, unit failed)",
                 "  - serened, sdb line 5: values: `SELECT 1`",
                 "- sdb: tests/sqllogic/sdb/duck/types/loops.test passes on serened"):
        assert line in text.splitlines(), line


FAKE_TEST = r"""import json
import sys
from pathlib import Path

out = Path(sys.argv[sys.argv.index("--out") + 1])
basic = Path("tests/sqllogic/sdb/duck/types/basic.test")
basic.write_text(basic.read_text().replace("1\ta\n", "1\tb\n", 1))
with open(out / "results.jsonl", "w") as results:
    for name, status in (("basic", "failed"), ("loops", "passed")):
        results.write(json.dumps({"unit": f"sqllogic:pg-wire-simple:sdb/duck/types/{name}.test",
                                  "status": status}) + "\n")
"""


def test_a_check_runs_the_placed_files_on_serened_and_leaves_the_tree_as_it_was(conv, tmp_path, monkeypatch):
    work, repo = tmp_path / "work", tmp_path / "repo"
    conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--work", str(work), "--root", str(tmp_path / "root")])
    (repo / "scripts" / "ci").mkdir(parents=True)
    (repo / "scripts" / "ci" / "test.py").write_text(FAKE_TEST)
    monkeypatch.setattr(conv, "ROOT", repo)
    check = ["check", "--work", str(work), "--build-dir", str(tmp_path / "build"),
             "--only", "sdb/duck/types/basic.test", "--only", "sdb/duck/types/loops.test"]
    conv.main(check)
    results = json.loads((work / "check" / "results.json").read_text())
    assert results["sdb/duck/types/loops.test"] == {"status": "passed", "detail": "", "failures": []}
    assert [(f["sql"], f["class"]) for f in results["sdb/duck/types/basic.test"]["failures"]] == [
        ("SELECT i, s FROM t ORDER BY i", "values")]
    assert files(repo) == {"scripts/ci/test.py": FAKE_TEST}

    ours = repo / SQLLOGIC / "sdb" / "duck" / "types" / "loops.test"
    ours.parent.mkdir(parents=True)
    ours.write_text("ours")
    with pytest.raises(SystemExit, match="loops.test exists"):
        conv.main(check)
    assert files(repo) == {"scripts/ci/test.py": FAKE_TEST, "tests/sqllogic/sdb/duck/types/loops.test": "ours"}


def test_the_same_input_gives_the_same_output(conv, tmp_path):
    for name in ("a", "b"):
        conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--work", str(tmp_path / name / "work"),
                   "--root", str(tmp_path / name / "root")])
    assert files(tmp_path / "a" / "root") == files(tmp_path / "b" / "root")


def git(repo, *args):
    return subprocess.run(["git", *IDENTITY, "-C", str(repo), *args], check=True, capture_output=True,
                          text=True).stdout.strip()


def edit(path, old, new):
    text = path.read_text()
    assert old in text
    path.write_text(text.replace(old, new, 1))


def test_a_rerun_places_new_files_merges_changed_ones_and_reports_the_rest(conv, tmp_path):
    upstream = tmp_path / "duckdb"
    shutil.copytree(CASES / "duckdb", upstream)
    git(upstream, "init", "-q")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "first")
    root = tmp_path / "root"
    conv.main(["import", "--duckdb", str(upstream), "--work", str(tmp_path / "w1"), "--root", str(root)])
    ours = root / SQLLOGIC / "sdb" / "duck" / "types"
    edit(ours / "indexes.test", "# description: Indexes are serened's own\n",
         "# description: Indexes are serened's own\n# ours: an edit after the import\n")
    edit(ours / "basic.test", "SELECT 1\n----\n1\n", "SELECT 1\n----\none\n")

    sql = upstream / "test" / "sql"
    (sql / "types" / "new_file.test").write_text("query I\nSELECT 42\n----\n42\n")
    edit(sql / "types" / "indexes.test", "----\n0\n", "----\n0\n\nquery I\nSELECT count(*) FROM ix\n----\n0\n")
    edit(sql / "types" / "basic.test", "SELECT 1\n----\n1\n", "SELECT 1\n----\n2\n")
    (sql / "explain" / "explain_select.test").unlink()
    edit(sql / "storage" / "compression" / "rle.test", "SELECT 1", "SELECT 2")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "second")

    conv.main(["update", "--duckdb", str(upstream), "--work", str(tmp_path / "w2"), "--root", str(root)])
    summary = json.loads((tmp_path / "w2" / "update.json").read_text())
    assert summary["new"] == ["types/new_file.test"]
    assert summary["deleted"] == ["explain/explain_select.test"]
    assert summary["kept dropped"] == ["storage/compression/rle.test"]
    assert sorted(summary["merged"]) == ["types/basic.test", "types/indexes.test"]
    assert list(summary["conflicts"]) == ["sdb/duck/types/basic.test"]

    assert (ours / "new_file.test").read_text() == "show-column-names false\n\nquery\nSELECT 42\n----\n42\n"
    merged = (ours / "indexes.test").read_text()
    assert "# ours: an edit after the import" in merged and "SELECT count(*) FROM ix\n----\n0\n" in merged
    conflicted = (ours / "basic.test").read_text()
    assert "<<<<<<< ours\none\n=======\n2\n>>>>>>> theirs\n" in conflicted
    assert (root / SQLLOGIC / "sdb" / "duck" / "explain" / "explain_select.test").exists()

    manifest = json.loads((root / SQLLOGIC / "duckdb_import.json").read_text())
    assert manifest["upstream"] == git(upstream, "rev-parse", "HEAD")
    assert manifest["files"]["types/new_file.test"]["parts"] == [
        {"dest": "sdb", "path": "sdb/duck/types/new_file.test"}]
    assert "dropped" in manifest["files"]["storage/compression/rle.test"]
    assert manifest["files"]["types/indexes.test"]["blob"] == conv.blob_id((sql / "types" / "indexes.test").read_bytes())


def test_an_update_runs_the_references_again_for_the_parts_that_need_them(conv, tmp_path):
    upstream = tmp_path / "duckdb"
    sql = upstream / "test" / "sql" / "x"
    sql.mkdir(parents=True)
    for name, text in ENGINE_CASES.items():
        (sql / name).write_text(text)
    git(upstream, "init", "-q")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "first")
    runner = tmp_path / "runner"
    runner.write_text(FAKE_RUNNER)
    runner.chmod(0o755)
    engines = ["--runner", str(runner), "--pg", "--fake pg", "--duck", "--fake duck", "--jobs", "2"]
    root = tmp_path / "root"
    conv.main(["import", "--duckdb", str(upstream), "--work", str(tmp_path / "w1"), "--root", str(root), *engines])

    edit(sql / "whole_pg.test", "SELECT 1\n----\n1\n", "SELECT 1\n----\n1\n\nquery I\nSELECT 6\n----\n6\n")
    edit(sql / "split.test", "----\n4\n", "----\n4\n\nquery I\nSELECT 7 -- fails on pg, answers 8 on duck\n----\n7\n")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "second")
    conv.main(["update", "--duckdb", str(upstream), "--work", str(tmp_path / "w2"), "--root", str(root), *engines])

    summary = json.loads((tmp_path / "w2" / "update.json").read_text())
    assert sorted(summary["merged"]) == ["x/split.test", "x/whole_pg.test"]
    assert summary["conflicts"] == {}
    placed = root / SQLLOGIC
    assert (placed / "any/pg/duckdb/x/whole_pg.test").read_text().endswith("query\nSELECT 6\n----\n6\n")
    assert "SELECT 7 -- fails on pg, answers 8 on duck\n----\n7\n" in (placed / "sdb/duck/x/split.test").read_text()


def test_a_changed_split_file_keeps_each_record_in_its_part(conv, tmp_path):
    old = "query I\nSELECT 1\n----\n1\n\n# two\nquery I\nSELECT 2\n----\n2\n"
    new = "query I\nSELECT 1\n----\n1\n\nquery I\nSELECT 11\n----\n11\n\n# two\nquery I\nSELECT 22\n----\n22\n"
    outs_old = converted(conv, tmp_path / "old", old)
    outs_new = converted(conv, tmp_path / "new", new)
    assert conv.follow(outs_old, outs_new, old, new, [[0], [1]]) == [[0, 1], [2]]
    assert conv.line_ranges(outs_new, [0, 1]) == ["1-9"]
    assert conv.in_ranges(outs_new, ["11-15"]) == [2]


SOURCE = """statement ok
CREATE TABLE t(i INTEGER)

query
SELECT 1
----
1

statement error x is wrong
SELECT x

query
SELECT y
----
2

query
SELECT z
----
3
"""

OVERRIDDEN = """statement ok
CREATE TABLE t(i INTEGER)

query
SELECT 1
----
?column?
1

statement error
SELECT x
----
db error: ERROR: syntax error at or near "x"


query
SELECT y
----
2

query
SELECT z
----
3
"""

LOG = """failed to update `/w/f.test`: these records fail and are left as they are

Caused by:
    query failed: db error: ERROR: function z() does not exist
    [SQL] SELECT z
    at /w/f.test:17
"""


def test_outcomes_tell_same_rewritten_and_failed_records_apart(conv):
    failed = conv.failed_record_lines(LOG, Path("/w/f.test"))
    assert failed == {17}
    outcomes, _, _ = conv.record_outcomes(SOURCE, OVERRIDDEN, failed)
    assert outcomes == ["same", "values", "fail", "same", "fail"]


def test_an_incomplete_run_leaves_every_record_unknown(conv):
    outcomes, _, outs = conv.record_outcomes(SOURCE, None, set())
    assert outcomes == ["unknown"] * 5 and outs is None


@pytest.mark.parametrize("duck, ours", [
    ("1.000000", "1"),
    ("0.333333", "0.3333333333333333"),
    ("true", "t"),
    ("inf", "Infinity"),
    ("1 month", "1 mon"),
    ("[1, 2, NULL]", "{1,2,NULL}"),
    ("{'a': 1, 'b': x y}", '(1,"x y")'),
    ("{a=1, b=2}", '{"(a,1)","(b,2)"}'),
    ("\\x00\\x01", "\\\\x0001"),
    ("<REGEX>:\\d+", "42"),
    ("<slt:ignore>/x.csv", "/data/x.csv"),
])
def test_values_that_print_differently_are_the_same(conv, duck, ours):
    assert conv.same_value(duck, ours)


@pytest.mark.parametrize("duck, ours", [
    ("1", "2"),
    ("100", "101"),
    ("1000", "1009"),
    ("[1, 2]", "{1,3}"),
    ("NULL", ""),
    ("true", "f"),
    ("<!REGEX>:\\d+", "42"),
])
def test_values_that_differ_are_not_the_same(conv, duck, ours):
    assert not conv.same_value(duck, ours)


@pytest.mark.parametrize("duck, ours", [
    ("[1, 2, NULL]", "{1,2,NULL}"),
    ("[a b, '']", '{"a b",""}'),
    ("{'a': 1, 'b': x y}", '(1,"x y")'),
    ("true", "t"),
    ("-inf", "-Infinity"),
    ("2 months", "2 mons"),
    ("NULL", "NULL"),
    ("(empty)", "(empty)"),
    ("a\\\\b", "a\\\\b"),
    ("[1,2,3]", "[1,2,3]"),
    ('["a","b"]', '["a","b"]'),
    ("[(NULL,)]", "[(NULL,)]"),
])
def test_source_values_convert_to_our_text(conv, duck, ours):
    assert conv.source_to_ours(duck) == ours


@pytest.mark.parametrize("conditions, guard", [
    ("onlyif i=1", "skipif i=1"),
    ("skipif i=1", "onlyif i=1"),
    ("onlyif i>=1&&i<=1", None),
    ("onlyif i>=1\nonlyif i<=1", None),
])
def test_a_continue_guards_the_rest_of_the_loop_only_with_a_condition_the_runner_negates(conv, tmp_path, conditions,
                                                                                        guard):
    path = tmp_path / "test" / "sql" / "x" / "continue.test"
    path.parent.mkdir(parents=True)
    path.write_text(f"loop i 0 3\n\n{conditions}\ncontinue\n\nquery I\nSELECT ${{i}}\n----\n${{i}}\n\nendloop\n")
    out = conv.convert_file(tmp_path, "x/continue.test")
    if guard is None:
        assert out.custom == "`continue` under conditions the runner cannot negate"
    else:
        assert not out.custom
        assert [o.conditions for o in out.records if o.kind == "query"] == [[guard]]


SPLIT = """# description: a split
statement ok
CREATE TABLE t(i INTEGER)

statement ok
INSERT INTO t VALUES (1), (2)

# portable
query I
SELECT sum(i) FROM t
----
3

# DuckDB only
statement ok
CREATE TABLE l AS SELECT [1, 2] AS v

query I
SELECT list_sum(v) FROM l
----
3

# portable again
query I
SELECT count(*) FROM t
----
2

# after the last check
statement ok
CREATE TABLE u(i INTEGER)
"""


def converted(conv, tmp_path, text):
    path = tmp_path / "test" / "sql" / "x" / "split.test"
    path.parent.mkdir(parents=True)
    path.write_text(text)
    return conv.convert_file(tmp_path, "x/split.test").records


def test_server_wide_settings_are_the_global_ones_of_serened_duckdb(conv):
    assert conv.server_wide(conv.SERENED_DUCKDB) == {"all", "default_null_order", "max_memory", "memory_limit",
                                                     "demo_global", "fork_global"}


@pytest.mark.parametrize("sql, isolated", [
    ("SET default_null_order='nulls_first'", True),
    ("SET memory_limit = '1GB'", True),
    ("PRAGMA fork_global=true", True),
    ("SET GLOBAL explain_output='all'", True),
    ("RESET ALL", True),
    ("SET SESSION default_null_order='nulls_first'", False),
    ("SET explain_output='all'", False),
    ("SET demo_session=true", False),
    ("SET threads=4", False),
])
def test_a_file_that_sets_a_server_wide_setting_runs_on_a_server_of_its_own(conv, tmp_path, sql, isolated):
    path = tmp_path / "test" / "sql" / "x" / "setting.test"
    path.parent.mkdir(parents=True)
    path.write_text(f"statement ok\n{sql}\n\nquery I\nSELECT 1\n----\n1\n")
    assert conv.convert_file(tmp_path, "x/setting.test").isolated == isolated


def test_a_split_carries_the_setup_a_part_needs_and_nothing_after_its_last_check(conv, tmp_path):
    outs = converted(conv, tmp_path, SPLIT)
    assert [o.sql.split()[0] for o in outs] == ["CREATE", "INSERT", "SELECT", "CREATE", "SELECT", "SELECT", "CREATE"]
    pg = {i: ("fail" if i in (3, 4) else "same", None) for i in range(len(outs))}
    split = conv.plan_split(outs, ["pg", "duck"], {"pg": ({"complete": True}, pg)}, set())
    assert split == {"pg": [0, 1, 2, 5, 6], "sdb": [0, 1, 3, 4]}


def test_a_file_whose_sections_all_go_one_way_does_not_split(conv, tmp_path):
    outs = converted(conv, tmp_path, SPLIT)
    pg = {i: ("same", None) for i in range(len(outs))}
    assert conv.plan_split(outs, ["pg", "duck"], {"pg": ({"complete": True}, pg)}, set()) is None


def test_our_own_tests_take_duckdbs_text_where_it_means_the_source_value(conv, tmp_path):
    outs = converted(conv, tmp_path, "query I\nSELECT 1.0\n----\n1.000000\n\nquery I\nSELECT 2.0\n----\n2.000000\n")
    duck = {0: ("values", conv.Slt(kind="query", header="query", results=["1"])),
            1: ("values", conv.Slt(kind="query", header="query", results=["3"]))}
    assert [o.results for o in conv.sdb_values(outs, duck)] == [["1"], ["2.000000"]]


@pytest.mark.parametrize("placed, unit", [
    ("any/pg/duckdb/x/y.test", "sqllogic:pg-wire-simple:sdb/pg/any/duckdb/x/y.test"),
    ("any/duck/x/y.test", "sqllogic:pg-wire-simple:sdb/duck/any/x/y.test"),
    ("sdb/duck/x/y.test", "sqllogic:pg-wire-simple:sdb/duck/x/y.test"),
    ("recovery/duckdb/x/y.test", "recovery:recovery/duckdb/x/y.test"),
])
def test_a_placed_file_runs_as_its_unit(conv, placed, unit):
    assert conv.unit_of(placed) == unit


MISSING = "db error: ERROR: function foo() does not exist"


@pytest.mark.parametrize("outcome, want, got, names, cls", [
    ("unknown", ("query", ["1"]), None, False, "not run"),
    ("fail", ("query", ["1"]), ("query", ["1"]), False, "syntax error"),
    ("fail", ("query", ["1"]), ("query error", [MISSING]), False, "error instead of rows: missing function"),
    ("fail", ("statement ok", None), ("statement error", ["db error: ERROR: not implemented: x"]), False,
     "statement fails: not implemented"),
    ("fail", ("statement error", ["x"]), ("statement ok", None), False, "no error"),
    ("values", ("statement error", ["x"]), ("statement error", [MISSING]), False, "other error message"),
    ("values", ("query", ["a", "1"]), ("query", ["b", "1"]), True, "column names"),
    ("values", ("query", ["1.000000\ttrue"]), ("query", ["1\tt"]), False, "same values, printed differently"),
    ("values", ("query", ["1"]), ("query", ["2"]), False, "values"),
    ("values", ("query", ["100"]), ("query", ["101"]), False, "values"),
    ("values", ("statement count 3", None), ("statement count 2", None), False, "row count"),
])
def test_a_failure_on_serened_gets_its_class(conv, outcome, want, got, names, cls):
    def slt(header, results):
        return conv.Slt(kind=header.split()[0], header=header, sql="SELECT 1", results=results)

    entry = conv.failure_entry(outcome, slt(*want), slt(*got) if got else None, names)
    assert entry["class"] == cls
