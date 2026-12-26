import argparse
import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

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
EXTENSION_ENTRIES = """static constexpr const char *AUTOLOADABLE_EXTENSIONS[] = {
    "json", "parquet", "tpch"}; // END_OF_AUTOLOADABLE_EXTENSIONS
"""


@pytest.fixture(scope="module")
def conv(tmp_path_factory):
    spec = importlib.util.spec_from_file_location("convert_duckdb_tests_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    duckdb = tmp_path_factory.mktemp("serened") / "iresearch"
    core = tmp_path_factory.mktemp("duckdb")
    for path, text in ((duckdb / "common" / "settings.json", json.dumps(SETTINGS)),
                       (core / "src" / "include" / "duckdb" / "main" / "extension_entries.hpp", EXTENSION_ENTRIES),
                       (duckdb / "demo" / "demo_extension.cpp", CORE_EXTENSION),
                       (duckdb / "fork" / "s3" / "fork_extension.cpp", FORK_EXTENSION)):
        path.parent.mkdir(parents=True)
        path.write_text(text)
    module.SERENED_DUCKDB = duckdb
    module.DUCKDB_CORE = core
    return module


@pytest.fixture(autouse=True)
def sources(conv):
    serened, core = conv.SERENED_DUCKDB, conv.DUCKDB_CORE
    yield
    conv.SERENED_DUCKDB, conv.DUCKDB_CORE = serened, core


def files(root):
    return {str(p.relative_to(root)): p.read_text() for p in sorted(root.rglob("*")) if p.is_file()}


def test_the_sample_files_convert_to_the_expected_files(conv, tmp_path):
    assert conv.main(["convert", "--duckdb", str(CASES / "duckdb"), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path)]) == 0
    assert files(tmp_path / "converted") == files(CASES / "converted")
    assert json.loads((tmp_path / "converted.json").read_text()) == json.loads((CASES / "converted.json").read_text())


def test_data_sizes_keeps_a_data_file_whose_name_looks_like_a_glob(conv, tmp_path):
    csv = tmp_path / "data" / "csv"
    csv.mkdir(parents=True)
    (csv / "[avalon]_daily-avg.csv").write_text("a\tb\n")
    (csv / "n_daily-avg.csv").write_text("x\n")
    assert conv.data_sizes(tmp_path, ["data/csv/[avalon]_daily-avg.csv"]) == {
        "data/csv/n_daily-avg.csv": 2, "data/csv/[avalon]_daily-avg.csv": 4}
    assert conv.data_sizes(tmp_path, ["data/csv/*.csv"]) == {
        "data/csv/n_daily-avg.csv": 2, "data/csv/[avalon]_daily-avg.csv": 4}


def test_an_import_without_references_places_the_expected_files_and_manifest(conv, tmp_path):
    root = tmp_path / "root"
    assert conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "work"),
                      "--root", str(root)]) == 0
    assert files(root) == files(CASES / "root")


FAKE_RUNNER = r"""#!/usr/bin/env python3
import re
import sys

if "--override" not in sys.argv:
    sys.exit(0)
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
    "listing.test": ("statement ok\nCREATE TABLE t(i INTEGER)\n\n# portable\nquery I\nSELECT 1\n----\n1\n\n"
                     "# lists\nquery I\nSELECT count(*) FROM duckdb_tables()\n----\n1\n"),
    "listing_only.test": "query I\nSELECT count(*) FROM duckdb_views()\n----\n0\n",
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
    assert conv.main(["import", "--duckdb", str(tmp_path / "duckdb"), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "work"),
                      "--root", str(root), "--runner", str(runner), "--pg", "--fake pg", "--duck",
                      "--fake duck", "--jobs", "2"]) == 0
    files = json.loads((root / "tests" / "resources" / "duckdb_import.json").read_text())["files"]
    assert {rel: [(p["dest"], p.get("lines")) for p in e["parts"]] for rel, e in files.items()} == {
        "x/listing.test": [("pg", ["1-8"]), ("recovery", ["1-2", "10-14"])],
        "x/listing_only.test": [("recovery", None)],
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
    conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(work), "--root", str(root)])
    failure = {"line": 5, "sql": "SELECT 1", "outcome": "values", "class": "values"}
    results = {"sdb/duck/types/basic.test": {"status": "failed", "detail": "", "failures": [failure]},
               "sdb/duck/types/loops.test": {"status": "passed", "detail": "", "failures": []}}
    (work / "check").mkdir()
    (work / "check" / "results.json").write_text(json.dumps(results))
    conv.main(["report", "--work", str(work), "--root", str(root)])
    text = (work / "report.md").read_text()
    for line in ("| sdb | 9 |", "| recovery | 5 |", "| dropped | 1 |",
                 "| `*` | pg duck | SQL semantics: PostgreSQL first, then DuckDB | 10 |",
                 "| sdb | 1 | 1 |", "| values | 1 | 1 |",
                 "- why: changes a server-wide setting: a server of its own; area `*`",
                 "- why: creates databases, which are server-wide: a server of its own; area `*`",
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
    conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(work), "--root", str(tmp_path / "root")])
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
        conv.main(["import", "--duckdb", str(CASES / "duckdb"), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / name / "work"),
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
    conv.main(["import", "--duckdb", str(upstream), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "w1"), "--root", str(root)])
    ours = root / SQLLOGIC / "sdb" / "duck" / "types"
    edit(ours / "indexes.test", "# description: Indexes are serened's own\n",
         "# description: Indexes are serened's own\n# ours: an edit after the import\n")
    edit(ours / "basic.test", "SELECT 1\n----\n1\n", "SELECT 1\n----\none\n")

    sql = upstream / "test" / "sql"
    (sql / "types" / "new_file.test").write_text("query I\nSELECT 42\n----\n42\n")
    edit(sql / "types" / "indexes.test", "----\n0\n", "----\n0\n\nquery I\nSELECT count(*) FROM ix\n----\n0\n")
    edit(sql / "types" / "basic.test", "SELECT 1\n----\n1\n", "SELECT 1\n----\n2\n")
    (sql / "explain" / "explain_select.test").unlink()
    edit(sql / "storage_version" / "bump.test", "SELECT 1", "SELECT 2")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "second")

    conv.main(["update", "--duckdb", str(upstream), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "w2"), "--root", str(root)])
    summary = json.loads((tmp_path / "w2" / "update.json").read_text())
    assert summary["new"] == ["types/new_file.test"]
    assert summary["deleted"] == ["explain/explain_select.test"]
    assert summary["kept dropped"] == ["storage_version/bump.test"]
    assert sorted(summary["merged"]) == ["types/basic.test", "types/indexes.test"]
    assert list(summary["conflicts"]) == ["sdb/duck/types/basic.test"]

    assert (ours / "new_file.test").read_text() == \
        "show-column-names false\ncontrol comparemode duckdb\n\nquery\nSELECT 42\n----\n42\n"
    merged = (ours / "indexes.test").read_text()
    assert "# ours: an edit after the import" in merged and "SELECT count(*) FROM ix\n----\n0\n" in merged
    conflicted = (ours / "basic.test").read_text()
    assert "<<<<<<< ours\none\n=======\n2\n>>>>>>> theirs\n" in conflicted
    assert (root / SQLLOGIC / "sdb" / "duck" / "explain" / "explain_select.test").exists()

    manifest = json.loads((root / "tests" / "resources" / "duckdb_import.json").read_text())
    assert manifest["upstream"] == git(upstream, "rev-parse", "HEAD")
    assert manifest["files"]["types/new_file.test"]["parts"] == [
        {"dest": "sdb", "path": "sdb/duck/types/new_file.test"}]
    assert "dropped" in manifest["files"]["storage_version/bump.test"]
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
    conv.main(["import", "--duckdb", str(upstream), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "w1"), "--root", str(root), *engines])

    edit(sql / "whole_pg.test", "SELECT 1\n----\n1\n", "SELECT 1\n----\n1\n\nquery I\nSELECT 6\n----\n6\n")
    edit(sql / "split.test", "----\n4\n", "----\n4\n\nquery I\nSELECT 7 -- fails on pg, answers 8 on duck\n----\n7\n")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "second")
    conv.main(["update", "--duckdb", str(upstream), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "w2"), "--root", str(root), *engines])

    summary = json.loads((tmp_path / "w2" / "update.json").read_text())
    assert sorted(summary["merged"]) == ["x/split.test", "x/whole_pg.test"]
    assert summary["conflicts"] == {}
    placed = root / SQLLOGIC
    assert (placed / "any/pg/duckdb/x/whole_pg.test").read_text().endswith("query\nSELECT 6\n----\n6\n")
    assert "SELECT 7 -- fails on pg, answers 8 on duck\n----\n7\n" in (placed / "sdb/duck/x/split.test").read_text()


def test_a_test_outside_test_sql_is_imported_under_its_directory(conv, tmp_path):
    upstream = tmp_path / "duckdb"
    for path, text in (("test/sql/types/a.test", "query I\nSELECT 1\n----\n1\n"),
                       ("test/issues/b.test", "query I\nSELECT 2\n----\n2\n"),
                       ("test/issues/notes.txt", "")):
        (upstream / path).parent.mkdir(parents=True, exist_ok=True)
        (upstream / path).write_text(text)
    git(upstream, "init", "-q")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "first")
    assert conv.all_rels(upstream) == ["issues/b.test", "types/a.test"]
    assert conv.source_bytes(upstream, "issues/b.test") == b"query I\nSELECT 2\n----\n2\n"
    assert conv.source_bytes(upstream, "types/a.test") == b"query I\nSELECT 1\n----\n1\n"

    (upstream / "test" / "issues" / "c.test").write_text("query I\nSELECT 3\n----\n3\n")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "second")
    assert conv.chosen_files(argparse.Namespace(files=None, range="HEAD~1.."), upstream, set()) == {"issues/c.test"}
    named = argparse.Namespace(files=["test/sql/types/a.test", "test/issues/b.test", "types/a.test"], range=None)
    assert conv.chosen_files(named, upstream, set()) == {"types/a.test", "issues/b.test"}

    (upstream / "test" / "types").mkdir()
    (upstream / "test" / "types" / "a.test").write_text("")
    with pytest.raises(SystemExit, match="test/sql and test/ both hold types/a.test"):
        conv.all_rels(upstream)


@pytest.mark.parametrize("rel, rule", [("extension/load_extension.test", "drop"), ("sqlite/select1.test_slow", "drop"),
                                       ("sqlite/tags/tags-1.test", "drop"), ("parquet/time_millis.test", "duck"),
                                       ("geoparquet/roundtrip.test", "duck"), ("issues/general/x.test", "pg duck"),
                                       ("function/list/lambdas/arrow/filter_deprecated.test", "drop"),
                                       ("function/list/lambdas/arrow/test_deprecated_lambda.test", "pg duck"),
                                       ("settings/deprecated_settings.test", "drop"),
                                       ("copy/parquet/parquet_debug_use_openssl.test", "drop"),
                                       ("table_function/duckdb_dialects.test", "drop"),
                                       ("settings/integer_division_setting.test", "duck")])
def test_duckdbs_tests_outside_test_sql_run_where_their_area_says(conv, rel, rule):
    assert conv.area_rule(rel)[1] == rule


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


def test_a_statement_postgresql_blocks_on_fails_even_where_duckdb_expects_an_error(conv):
    source = "statement error\nINSERT INTO t VALUES (1)\n----\nConflict on tuple deletion\n"
    blocked = "statement error\nINSERT INTO t VALUES (1)\n----\ndb error: ERROR: canceling statement due to lock timeout\n"
    other = "statement error\nINSERT INTO t VALUES (1)\n----\ndb error: ERROR: duplicate key value\n"
    assert conv.record_outcomes(source, blocked, set())[0] == ["fail"]
    assert conv.record_outcomes(source, other, set())[0] == ["values"]


def test_a_record_duckdb_answers_with_a_missing_extension_fails_there(conv):
    source = "statement error\nATTACH 'dbname=x' AS d (TYPE POSTGRES, CONNECT_DISPLAY NULL)\n----\nnot supported\n"
    missing = ('statement error\nATTACH \'dbname=x\' AS d (TYPE POSTGRES, CONNECT_DISPLAY NULL)\n----\n'
               'IO Error: Extension "/opt/duckdb/postgres_scanner.duckdb_extension" not found.\n')
    assert conv.record_outcomes(source, missing, set())[0] == ["fail"]


def test_postgresql_s_reference_checks_the_extended_protocol_on_what_the_simple_one_wrote(conv, tmp_path):
    args = SimpleNamespace(pg="--host h --port 1 --engine postgres --label postgres")
    assert conv.extended_args(args) == ["--host", "h", "--port", "1", "--engine", "postgres-extended", "--label",
                                        "postgres"]
    log = tmp_path / "f.log"
    status = conv.run_one(["sh", "-c", "echo simple"], None, log, 10, ["sh", "-c", "echo extended; exit 1"])
    assert status["rc"] == 0 and status["check_rc"] == 1
    assert log.read_text() == "simple\n" and conv.check_log(log).read_text() == "extended\n"
    status = conv.run_one(["sh", "-c", "echo simple"], None, log, 10)
    assert "check_rc" not in status and log.read_text() == "simple\n" and not conv.check_log(log).exists()


def test_an_extended_failure_marks_the_record_it_hit_in_the_rewritten_file(conv, tmp_path):
    in_text = "query I\nSELECT 1\n----\nx\n\nstatement error\nEXECUTE v\n"
    out_text = "query I\nSELECT 1\n----\n1\n2\n3\n\nstatement error\nEXECUTE v\n"
    path = tmp_path / "f.test"
    log = tmp_path / "f.log"
    conv.check_log(log).write_text(f"failed\n    at {path}:8\n")
    assert conv.check_failures(log, path, in_text, out_text) == {6}
    outcomes, _, _ = conv.record_outcomes(in_text, out_text, conv.check_failures(log, path, in_text, out_text))
    assert outcomes == ["values", "fail"]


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
    ("[[1, 2], NULL, [], [a b]]", '{{1,2},NULL,{},{"a b"}}'),
    ("[{a=1}]", '{{"(a,1)"}}'),
    ("{'a': [1, 2]}", '("{1,2}")'),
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


def convert_text(conv, tmp_path, text, rel="x/t.test"):
    path = tmp_path / "test" / "sql" / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return conv.convert_file(tmp_path, rel)


def sql_of(conv, out, duck=False):
    return [conv.record_sql(o, duck) for o in out.records
            if o.kind in conv.RUNNABLE and not conv.skipped_by(o, duck) and not (duck and "restart" in o.tags)]


@pytest.mark.parametrize("attach, ours", [
    ("ATTACH ':memory:' AS db1", "CREATE DATABASE db1;"),
    ("ATTACH DATABASE ':memory:' AS db1;", "CREATE DATABASE db1;"),
    ("ATTACH '__TEST_DIR__/db1.db'", "CREATE DATABASE db1;"),
    ("ATTACH '{TEST_DIR}/f.db' AS db1 (STORAGE_VERSION 'v1.2.0', TYPE DUCKDB)", "CREATE DATABASE db1;"),
    ("ATTACH IF NOT EXISTS '__TEST_DIR__/f.db' AS db1", "CREATE DATABASE IF NOT EXISTS db1;"),
    ("ATTACH '__TEST_DIR__/f.db' AS db1 (BLOCK_SIZE 16384, ROW_GROUP_SIZE 2048)",
     "CREATE DATABASE db1 WITH (BLOCK_SIZE = 16384, ROW_GROUP_SIZE = 2048);"),
    ("ATTACH ':memory:' AS \"my\"\"db1\"", "CREATE DATABASE \"my\"\"db1\";"),
])
def test_an_attached_duckdb_database_becomes_ours(conv, tmp_path, attach, ours):
    out = convert_text(conv, tmp_path, f"statement ok\n{attach}\n\nquery I\nSELECT 1\n----\n1\n")
    assert sql_of(conv, out)[0] == ours
    assert sql_of(conv, out, duck=True)[0] == conv.Converter(tmp_path, "x/t.test").keywords(attach, 1)
    assert out.isolated and not out.persistent and not out.drop


def test_attach_or_replace_drops_our_database_first(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nATTACH OR REPLACE ':memory:' AS db1\n\nquery I\nSELECT 1\n----\n1\n")
    assert sql_of(conv, out) == ["DROP DATABASE IF EXISTS db1;", "CREATE DATABASE db1;", "SELECT 1"]
    assert sql_of(conv, out, duck=True) == ["ATTACH OR REPLACE ':memory:' AS db1", "SELECT 1"]


@pytest.mark.parametrize("attach", [
    "ATTACH '__TEST_DIR__/f.db' AS db1 (READ_ONLY)",
    "ATTACH '__TEST_DIR__/f.db' AS db1 (ENCRYPTION_KEY 'k')",
    "ATTACH 'data/storage/f.db' AS db1",
    "ATTACH 's3://bucket/f.db' AS db1",
])
def test_a_duckdb_file_feature_stays_out(conv, tmp_path, attach):
    out = convert_text(conv, tmp_path, f"statement ok\n{attach}\n\nquery I\nSELECT * FROM db1.t\n----\n1\n\n"
                                       "# own\nquery I\nSELECT 1\n----\n1\n")
    assert sql_of(conv, out) == ["SELECT 1"]
    assert not out.isolated


def test_a_database_file_unzipped_from_duckdbs_data_stays_out(conv, tmp_path):
    out = convert_text(conv, tmp_path, "unzip data/storage/f.db.gz __TEST_DIR__/f.db\n\nstatement ok\n"
                                       "ATTACH '__TEST_DIR__/f.db' AS db1\n\nquery I\nSELECT * FROM db1.t\n----\n1\n\n"
                                       "# own\nquery I\nSELECT count(*) FROM read_csv('data/csv/a.csv')\n----\n1\n")
    assert sql_of(conv, out) == ["SELECT count(*) FROM read_csv('${TEST_RESOURCES}/duckdb/data/csv/a.csv')"]
    assert out.data == {"data/csv/a.csv"} and not out.isolated


def test_duckdb_loads_a_linked_extension_it_does_not_load_itself(conv, tmp_path):
    out = convert_text(conv, tmp_path, "require json\n\nrequire spatial\n\nquery I\nSELECT 1\n----\n1\n")
    assert conv.render(out.records)[0] == "onlyif duckdb\nstatement ok\nLOAD spatial\n\nquery\nSELECT 1\n----\n1\n"


@pytest.mark.parametrize("duck, sdb", [
    ("SELECT count(*) FROM duckdb_logs()", "SELECT count(*) FROM sdb_logs()"),
    ("CALL truncate_duckdb_logs()", "CALL truncate_sdb_logs()"),
    ("SELECT parse_duckdb_log_message('a', 'b')", "SELECT parse_sdb_log_message('a', 'b')"),
    ("SELECT my_duckdb_logs()", "SELECT my_duckdb_logs()"),
])
def test_duckdbs_system_functions_are_sereneds(conv, tmp_path, duck, sdb):
    out = convert_text(conv, tmp_path, f"statement ok\n{duck}\n")
    assert [o.sql for o in out.records if o.kind == "statement"] == [sdb]


@pytest.mark.parametrize("call, source, sdb", [
    ("CALL enable_logging('PhysicalOperator');", "duckdb_logs_parsed('PhysicalOperator')",
     "CALL enable_logging('PhysicalOperator', storage='memory');"),
    ("CALL enable_logging()", "duckdb_logs", "CALL enable_logging(storage='memory')"),
    ("CALL enable_logging(level='DEBUG')", "duckdb_log_contexts()",
     "CALL enable_logging(level='DEBUG', storage='memory')"),
    ("CALL enable_logging(storage='stdout')", "duckdb_logs", "CALL enable_logging(storage='stdout')"),
    ("CALL enable_logging(storage_path='a.csv')", "duckdb_logs", "CALL enable_logging(storage_path='a.csv')"),
    ("CALL enable_logging('QueryLog')", "range(1)", "CALL enable_logging('QueryLog')"),
])
def test_the_log_a_file_reads_stays_in_memory(conv, tmp_path, call, source, sdb):
    out = convert_text(conv, tmp_path, f"statement ok\n{call}\n\nquery I\nSELECT count(*) > 0 FROM {source}\n----\ntrue\n")
    assert sql_of(conv, out)[0] == sql_of(conv, out, duck=True)[0] == sdb


@pytest.mark.parametrize("record, header", [
    ("query I\nSELECT i FROM t\n----\n2\n1\n", "query rowsort"),
    ("query I nosort\nSELECT i FROM t\n----\n2\n1\n", "query rowsort"),
    ("query I\nSELECT i FROM t ORDER BY i DESC\n----\n2\n1\n", "query"),
    ("query I\nSELECT max(i) FROM t\n----\n2\n", "query"),
    ("query I valuesort\nSELECT i FROM t\n----\n1\n2\n", "query valuesort"),
    ("query I\nSELECT i FROM t\n----\n2 values hashing to 6d5f7f1f6e5b0e1c1e8e2c9e1e1f2a3b\n", "query"),
])
def test_rows_without_order_by_compare_sorted(conv, tmp_path, record, header):
    out = convert_text(conv, tmp_path, record)
    assert [o.header for o in out.records if o.kind == "query"] == [header]


@pytest.mark.parametrize("duck, sdb", [
    ("SELECT '\\xAA\\xBB'::BLOB", "SELECT from_hex('AABB')::BLOB"),
    ("SELECT blob 'aa\\x80' || BYTEA 'it''s\\x00'", "SELECT from_hex('616180') || from_hex('6974277300')"),
    ("SELECT 'x', 'a\\x41' :: VARBINARY", "SELECT 'x', from_hex('6141') :: VARBINARY"),
    ("SELECT '\\xE2\\x98'::BINARY", "SELECT from_hex('E298')::BINARY"),
    ("INSERT INTO blobs VALUES ('\\xAA\\xFF')", "INSERT INTO blobs VALUES ('\\xAA\\xFF')"),
    ("SELECT E'\\x41'::BLOB, 'é\\x00'::BLOB", "SELECT E'\\x41'::BLOB, 'é\\x00'::BLOB"),
])
def test_a_blob_literal_with_hex_escapes_is_from_hex(conv, tmp_path, duck, sdb):
    out = convert_text(conv, tmp_path, f"statement ok\n{duck}\n")
    assert sql_of(conv, out) == [sdb]


def test_a_check_of_duckdbs_checkpointer_log_is_left_out(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE TABLE t AS SELECT range i FROM range(10)\n\n"
                                       "query I\nSELECT count(*) FROM duckdb_logs WHERE message.starts_with("
                                       "'ColumnDataCheckpointer FinalAnalyze')\n----\n1\n\n"
                                       "query I\nSELECT count(*) FROM t\n----\n10\n")
    assert sql_of(conv, out) == ["CREATE TABLE t AS SELECT range i FROM range(10)", "SELECT count(*) FROM t"]


@pytest.mark.parametrize("check, kept", [
    ("<REGEX>:.*Type: Index Scan.*", False),
    ("<REGEX>:.*Row Groups Scanned: 1 / 2.*", False),
    ("<!REGEX>:.*Index Scan.*", True),
    ("<REGEX>:.*HASH_JOIN.*", True),
])
def test_a_plan_checked_for_duckdbs_storage_is_left_out(conv, tmp_path, check, kept):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE TABLE t(i INTEGER PRIMARY KEY)\n\n"
                                       f"query II\nEXPLAIN ANALYZE SELECT * FROM t WHERE i = 1\n----\n"
                                       f"analyzed_plan\t{check}\n")
    assert any(o.kind == "query" for o in out.records) == kept


@pytest.mark.parametrize("record, rows", [
    ("query II\nSELECT i, s FROM t\n----\n42\tb\nNULL\ta\n340\tc\n", ["340\tc", "42\tb", "NULL\ta"]),
    ("query I rowsort\nSELECT i FROM t\n----\n2\n10\n1\n", ["1", "10", "2"]),
    ("query I\nSELECT i FROM t ORDER BY i DESC\n----\n2\n1\n", ["2", "1"]),
])
def test_rows_compared_sorted_expect_the_runners_order(conv, tmp_path, record, rows):
    out = convert_text(conv, tmp_path, record)
    assert [o.results for o in out.records if o.kind == "query"] == [rows]


def test_an_extension_forks_tests_and_data_go_under_its_name(conv, tmp_path, monkeypatch):
    for name in ("SOURCE", "DATA", "DEST"):
        monkeypatch.setattr(conv, name, getattr(conv, name))
    conv.use_source("duckdb_demo")
    assert conv.DEST == {"pg": "any/pg/duckdb_demo", "duck": "any/duck/duckdb_demo", "sdb": "sdb/duck/duckdb_demo",
                         "recovery": "recovery/duckdb_demo"}
    root = tmp_path / "root"
    assert conv.manifest_path(argparse.Namespace(resources=None), root) == \
        root / "tests" / "resources" / "duckdb_demo_import.json"
    assert conv.manifest_path(argparse.Namespace(resources=tmp_path / "res"), root) == \
        tmp_path / "res" / "duckdb_demo_import.json"
    out = convert_text(conv, tmp_path, "query I\nSELECT count(*) FROM 'data/csv/a.csv'\n----\n1\n")
    assert [o.sql for o in out.records if o.kind == "query"] == [
        "SELECT count(*) FROM '${TEST_RESOURCES}/duckdb_demo/data/csv/a.csv'"]


def test_duckdbs_working_directory_alone_is_where_its_data_went(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nSET VARIABLE w = 'file:///' || ltrim('{WORKING_DIRECTORY}', '/')\n")
    assert sql_of(conv, out) == ["SET VARIABLE w = 'file:///' || ltrim('${TEST_RESOURCES}/duckdb', '/')"]


def test_a_write_to_duckdbs_data_goes_to_the_tests_directory(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement error\nCOPY t TO '{DATA_DIR}/csv/a.csv' (encoding 'utf-16')\n----\n"
                                       "not supported\n\nquery I\nSELECT count(*) FROM '{DATA_DIR}/csv/b.csv'\n----\n1\n")
    assert [o.sql for o in out.records if o.kind in ("statement", "query")] == [
        "COPY t TO '${__TEST_DIR__}/a.csv' (encoding 'utf-16')", "SELECT count(*) FROM '${TEST_RESOURCES}/duckdb/data/csv/b.csv'"]
    assert out.data == {"data/csv/b.csv"}


def test_a_session_that_sets_its_own_explain_format_keeps_it(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nSET explain_output_format = 'SERVER';\n\n"
                                       "query II\nEXPLAIN SELECT 1\n----\nphysical_plan\t<REGEX>:.*PROJECTION.*\n")
    assert [o.sql for o in out.records if "explain_output_format" in o.sql] == ["SET explain_output_format = 'SERVER';"]


def test_a_copy_from_duckdbs_memory_database_copies_from_the_files_database(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCOPY FROM DATABASE memory TO db1\n")
    assert sql_of(conv, out) == ["COPY FROM DATABASE ${__DATABASE__} TO db1"]


def test_each_session_that_checks_a_plan_gets_duckdbs_explain_columns(conv, tmp_path):
    out = convert_text(conv, tmp_path, "query II\nEXPLAIN SELECT 1\n----\nphysical_plan\t<REGEX>:.*PROJECTION.*\n\n"
                                       "query II con1\nEXPLAIN SELECT 2\n----\nphysical_plan\t<REGEX>:.*PROJECTION.*\n\n"
                                       "query II\nEXPLAIN SELECT 3\n----\nphysical_plan\t<REGEX>:.*PROJECTION.*\n")
    sets = [o.connection for o in out.records if o.sql == "SET explain_output_format = 'CLI'"]
    assert sets == [None, "con1"]
    assert "explain_output_format" not in conv.reference_text(out.records, "duck")


def test_the_data_a_loop_reads_is_every_file_of_the_loop(conv, tmp_path):
    out = convert_text(conv, tmp_path, "foreach i 1 2\n\nquery I\nSELECT count(*) FROM 'data/csv/a_${i}.csv'\n"
                                       "----\n1\n\nendloop\n\nloop j 0 2\n\nquery I\n"
                                       "SELECT count(*) FROM 'data/csv/${k}/b_${j}.csv'\n----\n1\n\nendloop\n")
    assert out.data == {"data/csv/a_1.csv", "data/csv/a_2.csv", "data/csv/*/b_0.csv", "data/csv/*/b_1.csv"}


@pytest.mark.parametrize("attach", ["ATTACH 'host=x' AS p (TYPE postgres)", "ATTACH 'f.sqlite' AS s (TYPE sqlite)"])
def test_another_catalog_type_is_not_a_duckdb_database(conv, tmp_path, attach):
    out = convert_text(conv, tmp_path, f"statement ok\n{attach}\n\nquery I\nSELECT 1\n----\n1\n")
    assert sql_of(conv, out)[0] == attach and not out.isolated


def test_detach_drops_our_database(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nATTACH '__TEST_DIR__/f.db' AS db1\n\nstatement ok\n"
                                       "DETACH DATABASE IF EXISTS db1\n\nstatement ok\nATTACH ':memory:' AS m\n\n"
                                       "statement ok\nDETACH m\n\nstatement ok\nATTACH ':memory:' AS m\n")
    assert sql_of(conv, out) == ["CREATE DATABASE db1;", "DROP DATABASE IF EXISTS db1;", "CREATE DATABASE m;",
                                 "DROP DATABASE m;", "CREATE DATABASE m;"]


REATTACH = """statement ok
ATTACH '__TEST_DIR__/f.db' AS db1

statement ok
CREATE TABLE db1.main.t AS SELECT 42 AS i

statement ok
DETACH db1

statement error
SELECT * FROM db1.t
----
does not exist

statement ok
ATTACH '__TEST_DIR__/f.db' AS db1

query I
SELECT * FROM db1.t
----
42
"""


def test_a_database_detached_and_attached_again_survives_a_restart(conv, tmp_path):
    out = convert_text(conv, tmp_path, REATTACH)
    assert sql_of(conv, out) == ["CREATE DATABASE db1;", "CREATE TABLE db1.public.t AS SELECT 42 AS i",
                                 "SET sdb_faults = 'shutdown_on_packet';", "SELECT 1;", "SELECT 1;",
                                 "SELECT * FROM db1.public.t"]
    assert sql_of(conv, out, duck=True) == ["ATTACH '${__TEST_DIR__}/f.db' AS db1",
                                            "CREATE TABLE db1.main.t AS SELECT 42 AS i", "DETACH db1",
                                            "SELECT * FROM db1.t", "ATTACH '${__TEST_DIR__}/f.db' AS db1",
                                            "SELECT * FROM db1.t"]
    assert out.persistent and out.isolated


def test_a_database_detached_and_attached_again_in_a_loop_stays_without_restarts(conv, tmp_path):
    out = convert_text(conv, tmp_path, "concurrentforeach name foo bar\n\nstatement ok\n"
                                       "ATTACH '__TEST_DIR__/${name}.db' AS ${name}\n\nloop i 0 10\n\nstatement ok\n"
                                       "DETACH ${name}\n\nstatement ok\nATTACH '__TEST_DIR__/${name}.db' AS ${name}\n\n"
                                       "endloop\n\nendloop\n")
    assert sql_of(conv, out) == ["CREATE DATABASE ${name};"]
    assert not out.persistent


def test_after_a_restart_our_database_is_still_there(conv, tmp_path):
    out = convert_text(conv, tmp_path, "load __TEST_DIR__/main.db\n\nstatement ok\nATTACH '__TEST_DIR__/f.db' AS db1\n\n"
                                       "restart\n\nstatement ok\nATTACH '__TEST_DIR__/f.db' AS db1\n\nquery I\n"
                                       "SELECT 1\n----\n1\n")
    assert sql_of(conv, out) == ["CREATE DATABASE db1;", "SET sdb_faults = 'shutdown_on_packet';", "SELECT 1;",
                                 "SELECT 1;", "SELECT 1"]
    assert sql_of(conv, out, duck=True) == ["ATTACH '${__TEST_DIR__}/f.db' AS db1",
                                            "ATTACH '${__TEST_DIR__}/f.db' AS db1", "SELECT 1"]


SESSION = """load __TEST_DIR__/s.db

statement ok
ATTACH '__TEST_DIR__/f.db' AS db1

statement ok
SET threads=1;

statement ok
SET VARIABLE initial_database = current_database();

statement ok
SET disabled_optimizers='join_order';

statement ok
SET threads=2;

statement ok
RESET disabled_optimizers;

statement ok
SET debug_verify_blocks=true

query I con1
SELECT i FROM range(3) t(i) LIMIT 1
----
0

statement ok con1
SET threads=4;

foreach v 1 2

statement ok
SET VARIABLE v = {v};

endloop

RESTART

query I con1
SELECT i FROM range(3) t(i) LIMIT 1
----
0

query I
SELECT getvariable('initial_database') = current_database()
----
true
"""


@pytest.mark.parametrize("restart, kept", [
    ("restart", ["SET VARIABLE initial_database = current_database();", "SET threads=2;"]),
    ("statement ok\nDETACH db1\n\nstatement ok\nSET VARIABLE p = 'db1';\n\nstatement ok\nATTACH '__TEST_DIR__/f.db' AS db1",
     ["SET VARIABLE initial_database = current_database();", "SET threads=2;"]),
    ("reconnect", []),
])
def test_a_restart_keeps_the_settings_and_variables_the_session_set_before_it(conv, tmp_path, restart, kept):
    out = convert_text(conv, tmp_path, SESSION.replace("RESTART", restart))
    retry = next(i for i, o in enumerate(out.records) if o.header.startswith("statement ok retry"))
    assert [(o.connection, o.sql) for o in out.records[retry + 1:] if o.kind == "statement"] == [
        (None, conv.KEEP_ORDER), *((None, sql) for sql in kept), ("con1", conv.KEEP_ORDER)]
    duck = conv.reference_text(out.records, "duck")[0]
    assert duck.count("SET threads=2;") == duck.count("initial_database = current_database();") == 1


def test_duckdbs_default_catalog_and_schema_are_ours(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nATTACH ':memory:' AS db1\n\nstatement ok\nUSE db1\n\n"
                                       "statement ok\nCREATE TABLE memory.main.t(i INTEGER)\n\nstatement ok\n"
                                       "USE memory\n\nquery I\nSELECT * FROM memory.t, db1.main.u\n----\n")
    assert sql_of(conv, out)[1:] == ["USE db1", "CREATE TABLE ${__DATABASE__}.public.t(i INTEGER)",
                                     "USE ${__DATABASE__}", "SELECT * FROM ${__DATABASE__}.public.t, db1.public.u"]
    assert "control substitution on" in conv.render(out.records)[0]


@pytest.mark.parametrize("sql, named", [
    ("SELECT * FROM db1.t, other", "SELECT * FROM db1.public.t, other"),
    ("SELECT * FROM DB1.\"t\"", "SELECT * FROM DB1.public.\"t\""),
    ("SELECT db1.f(1) FROM db1.t WHERE db1.t.i = 1", "SELECT db1.public.f(1) FROM db1.public.t WHERE db1.public.t.i = 1"),
    ("SELECT nextval('db1.seq'), 'db1.seq'", "SELECT nextval('db1.public.seq'), 'db1.seq'"),
    ("SHOW TABLES FROM db1.main", "SHOW TABLES FROM db1.public"),
    ("SELECT * FROM db1.s.t JOIN db1.information_schema.tables ON true", None),
    ("DROP SCHEMA db1.s CASCADE", None),
    ("SELECT db1.t FROM other", None),
    ("SELECT db1.i FROM other AS db1", None),
    ("SELECT 'db1.t' -- db1.t", None),
])
def test_an_object_of_another_database_is_named_with_its_schema(conv, tmp_path, sql, named):
    out = convert_text(conv, tmp_path, "statement ok\nATTACH ':memory:' AS db1\n\nstatement ok\nCREATE SCHEMA db1.s\n\n"
                                       f"statement ok\nCREATE TABLE db1.t(i INTEGER)\n\nstatement ok\n{sql}\n")
    assert sql_of(conv, out) == ["CREATE DATABASE db1;", "CREATE SCHEMA db1.s", "CREATE TABLE db1.public.t(i INTEGER)",
                                 named or sql]
    assert sql_of(conv, out, duck=True)[-1] == sql


@pytest.mark.parametrize("options, schema", [("TYPE POSTGRES", "public"), ("TYPE POSTGRES, SCHEMA 'other'", "other")])
def test_a_table_of_an_attached_postgres_database_is_named_with_its_schema(conv, tmp_path, options, schema):
    out = convert_text(conv, tmp_path, f"statement ok\nATTACH 'dbname=x' AS s ({options})\n\n"
                                       "statement ok\nSELECT * FROM s.t, s.pg_catalog.pg_class\n")
    assert sql_of(conv, out)[1] == f"SELECT * FROM s.{schema}.t, s.pg_catalog.pg_class"


def test_use_of_a_schema_sets_the_search_path(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE SCHEMA s\n\nstatement ok\nUSE s;\n\nstatement ok\nUSE other\n")
    assert sql_of(conv, out) == ["CREATE SCHEMA s", "SET search_path = s;", "USE other"]


def test_a_name_in_duckdbs_temp_catalog_is_in_pg_temp(conv, tmp_path):
    out = convert_text(conv, tmp_path, "# a temporary table\nquery I\nSELECT 'temp.t', i FROM temp.main.t\n----\n1\n")
    assert conv.render(out.records)[0] == (
        "# a temporary table\nonlyif duckdb\nquery\nSELECT 'temp.t', i FROM temp.main.t\n----\n1\n\n"
        "skipif duckdb\nquery\nSELECT 'temp.t', i FROM pg_temp.t\n----\n1\n")
    assert conv.own_text(out.records).endswith(
        "\n\n# a temporary table\nquery\nSELECT 'temp.t', i FROM pg_temp.t\n----\n1\n")
    out = convert_text(conv, tmp_path, "statement ok\nCREATE SCHEMA temp\n\nstatement ok\nSELECT * FROM temp.t\n")
    assert sql_of(conv, out)[1] == "SELECT * FROM temp.t"


def test_each_connection_attaches_and_makes_its_secrets_itself(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE SECRET x (TYPE S3)\n\n"
                                       "statement ok\nATTACH 'dbname=x' AS s (TYPE POSTGRES)\n\n"
                                       "statement ok con1\nBEGIN\n\nstatement ok con1\nCOMMIT\n\n"
                                       "statement ok\nDETACH s\n\nstatement ok con2\nSELECT 1\n\n"
                                       "concurrentloop i 0 2\n\nstatement ok\nSELECT 2\n\nendloop\n")
    secret, attach = "CREATE SECRET x (TYPE S3)", "ATTACH 'dbname=x' AS s (TYPE POSTGRES)"
    assert [(o.connection, o.sql) for o in out.records if o.kind == "statement"] == [
        (None, secret), (None, attach), ("con1", secret), ("con1", attach), ("con1", "BEGIN"), ("con1", "COMMIT"),
        (None, "DETACH s"), ("con2", secret), ("con2", "SELECT 1"), (None, secret), (None, "SELECT 2")]
    assert conv.render(out.records)[0].count("skipif duckdb\n") == 4
    assert "skipif duckdb" not in conv.own_text(out.records)


@pytest.mark.parametrize("sql, parts", [
    ("BEGIN; DELETE FROM t WHERE s = ';';\nSELECT 1", ["BEGIN;", "DELETE FROM t WHERE s = ';';", "SELECT 1"]),
    ("SELECT 'a'';b', \"c;d\"; SELECT E'e\\';f'", ["SELECT 'a'';b', \"c;d\";", "SELECT E'e\\';f'"]),
    ("SELECT $$a;b$$; SELECT $x$c;d$x$;", ["SELECT $$a;b$$;", "SELECT $x$c;d$x$;"]),
    ("SELECT 1; -- a; b\n/* c; d */", ["SELECT 1;"]),
    ("CREATE TABLE été(ü INT); SELECT ü FROM été", ["CREATE TABLE été(ü INT);", "SELECT ü FROM été"]),
    ("CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN true THEN 1 END; END; SELECT f()",
     ["CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN true THEN 1 END; END;",
      "SELECT f()"]),
])
def test_a_records_sql_splits_into_its_statements(conv, sql, parts):
    assert conv.split_statements(sql) == parts


def test_a_record_of_several_statements_is_one_record_each(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE TABLE t(i INTEGER)\n\n"
                                       "query I\nINSERT INTO t VALUES (1); SELECT count(*) FROM t;\n----\n1\n")
    assert [(o.header, o.sql, o.results) for o in out.records if o.kind in conv.RUNNABLE] == [
        ("statement ok", "CREATE TABLE t(i INTEGER)", None), ("statement ok", "INSERT INTO t VALUES (1);", None),
        ("query", "SELECT count(*) FROM t;", ["1"])]


def test_a_prepared_statement_named_like_the_drivers_is_renamed(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE TABLE s1(i INTEGER)\n\n"
                                       "statement ok\nPREPARE s1 AS SELECT * FROM s1\n\n"
                                       "query I\nEXECUTE S1\n----\n\nstatement ok\nDEALLOCATE PREPARE s1\n\n"
                                       "statement ok\nPREPARE s1x AS SELECT 1\n")
    assert sql_of(conv, out) == ["CREATE TABLE s1(i INTEGER)", "PREPARE ps1 AS SELECT * FROM s1", "EXECUTE pS1",
                                 "DEALLOCATE PREPARE ps1", "PREPARE s1x AS SELECT 1"]


def test_a_dollar_quoted_body_is_not_substituted(conv, tmp_path):
    out = convert_text(conv, tmp_path, "query I\nSELECT count(*) FROM read_csv('{DATA_DIR}/a.csv')\n----\n1\n\n"
                                       "query I\nSELECT $${'a'=1}$$\n----\n{'a'=1}\n")
    text = conv.render(out.records)[0]
    assert "control substitution off\n\nquery\nSELECT $${'a'=1}$$\n" in text
    assert conv.need_substitution("SELECT $${'a'=1}$$") is False and conv.need_substitution("SELECT ${i}") is True


@pytest.mark.parametrize("rel, dropped", [
    ("storage/compression/rle.test", None),
    ("storage/wal/replay.test", None),
    ("index/art/scan.test", None),
    ("transactions/conflict.test", None),
    ("parallelism/interquery/concurrent.test", None),
    ("copy_database/copy.test", None),
    ("vacuum/vacuum.test", None),
    ("attach/attach.test", None),
    ("storage_version/version.test", "DuckDB's storage versions, the format of its database files"),
    ("extensions/load.test", "DuckDB's extension loading: serened links its extensions"),
    ("storage/wal/wal_autocheckpoint_entries.test", "feature removed in #2983: DuckDB database files"),
    ("storage/row_group_fetch_bulk.test",
     "feature removed in #2983: DuckDB tables (storage settings, metadata, WAL, ART, ...)"),
    ("connect/connect_syntax.test", "feature removed in #2983: DuckDB in-memory databases"),
    ("table_function/duckdb_extensions.test", "feature removed in #2983: extension framework"),
])
def test_duckdbs_storage_index_and_transactions_run_on_ours(conv, tmp_path, rel, dropped):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE TABLE t(i INTEGER)\n\nquery I\nSELECT count(*) FROM t\n"
                                       "----\n0\n", rel)
    assert out.drop == dropped


def test_a_test_of_the_fork_s_own_speed_runs_on_serened_only(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nSET max_execution_time=10000;\n\nquery I\nSELECT 1\n----\n1\n",
                       "window/test_window_filtered_count.test_slow")
    assert out.rule == "sdb" and not out.drop


@pytest.mark.parametrize("sql, what", [
    ("LOAD httpfs", "`LOAD`"),
    ("INSTALL httpfs", "`INSTALL`"),
    ("FORCE  INSTALL httpfs", "`FORCE INSTALL`"),
    ("UPDATE EXTENSIONS", "`UPDATE EXTENSIONS`"),
    ("EXPLAIN ( t , s , t ) LOAD XMLCONCAT", "`LOAD`"),
    ("SET autoload_known_extensions=false", "`autoload_known_extensions`"),
    ("RESET extension_directory", "`extension_directory`"),
    ("pragma extension_versions;", "`extension_versions`"),
    ("SELECT * FROM duckdb_extensions();", "`duckdb_extensions`"),
])
def test_the_extension_framework_s_statements_run_on_duckdb_only(conv, tmp_path, sql, what):
    out = convert_text(conv, tmp_path, f"statement ok\n{sql}\n\nquery I\nSELECT 1\n----\n1\n")
    statement = next(o for o in out.records if o.kind == "statement")
    assert statement.sql == sql and statement.conditions == ["onlyif duckdb"]
    assert (1, f"{what}: feature removed in #2983: extension framework, DuckDB alone runs it") in out.changes
    query = next(o for o in out.records if o.kind == "query")
    assert query.conditions == []


@pytest.mark.parametrize("sql, what", [
    ("SET debug_verify_blocks=true", "`debug_verify_blocks`"),
    ("RESET index_scan_percentage", "`index_scan_percentage`"),
    ("SELECT * FROM pragma_metadata_info()", "`pragma_metadata_info`"),
    ("SELECT count(*) FROM duckdb_dependencies", "`duckdb_dependencies`"),
    ("SELECT index_key(i) FROM t", "`index_key`"),
])
def test_the_removed_duckdb_tables_run_on_duckdb_only(conv, tmp_path, sql, what):
    out = convert_text(conv, tmp_path, f"statement ok\n{sql}\n\nquery I\nSELECT 1\n----\n1\n")
    statement = next(o for o in out.records if o.kind == "statement")
    assert statement.conditions == ["onlyif duckdb"]
    assert (1, f"{what}: feature removed in #2983: DuckDB tables (storage settings, metadata, WAL, ART, ...), DuckDB "
               f"alone runs it") in out.changes


def test_a_record_whose_subject_went_with_duckdb_tables_runs_on_duckdb_only(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nSET memory_limit = '100MB';\n\nstatement error\nCALL dbgen(sf=1);\n"
                                       "----\nIO Error: Failed to create directory\n", rel="tpch/dbgen_error.test_slow")
    assert [o.conditions for o in out.records if o.kind == "statement"] == [[], ["onlyif duckdb"]]
    assert (4, "`CALL dbgen(sf=1)` spills DuckDB's tables to `temp_directory`: feature removed in #2983: DuckDB tables "
               "(storage settings, metadata, WAL, ART, ...), DuckDB alone runs it") in out.changes


def test_a_column_named_like_a_removed_function_stays(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE TABLE t(index_key INTEGER, seq_scan INTEGER)\n")
    assert all(o.conditions == [] for o in out.records if o.kind == "statement")


def test_a_query_of_the_extension_framework_runs_on_duckdb_only(conv, tmp_path):
    out = convert_text(conv, tmp_path, "query I\nSELECT count(*) FROM duckdb_extensions() WHERE loaded\n----\n0\n")
    assert [o.conditions for o in out.records if o.kind == "query"] == [["onlyif duckdb"]]


@pytest.mark.parametrize("text, keeps", [
    ("query I\nSELECT i FROM read_csv('{DATA_DIR}/csv/a.csv') LIMIT 1\n----\n1\n", True),
    ("query I\nSELECT * FROM 'data/parquet/a.parquet' OFFSET 3\n----\n1\n", True),
    ("statement ok\nCREATE TABLE t AS SELECT 1 i\n\nstatement ok\nCOPY (SELECT * FROM t LIMIT 10) TO '__TEST_DIR__/t.parquet'\n", True),
    ("statement ok\nCOPY (SELECT 1 a UNION ALL SELECT 2) TO '__TEST_DIR__/u.csv'\n\n"
     "query I\nSELECT columns FROM sniff_csv('__TEST_DIR__/u.csv')\n----\nx\n", True),
    ("statement ok\nCOPY (SELECT 1 a UNION ALL SELECT 2) TO '__TEST_DIR__/u.csv'\n\n"
     "query I\nSELECT * FROM read_csv('__TEST_DIR__/u.csv')\n----\n1\n2\n", True),
    ("statement ok\nCREATE TABLE s AS WITH w AS (COPY (SELECT i FROM range(5000) t(i)) TO '__TEST_DIR__/s.arrow' "
     "(FORMAT ARROW, RETURN_STATS)) SELECT * FROM w\n", True),
    ("query I\nSELECT i FROM read_csv('{DATA_DIR}/csv/a.csv') ORDER BY i LIMIT 1\n----\n1\n", False),
    ("statement ok\nCREATE TABLE t AS SELECT 1 i\n\nquery I\nSELECT i FROM t LIMIT 1\n----\n1\n", True),
    ("statement ok\nCREATE TABLE t AS SELECT 1 i\n\nquery I\nSELECT i FROM t ORDER BY i LIMIT 1\n----\n1\n", False),
    ("statement ok\nCREATE TABLE t AS SELECT 1 i\n\nquery I\nSELECT i FROM t\n----\n1\n", False),
    ("query I\nWITH RECURSIVE r(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM r WHERE i < 3) "
     "SELECT * FROM (SELECT i FROM r LIMIT 1)\n----\n0\n", True),
    ("query I\nWITH r(i) AS (SELECT 0) SELECT * FROM r ORDER BY i LIMIT 1\n----\n0\n", False),
])
def test_a_file_whose_results_follow_a_file_s_row_order_keeps_insertion_order(conv, tmp_path, text, keeps):
    out = convert_text(conv, tmp_path, text)
    sets = [o for o in out.records if o.sql == "SET SESSION preserve_insertion_order = true;"]
    assert bool(sets) == keeps
    assert all(o.conditions == ["skipif postgres"] and o.kind == "statement" for o in sets)
    if keeps:
        assert out.records[0] is sets[0]


@pytest.mark.parametrize("head, top", [
    ("# description: Limits\n\n# the first rows\n", ["# description: Limits", ""]),
    ("# the first rows\n", []),
])
def test_the_inserted_setting_leaves_the_first_record_its_own_comment(conv, tmp_path, head, top):
    out = convert_text(conv, tmp_path, f"{head}query I\nSELECT i FROM range(10) t(i) LIMIT 1\n----\n0\n")
    keep, first = out.records[0], out.records[1]
    assert keep.sql == "SET SESSION preserve_insertion_order = true;"
    assert keep.comments == top
    assert first.comments == ["# the first rows"]
    assert conv.sections(out.records)[0][:2] == [0, 1]


@pytest.mark.parametrize("text", ["# name: test/sql/x/t.test\n# group: [x]\n\n",
                                  "require parquet\n\nrequire json\n"])
def test_a_file_that_checks_nothing_is_dropped(conv, tmp_path, text):
    assert convert_text(conv, tmp_path, text).drop == "holds no test"


def test_a_file_of_nothing_but_test_settings_tests_them(conv, tmp_path):
    out = convert_text(conv, tmp_path, "loop i 0 2\n\nstatement ok\nPRAGMA verify_parallelism\n\nstatement ok\n"
                                       "PRAGMA disable_verify_parallelism\n\nendloop\n")
    assert not out.drop
    assert [o.sql for o in out.records if o.kind == "statement"] == ["PRAGMA verify_parallelism",
                                                                     "PRAGMA disable_verify_parallelism"]


@pytest.mark.parametrize("sql", ["SET threads=1", "SET threads TO 4", "SET worker_threads=2", "RESET threads"])
def test_a_thread_count_the_test_sets_is_kept_and_a_verification_mode_dropped(conv, tmp_path, sql):
    out = convert_text(conv, tmp_path, f"statement ok\n{sql}\n\nstatement ok\nPRAGMA verify_parallelism\n\n"
                                       "query I\nSELECT 1\n----\n1\n")
    assert [o.sql for o in out.records if o.kind == "statement"] == [sql]
    assert not out.isolated


@pytest.mark.parametrize("sql,converted", [
    ("SET debug_force_external=true", "SET sdb_faults = 'force_external'"),
    ("PRAGMA debug_force_external='true';", "SET sdb_faults = 'force_external';"),
    ("SET debug_force_external TO false", "SET sdb_faults = '-force_external'"),
    ("RESET debug_force_external;", "SET sdb_faults = '-force_external';"),
    ("SET debug_force_commit_failure=true;", "SET sdb_faults = 'catalog_append_fails';"),
    ("SET debug_force_commit_failure=false;", "SET sdb_faults = '-catalog_append_fails';"),
])
def test_a_forced_spill_or_failure_arms_the_fault_point_on_a_server_of_its_own(conv, tmp_path, sql, converted):
    out = convert_text(conv, tmp_path, f"statement ok\n{sql}\n\nquery I\nSELECT 1\n----\n1\n")
    assert [o.sql for o in out.records if o.kind == "statement"] == [converted]
    assert out.isolated


def test_a_forced_commit_failure_has_the_text_of_the_fault_point(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nCREATE TABLE t(i INTEGER)\n\n"
                                       "statement error\nCOMMIT\n----\nForced commit failure\n\n"
                                       "statement error\nCOMMIT\n----\n<REGEX>:.*Forced commit failure.*\n")
    texts = [o.header + "\n".join(o.results or []) for o in out.records if o.kind == "statement"]
    assert texts[1] == "statement error could not append the transaction"
    assert texts[2] == "statement error<REGEX>:.*could not append the transaction.*"


@pytest.mark.parametrize("sql,converted", [
    ("PRAGMA explain_output = OPTIMIZED_ONLY;", "SET explain_output = OPTIMIZED_ONLY;"),
    ("pragma threads=1", "SET threads=1"),
    ("PRAGMA enable_profiling", "PRAGMA enable_profiling"),
    ("PRAGMA json_execute_serialized_sql(json_serialize_sql('SELECT 1 = 1'))",
     "PRAGMA json_execute_serialized_sql(json_serialize_sql('SELECT 1 = 1'))"),
])
def test_a_pragma_that_assigns_a_setting_becomes_set(conv, tmp_path, sql, converted):
    out = convert_text(conv, tmp_path, f"statement ok\n{sql}\n\nquery I\nSELECT 1\n----\n1\n")
    assert [o.sql for o in out.records if o.kind == "statement"] == [converted]


def test_an_echoed_input_in_a_long_error_is_cut_to_its_ends(conv):
    long = "db error: ERROR: malformed array literal: \"" + "[{\"a\":" * 300 + "\""
    text = (f"# x\nstatement error\nSELECT 1\n----\n{long}\nDETAIL: \"[\" must introduce dimensions.\n\n"
            f"query I\nSELECT 1\n----\n{long}\n")
    assert conv.shorten_errors(text) == (
        f"# x\nstatement error\nSELECT 1\n----\n{long[:200]}<slt:ignore>{long[-50:]}\n"
        f"DETAIL: \"[\" must introduce dimensions.\n\nquery I\nSELECT 1\n----\n{long}\n")


@pytest.mark.parametrize("expected, printed, tolerated", [
    ("-10.686287021193193", "-10.686287021193195", True),
    ("0.1\t2.0000000000000004", "0.1\t2.0", True),
    ("400000", "399999.9999999977", True),
    ("3.141593", "3.141592653589793", False),
    ("-2147483648", "-2.1474836e+09", False),
    ("1.0", "1", False),
    ("10", "11", False),
    ("inf", "Infinity", False),
    ("0.5\ttrue", "0.5000000000000001\tt", False),
])
def test_a_query_whose_value_differs_from_duckdbs_by_float_noise_compares_as_duckdb_does(
        conv, expected, printed, tolerated):
    record = "statement ok\nSELECT 1\n\nquery {}\nSELECT gamma(-0.1)\n----\n{}\n\nquery I\nSELECT 2\n----\n2\n"
    out = record.format("RI", printed)
    wrapped = out.replace("query RI", "control comparemode duckdb\n\nquery RI").replace(
        f"{printed}\n\n", f"{printed}\n\ncontrol comparemode exact\n\n")
    assert conv.tolerate_float_noise(record.format("RI", expected), out) == (wrapped if tolerated else out)


def test_neighbouring_queries_with_float_noise_share_one_tolerant_region(conv):
    record = "query R\nSELECT lgamma(3)\n----\n{}\n\nquery R\nSELECT lgamma(10)\n----\n{}\n"
    out = record.format("0.6931471805599453", "12.80182748008147")
    assert conv.tolerate_float_noise(record.format("0.693147180559945", "12.801827480081467"), out) == \
        f"control comparemode duckdb\n\n{out}\ncontrol comparemode exact\n"


def test_a_reference_keeps_no_path_of_the_machine_that_printed_it(conv, tmp_path, monkeypatch):
    monkeypatch.setattr(conv.Path, "home", lambda: Path("/home/someone"))
    monkeypatch.setattr(conv.tempfile, "gettempdir", lambda: "/scratch/tmp")
    (tmp_path / "meta.json").write_text(json.dumps({"duckdb": "/src/duckdb"}))
    work = str(tmp_path.resolve())
    text = ("statement error\nSELECT * FROM read_csv(['x'])\n----\nBinder Error: list\n\n"
            "LINE 1: SELECT * FROM read_csv(['/home/someone/w/core/resources/duckdb...\n"
            "                      ^^^^^^^^\n\n\n"
            "statement error\nSELECT * FROM t\n----\nCatalog Error: no t\n\nLINE 1: SELECT * FROM t\n"
            "                      ^\n\n\n"
            f"statement error\nSELECT 1\n----\nIO Error: Cannot open file \"{work}/x.csv\": gone\n\n\n"
            "statement error\nLOAD postgres\n----\nIO Error: Extension \"/home/someone/ext/postgres.ext\" not found.\n\n\n"
            "statement error\nSELECT 3\n----\nIO Error: Cannot read \"/scratch/tmp/.tmpAb/x.avro\"\n\n\n"
            "statement error\nSELECT 2\n----\nINTERNAL Error: boom\n\nStack Trace:\n\n"
            "/home/someone/lib/libduckdb.so(f) [0x1]\n/lib/libc.so.6(+0x9c874) [0x2]\n\nThis error signals a bug\n")
    assert conv.finalize_reference(text, text, tmp_path) == (
        "statement error\nSELECT * FROM read_csv(['x'])\n----\nBinder Error: list\n\n<slt:ignore>\n\n\n"
        "statement error\nSELECT * FROM t\n----\nCatalog Error: no t\n\nLINE 1: SELECT * FROM t\n"
        "                      ^\n\n\n"
        "statement error\nSELECT 1\n----\nIO Error: Cannot open file \"<slt:ignore>\": gone\n\n\n"
        "statement error\nLOAD postgres\n----\nIO Error: Extension \"<slt:ignore>\" not found.\n\n\n"
        "statement error\nSELECT 3\n----\nIO Error: Cannot read \"<slt:ignore>\"\n\n\n"
        "statement error\nSELECT 2\n----\nINTERNAL Error: boom\n\nStack Trace:\n\n<slt:ignore>\n\n"
        "This error signals a bug\n")


@pytest.mark.parametrize("text, cut", [
    ("<slt:ignore>home/someone/inter<slt:ignore>", "<slt:ignore>"),
    ("ne/interim/tmp/data/x.avro\t1000", "<slt:ignore>data/x.avro\t1000"),
    ("{/,home,someone,interim,tmp,data,x.csv}", "{<slt:ignore>data,x.csv}"),
    ("read 'someone/interim' twice", "read '<slt:ignore>' twice"),
    ("home/test\tcore/resources/duckdb\tinterim/x", "home/test\tcore/resources/duckdb\tinterim/x"),
])
def test_a_reference_keeps_no_piece_of_the_machine_s_paths_either(conv, text, cut):
    assert conv.cut_machine_paths(text, ["/home/someone/interim/tmp", "/home/someone"]) == cut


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


@pytest.mark.parametrize("statement", ["${kind} ${name}='nulls_first'", "{kind} {name}='nulls_first'"])
def test_a_server_wide_setting_named_by_a_loop_runs_on_a_server_of_its_own(conv, tmp_path, statement):
    out = convert_text(conv, tmp_path, "foreach kind PRAGMA SET\n\nforeach name explain_output default_null_order\n\n"
                                       f"statement ok\n{statement}\n\nendloop\n\nendloop\n")
    assert out.isolated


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


@pytest.mark.parametrize("sql, isolation", [
    ("ATTACH 'dbname=x' AS pg (TYPE POSTGRES)", None),
    ("ATTACH '' AS lake (TYPE ICEBERG, URI 'http://x')", None),
    ("CREATE SECRET s (TYPE S3, KEY_ID 'k', SECRET 's')", None),
    ("CREATE OR REPLACE PERSISTENT SECRET (TYPE S3)", "creates a persistent secret"),
    ("CALL enable_logging('QueryLog')", "changes the logging"),
    ("CALL disable_logging()", "changes the logging"),
    ("CALL truncate_duckdb_logs()", "changes the logging"),
    ("CREATE TABLE ids AS SELECT table_oid FROM duckdb_tables() WHERE table_name = 't'",
     "lists every database's catalog"),
    ("SELECT count(*) FROM sdb_constraints()", "lists every database's catalog"),
    ("CREATE TABLE v AS SELECT view_name FROM duckdb_views", "lists every database's catalog"),
    ("CREATE TABLE n AS SELECT * FROM duckdb_approx_database_count()", "lists every database's catalog"),
    ("CREATE TABLE duckdb_views_copy (i INTEGER)", None),
    ("SELECT suggestion FROM sql_auto_complete('SELECT * FROM t')", "lists every database's catalog"),
    ("SELECT table_name FROM information_schema.tables WHERE table_name = 't'", None),
    ("SELECT name FROM duckdb_settings()", None),
    ("SELECT 1", None),
])
def test_a_file_that_uses_what_the_whole_server_shares_runs_on_a_server_of_its_own(conv, tmp_path, sql, isolation):
    out = convert_text(conv, tmp_path, f"statement ok\n{sql}\n\nquery I\nSELECT 1\n----\n1\n")
    assert out.isolated == bool(isolation)
    assert (out.isolation or "").startswith(isolation or "")


LISTING = """statement ok
CREATE TABLE t(i INTEGER)

# portable
query I
SELECT count(*) FROM t
----
0

# lists the catalog
query I
SELECT count(*) FROM duckdb_tables() WHERE table_name = 't'
----
1

# portable again
query I
SELECT 2
----
2
"""


def test_a_section_that_lists_every_databases_catalog_runs_on_a_server_of_its_own(conv, tmp_path):
    out = convert_text(conv, tmp_path, LISTING)
    assert not out.isolated
    listing = {i for i, o in enumerate(out.records) if "listing" in o.tags}
    assert [out.records[i].sql for i in listing] == ["SELECT count(*) FROM sdb_tables() WHERE table_name = 't'"]
    pg = {i: ("same", None) for i in range(len(out.records))}
    split = conv.plan_split(out.records, ["pg", "duck"], {"pg": ({"complete": True}, pg)}, set(), listing)
    assert split == {"pg": [0, 1, 3], "recovery": [0, 2]}
    persistent = convert_text(conv, tmp_path, "load __TEST_DIR__/p.db\n\n" + LISTING +
                              "\nrestart\n\nquery I\nSELECT count(*) FROM t\n----\n0\n", rel="x/persistent.test")
    assert persistent.persistent and not any("listing" in o.tags for o in persistent.records)


@pytest.mark.parametrize("sql, listed", [
    ("SELECT * FROM pg_database", True),
    ("SELECT * FROM pg_catalog.pg_tablespace", True),
    ("SELECT rolname FROM pg_roles", True),
    ("SELECT pg_database_size(current_database())", False),
])
def test_what_the_whole_cluster_shares_is_listed_on_a_server_of_its_own(conv, tmp_path, sql, listed):
    out = convert_text(conv, tmp_path, f"query I\n{sql}\n----\n1\n")
    assert any("listing" in o.tags for o in out.records) == listed


def test_a_secret_expected_to_fail_keeps_the_shared_server(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement error\nCREATE PERSISTENT SECRET s (TYPE NOPE)\n----\nunknown\n\n"
                                       "query I\nSELECT 1\n----\n1\n")
    assert not out.isolated


@pytest.fixture
def source(conv):
    def use(name):
        conv.use_source(name)
        return conv
    yield use
    conv.use_source("duckdb")
    conv.DEST = {"pg": "any/pg/duckdb", "duck": "any/duck", "sdb": "sdb/duck", "recovery": "recovery/duckdb"}


def test_a_file_todays_ci_skipped_is_dropped_with_its_reason(source, tmp_path, monkeypatch):
    conv = source("duckdb_httpfs")
    skips = tmp_path / "skips.json"
    skips.write_text(json.dumps({"duckdb_httpfs": [{"reason": "Flaky by construction. It reads a live bucket",
                                                    "paths": ["test/sql/x/t.test"]}]}))
    monkeypatch.setattr(conv, "CI_SKIPS", skips)
    conv.ci_skips.cache_clear()
    try:
        assert convert_text(conv, tmp_path, "query I\nSELECT 1\n----\n1\n").drop == \
            "never ran in CI, which skipped it: Flaky by construction"
        assert convert_text(conv, tmp_path, "query I\nSELECT 1\n----\n1\n", rel="x/u.test").drop is None
    finally:
        conv.ci_skips.cache_clear()


def test_a_require_env_today_s_ci_never_met_drops_the_file(source, tmp_path):
    conv = source("duckdb_httpfs")
    out = convert_text(conv, tmp_path, "require-env HUGGING_FACE_TOKEN\n\nquery I\nSELECT 1\n----\n1\n")
    assert out.drop == "never ran in CI: `require-env HUGGING_FACE_TOKEN`, and today's CI sets no HUGGING_FACE_TOKEN"
    out = convert_text(conv, tmp_path, "require-env S3_TEST_SERVER_AVAILABLE 2\n\nquery I\nSELECT 1\n----\n1\n")
    assert out.drop.endswith("today's CI sets S3_TEST_SERVER_AVAILABLE to 1")


def test_an_extension_test_reads_duckdb_s_data_where_the_extension_lacks_it(source, tmp_path, monkeypatch):
    conv = source("duckdb_httpfs")
    core = tmp_path / "core"
    for path in (core / "data" / "core.csv", tmp_path / "data" / "own.csv"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("a\n1\n")
    monkeypatch.setattr(conv, "CORE_DATA", core)
    out = convert_text(conv, tmp_path, "statement ok\nSELECT * FROM 'data/core.csv', 'data/own.csv'\n")
    assert sql_of(conv, out) == ["SELECT * FROM '${TEST_RESOURCES}/duckdb/data/core.csv', "
                                 "'${TEST_RESOURCES}/duckdb_httpfs/data/own.csv'"]


def test_a_require_env_of_an_s3_test_takes_the_minio_service(source, tmp_path):
    conv = source("duckdb_httpfs")
    out = convert_text(conv, tmp_path, "require-env S3_TEST_SERVER_AVAILABLE 1\n\nrequire-env DUCKDB_S3_ENDPOINT\n\n"
                                       "statement ok\nset s3_endpoint='{DUCKDB_S3_ENDPOINT}'\n\n"
                                       "query I\nSELECT count(*) FROM 's3://test-bucket/a/b.csv'\n----\n1\n")
    assert out.services == ["s3"] and not out.missing and not out.drop
    sql = sql_of(conv, out)
    assert sql[:2] == ["SET s3_endpoint = '${MINIO_HOST}:${MINIO_PORT}';", "SET s3_use_ssl = false;"]
    assert sql[-2:] == ["set s3_endpoint='${MINIO_HOST}:${MINIO_PORT}'",
                        "SELECT count(*) FROM 's3://test-bucket/${__DATABASE__}/a/b.csv'"]


def test_a_postgres_test_reads_its_own_copy_of_the_fixture_database(source, tmp_path):
    conv = source("duckdb_postgres")
    out = convert_text(conv, tmp_path, "require-env POSTGRES_TEST_DATABASE_AVAILABLE\n\n"
                                       "statement ok\nATTACH 'dbname=postgresscanner port=5432' AS s (TYPE POSTGRES)\n\n"
                                       "query I\nSELECT 1\n----\n1\n")
    assert out.services == ["postgres"] and not out.isolated
    sql = sql_of(conv, out)
    assert "TEMPLATE postgresscanner" in sql[1]
    assert sql[3] == ("ATTACH 'host=${PGHOST} port=${PGPORT} user=${PGUSER} dbname=${__DATABASE__}' AS s "
                      "(TYPE POSTGRES)")


def test_a_postgres_test_attaching_the_fixture_database_without_require_env_takes_the_service(source, tmp_path):
    conv = source("duckdb_postgres")
    out = convert_text(conv, tmp_path, "statement ok\nATTACH 'dbname=postgresscanner' AS s (TYPE POSTGRES)\n\n"
                                       "query I\nSELECT 1\n----\n1\n")
    assert out.services == ["postgres"] and not out.isolated
    assert sql_of(conv, out)[3] == ("ATTACH 'host=${PGHOST} port=${PGPORT} user=${PGUSER} dbname=${__DATABASE__}' "
                                    "AS s (TYPE POSTGRES)")


@pytest.mark.parametrize("sql, expected", [
    ("SELECT * FROM iceberg_metadata(my_datalake.\"default\".t)",
     "SELECT * FROM iceberg_metadata('my_datalake.default.t')"),
    ("FROM t JOIN ICEBERG_SNAPSHOTS(cat.s.t, version=v1) s ON true",
     "FROM t JOIN ICEBERG_SNAPSHOTS('cat.s.t', version='v1') s ON true"),
    ("SELECT * FROM glob(\"azure://c/*.*\")", "SELECT * FROM glob('azure://c/*.*')"),
    ("CALL enable_logging(level=debug, storage='memory')", "CALL enable_logging(level='debug', storage='memory')"),
    ("FROM iceberg_scan('x', allow_moved_paths=true)", "FROM iceberg_scan('x', allow_moved_paths=true)"),
    ("SELECT 'a' GLOB (b) FROM t", "SELECT 'a' GLOB (b) FROM t"),
    ("SELECT * FROM postgres_query(s, 'SELECT 1')", "SELECT * FROM postgres_query('s', 'SELECT 1')"),
    ("USE memory.main", "USE ${__DATABASE__}.public"),
    ("SELECT * FROM iceberg_metadata(memory.main.t1)", "SELECT * FROM iceberg_metadata('${__DATABASE__}.public.t1')"),
])
def test_an_unbound_identifier_as_a_table_function_argument_is_its_name_as_a_string(conv, tmp_path, sql, expected):
    out = convert_text(conv, tmp_path, f"statement ok\n{sql}\n")
    assert sql_of(conv, out) == [expected]


def test_a_default_schema_of_an_iceberg_attach_is_the_file_s_own_namespace(conv):
    sql = "ATTACH '' AS my_datalake (TYPE ICEBERG, DEFAULT_SCHEMA '{}')"
    assert conv.rename_namespaces(sql.format("bronze"), {"bronze"}) == sql.format("bronze_${__DATABASE__}")
    assert conv.rename_namespaces(sql.format("missing"), {"bronze"}) == sql.format("missing")


def test_an_iceberg_catalog_test_opens_with_the_fixture_s_on_init_and_namespaces_of_its_own(source, tmp_path):
    conv = source("duckdb_iceberg")
    init = ("CREATE SECRET (TYPE S3,KEY_ID 'admin',SECRET 'password',ENDPOINT '127.0.0.1:9000'); "
            "ATTACH '' AS my_datalake (TYPE ICEBERG,CLIENT_ID 'admin',CLIENT_SECRET 'password',"
            "URI 'http://127.0.0.1:8181'); Create schema if not exists my_datalake.default;")
    config = tmp_path / "test" / "configs" / "fixture.json"
    config.parent.mkdir(parents=True)
    config.write_text(json.dumps({"on_init": init, "test_env": [
        {"env_name": "CATALOG_TEST_CONFIG_SETUP", "env_value": "fixture"}]}))
    conv.iceberg_fixture.cache_clear()
    out = convert_text(conv, tmp_path, "require-env CATALOG_TEST_CONFIG_SETUP\n\n"
                                       "statement ok\nCREATE TABLE my_datalake.myschema.t AS SELECT 1\n\n"
                                       "query I\nSELECT count(*) FROM my_datalake.myschema.t, my_datalake.t2\n----\n1\n",
                       rel="local/catalog_test_config_setup/t.test")
    assert out.services == ["iceberg"] and not out.isolated
    assert sql_of(conv, out) == [
        "CREATE SECRET (TYPE S3,KEY_ID '${MINIO_ACCESS_KEY}',SECRET '${MINIO_SECRET_KEY}',"
        "ENDPOINT '${MINIO_HOST}:${MINIO_PORT}');",
        "ATTACH '' AS my_datalake (TYPE ICEBERG,CLIENT_ID 'admin',CLIENT_SECRET 'password',URI '${ICEBERG_REST_URL}');",
        "Create schema if not exists my_datalake.default_${__DATABASE__};",
        "CREATE TABLE my_datalake.myschema_${__DATABASE__}.t AS SELECT 1",
        "SELECT count(*) FROM my_datalake.myschema_${__DATABASE__}.t, my_datalake.t2"]


@pytest.mark.parametrize("rel, entry, name", [
    ("s3/a.test", {"services": ["s3"]}, "s3/a_s3.test_slow"),
    ("s3/a.test_slow", {"services": ["s3"]}, "s3/a_slow_s3.test_slow"),
    ("x/connection_caching_s3.test", {}, "x/s3_connection_caching.test"),
    ("x/plain.test", {}, "x/plain.test"),
])
def test_a_file_s_service_names_its_placed_file(conv, rel, entry, name):
    assert conv.dest_rel(rel, entry, {"s3/a.test", "s3/a.test_slow"}) == name


def test_a_require_with_a_stray_semicolon_names_the_extension(conv, tmp_path):
    out = convert_text(conv, tmp_path, "require json;\n\nquery I\nSELECT 1\n----\n1\n")
    assert not out.drop and "`require json;`: the `;` is a typo, which made DuckDB skip the file" in \
        [m for _, m in out.changes]


def test_a_reference_runs_where_test_py_runs_the_placed_file(conv, tmp_path):
    log = tmp_path / "log"
    conv.run_one([sys.executable, "-c", "import os; print(os.getcwd())"], None, log, 30)
    assert log.read_text().strip() == str(conv.ROOT / conv.SQLLOGIC)


def test_a_reference_run_reads_the_data_of_the_checkout_the_work_dir_names_now(conv, tmp_path):
    work, old, new = tmp_path / "work", tmp_path / "old", tmp_path / "new"
    new.mkdir()
    (work / "resources").mkdir(parents=True)
    (work / "resources" / conv.SOURCE).symlink_to(old)
    (work / "meta.json").write_text(json.dumps({"duckdb": str(new)}))
    env = conv.runner_env(None, work)
    assert env["TEST_RESOURCES"] == str(work / "resources")
    assert (work / "resources" / conv.SOURCE).readlink() == new


def test_an_attach_typed_by_a_variable_set_to_duckdb_becomes_our_database(conv, tmp_path):
    out = convert_text(conv, tmp_path, "statement ok\nSET VARIABLE db_type='DUCKDB'\n\nstatement ok\n"
                                       "ATTACH ':memory:' AS db1 (TYPE getvariable('db_type'))\n\nstatement ok\n"
                                       "SET VARIABLE db_type='UNKNOWN_TYPE'\n\nstatement error\n"
                                       "ATTACH ':memory:' AS db2 (TYPE getvariable('db_type'))\n----\nunknown_type\n")
    assert sql_of(conv, out) == ["SET VARIABLE db_type='DUCKDB'", "CREATE DATABASE db1;",
                                 "SET VARIABLE db_type='UNKNOWN_TYPE'",
                                 "ATTACH ':memory:' AS db2 (TYPE getvariable('db_type'))"]
    assert out.isolated


def test_an_in_memory_attach_duckdb_skips_becomes_our_database_too(conv, tmp_path):
    out = convert_text(conv, tmp_path, "query I\nSELECT 1\n----\n1\n\nmode skip\n\nstatement ok\n"
                                       "ATTACH ':memory:' AS db1\n\nstatement ok\nCOPY FROM DATABASE memory TO db1\n\n"
                                       "mode unskip\n")
    skipped = next(o for o in out.records if o.kind == "skip")
    assert "CREATE DATABASE db1;" in skipped.sql and ":memory:" not in skipped.sql
    assert out.isolated


RELAX_IN = """statement ok
CREATE TABLE t(i INTEGER PRIMARY KEY)

statement error
INSERT INTO t VALUES (NULL)
----
<REGEX>:.*violates.*


statement error
INSERT INTO t VALUES (1), (1)
----
PRIMARY KEY or UNIQUE constraint violation


statement error PRIMARY KEY
INSERT INTO t VALUES (2), (2)

query I
SELECT count(*) FROM t
----
0

statement error
INSERT INTO t VALUES (3), (3)
----
PRIMARY KEY or UNIQUE constraint violation
"""

RELAX_RAN = """statement ok
CREATE TABLE t(i INTEGER PRIMARY KEY)

statement error
INSERT INTO t VALUES (NULL)
----
<REGEX>:.*violates.*


statement error
INSERT INTO t VALUES (1), (1)
----
duplicate key value violates unique constraint "t_pkey"


statement error
INSERT INTO t VALUES (2), (2)
----
duplicate key value violates unique constraint "t_pkey"


query I
SELECT count(*) FROM t
----
2

statement error
INSERT INTO t VALUES (3), (3)
----
duplicate key value violates unique constraint "t_pkey"
"""

RELAXED = {("INSERT INTO t VALUES (1), (1)", "PRIMARY KEY or UNIQUE constraint violation"),
           ("INSERT INTO t VALUES (2), (2)", "PRIMARY KEY")}


def test_only_errors_serened_words_otherwise_before_the_first_other_failure_are_relaxed(conv):
    assert conv.error_mismatches(RELAX_IN, RELAX_RAN) == RELAXED
    lost = RELAX_RAN.replace('(1), (1)\n----\nduplicate key value violates unique constraint "t_pkey"',
                             "(1), (1)\n----\ndb error: connection closed")
    assert conv.error_mismatches(RELAX_IN, lost) == set()
    assert conv.error_mismatches(RELAX_IN, RELAX_RAN, {4}) == set()


def test_a_relaxed_record_of_a_duckdb_and_serened_file_keeps_duckdb_s_text_for_duckdb(conv):
    text, applied = conv.relax_errors(RELAX_IN, RELAXED, duck=True)
    assert applied == RELAXED
    assert ("onlyif duckdb\nstatement error\nINSERT INTO t VALUES (1), (1)\n----\n"
            "PRIMARY KEY or UNIQUE constraint violation\n\n\n"
            "# DUCKDB_ERROR: PRIMARY KEY or UNIQUE constraint violation\nskipif duckdb\nstatement error\n"
            "INSERT INTO t VALUES (1), (1)\n\n\n") in text
    assert ("onlyif duckdb\nstatement error PRIMARY KEY\nINSERT INTO t VALUES (2), (2)\n\n"
            "# DUCKDB_ERROR: PRIMARY KEY\nskipif duckdb\nstatement error\nINSERT INTO t VALUES (2), (2)\n\n"
            "query I") in text
    assert "statement error\nINSERT INTO t VALUES (NULL)\n----\n<REGEX>:.*violates.*\n" in text
    assert text.endswith("statement error\nINSERT INTO t VALUES (3), (3)\n----\n"
                         "PRIMARY KEY or UNIQUE constraint violation\n")
    assert conv.relax_errors(text, RELAXED, duck=True) == (text, set())


def test_a_relaxed_record_of_a_serened_file_checks_only_that_the_statement_fails(conv):
    text, _ = conv.relax_errors(RELAX_IN, RELAXED, duck=False)
    assert ("# DUCKDB_ERROR: PRIMARY KEY or UNIQUE constraint violation\nstatement error\n"
            "INSERT INTO t VALUES (1), (1)\n\n\n# DUCKDB_ERROR: PRIMARY KEY\nstatement error\n"
            "INSERT INTO t VALUES (2), (2)\n\nquery I") in text
    assert [r.kind for r in conv.parse_slt(text)] == [r.kind for r in conv.parse_slt(RELAX_IN)]


def test_relaxed_records_survive_a_reinstall_and_an_upstream_merge(conv, tmp_path):
    upstream = tmp_path / "duckdb"
    (upstream / "test" / "sql" / "x").mkdir(parents=True)
    (upstream / "test" / "sql" / "x" / "e.test").write_text(RELAX_IN)
    git(upstream, "init", "-q")
    git(upstream, "add", "-A")
    git(upstream, "commit", "-q", "-m", "first")
    root = tmp_path / "root"
    conv.main(["import", "--duckdb", str(upstream), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "w1"), "--root", str(root)])
    record = root / "tests" / "resources" / "duckdb_import.json"
    manifest = json.loads(record.read_text())
    placed = manifest["files"]["x/e.test"]["parts"][0]["path"]
    file = root / SQLLOGIC / placed
    file.write_text("mode skip https://github.com/serenedb/serenedb/issues/1\n" + file.read_text())
    ran = conv.relax_files(manifest, root, {placed: (file.read_text().split("\n", 1)[1].replace(
        "PRIMARY KEY or UNIQUE constraint violation", "duplicate key value violates unique constraint", 1), set())})
    record.write_text(json.dumps(manifest))
    assert ran == 1 and manifest["files"]["x/e.test"]["relaxed"] == [
        {"sql": "INSERT INTO t VALUES (1), (1)", "error": "PRIMARY KEY or UNIQUE constraint violation"}]
    relaxed = file.read_text()
    assert relaxed.startswith("mode skip https://") and \
        "# DUCKDB_ERROR: PRIMARY KEY or UNIQUE constraint violation\nstatement error\n" in relaxed

    conv.main(["install", "--work", str(tmp_path / "w1"), "--root", str(root)])
    assert "# DUCKDB_ERROR: PRIMARY KEY or UNIQUE constraint violation\n" in file.read_text()
    assert json.loads(record.read_text())["files"]["x/e.test"]["relaxed"] == manifest["files"]["x/e.test"]["relaxed"]

    edit(upstream / "test" / "sql" / "x" / "e.test", "SELECT count(*) FROM t\n----\n0", "SELECT count(*) FROM t\n----\n1")
    git(upstream, "commit", "-q", "-am", "second")
    conv.main(["update", "--duckdb", str(upstream), "--duckdb-core", str(conv.DUCKDB_CORE), "--work", str(tmp_path / "w2"), "--root", str(root)])
    merged = file.read_text()
    assert "# DUCKDB_ERROR: PRIMARY KEY or UNIQUE constraint violation\nstatement error\n" in merged
    assert "SELECT count(*) FROM t\n----\n1\n" in merged
    assert json.loads(record.read_text())["files"]["x/e.test"]["relaxed"] == manifest["files"]["x/e.test"]["relaxed"]


def test_an_import_copies_a_data_link_as_a_link(conv, tmp_path):
    duckdb = tmp_path / "duckdb"
    (duckdb / "test" / "sql" / "x").mkdir(parents=True)
    (duckdb / "data" / "csv").mkdir(parents=True)
    (duckdb / "data" / "csv" / "a.csv").write_text("i\n1\n")
    (duckdb / "data" / "csv" / "link.csv").symlink_to("a.csv")
    (duckdb / "test" / "sql" / "x" / "link.test").write_text(
        "query I\nSELECT count(*) FROM 'data/csv/a.csv'\n----\n1\n\n"
        "query I\nSELECT count(*) FROM 'data/csv/link.csv'\n----\n1\n")
    root = tmp_path / "root"
    assert conv.main(["import", "--duckdb", str(duckdb), "--duckdb-core", str(conv.DUCKDB_CORE), "--work",
                      str(tmp_path / "work"), "--root", str(root)]) == 0
    data = root / "tests" / "resources" / "duckdb" / "data" / "csv"
    assert (data / "a.csv").read_text() == "i\n1\n" and not (data / "a.csv").is_symlink()
    assert (data / "link.csv").is_symlink() and str((data / "link.csv").readlink()) == "a.csv"
