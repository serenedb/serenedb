import io
import json
import math
import os
import subprocess
import sys
import threading
import time
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness"),
                str(ROOT / "tests" / "sqllogic"), str(ROOT / "tests" / "pg_regress")]

import ci  # noqa: E402
import generated  # noqa: E402
import services  # noqa: E402
from testlib import cli, proc, report, scheduler, servers  # noqa: E402
from testlib.config import Build  # noqa: E402
from testlib.scheduler import (CRASHED, FAILED, INTERRUPTED, PASSED, SKIPPED, Outcome,  # noqa: E402
                               Result, Unit)
from testlib.suites import Skip, drivers, fuzz, gtest, plan, sqllogic  # noqa: E402
from testlib.timing import TYPICAL_MIN_UNITS, Timing  # noqa: E402


def unit(uid, members=(), fixtures=(), cost=1.0, cpus=1):
    return Unit(uid, uid.split(":")[0], None, members=members, fixtures=fixtures, cost=cost,
                cpus=cpus)


def changed(monkeypatch, tmp_path, files, units, compiled=True):
    for name, text in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    return cli.changed_units(units, cli.ChangedTests(sorted(files), compiled))


def test_a_changed_test_picks_its_units_in_every_suite(monkeypatch, tmp_path):
    units = [unit("sqllogic:pg-wire-simple:sdb/a.test"), unit("postgres:pg-wire-simple:pg/b.test"),
             unit("recovery:recovery/c.test"), unit("sqllogic:pg-wire-simple:sdb/other.test"),
             unit("network:hba"), unit("drivers:python"), unit("drivers:java")]
    picked, tests = changed(monkeypatch, tmp_path, {
        "tests/sqllogic/sdb/a.test": "", "tests/sqllogic/pg/b.test": "", "tests/sqllogic/recovery/c.test": "",
        "tests/drivers/network/run.sh": "", "tests/drivers/spec/select.yaml": "",
        "tests/drivers/harness/services.py": ""}, units)
    assert tests == {"sqllogic:pg-wire-simple:sdb/a.test", "postgres:pg-wire-simple:pg/b.test",
                     "recovery:recovery/c.test", "network:hba", "drivers:python", "drivers:java"}
    assert len(picked) == 6


def test_override_records_only_the_generators_whose_tests_ran(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    for name in ("a", "b"):
        (base / "generators" / "sdb").mkdir(parents=True, exist_ok=True)
        (base / "generators" / "sdb" / f"{name}.py").write_text("")
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    recorded = []
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda cmd, **_: recorded.append(cmd[3]))
    units = [unit("sqllogic:pg-wire-simple:sdb/a.2.gen.test"), unit("sqllogic:pg-wire-simple:sdb/c.test"),
             unit("recovery:recovery/b.gen.test")]
    sqllogic.generated_tests(SimpleNamespace(root=tmp_path), "record", only=cli.generated_sources(units))
    assert recorded == [str(base / "generators" / "sdb" / "a.py")]


def test_override_records_a_shared_generator_from_its_postgres_run(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    (base / "generators" / "any" / "pg").mkdir(parents=True)
    (base / "generators" / "any" / "pg" / "m.py").write_text("")
    (base / "any" / "pg").mkdir(parents=True)
    (base / "pg").mkdir()
    (base / "pg" / "any").symlink_to("../any/pg/")
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    recorded = []
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda cmd, **_: recorded.append(cmd[3]))
    units = [unit("postgres:pg-wire-simple:pg/any/m.gen.test")]
    sqllogic.generated_tests(SimpleNamespace(root=tmp_path), "record", only=cli.generated_sources(units))
    assert recorded == [str(base / "generators" / "any" / "pg" / "m.py")]


def test_a_generator_named_for_a_service_writes_slow_tests_that_start_it(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    (base / "generators" / "sdb").mkdir(parents=True)
    (base / "generators" / "sdb" / "a_pgscan.py").write_text("")
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    targets = []
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda cmd, **_: targets.append(cmd[4]))
    units = [unit("sqllogic:pg-wire-simple:sdb/a_pgscan.2.gen.test_slow")]
    sqllogic.generated_tests(SimpleNamespace(root=tmp_path), "record", only=cli.generated_sources(units))
    target = str(base / "sdb" / "a_pgscan.gen.test_slow")
    assert targets == [target]
    part = generated.part_path(target, 2)
    assert part == str(base / "sdb" / "a_pgscan.2.gen.test_slow")
    (base / "sdb").mkdir()
    for name in ("a_pgscan.2.gen.test_slow", "a_pgscan.x.gen.test_slow", "a_pgscan.1.gen.test"):
        (base / "sdb" / name).write_text("")
    assert generated.written(target) == [part]
    assert services.services_for_test(part) == ["postgres"]


def test_a_shared_generator_records_each_side_of_a_difference_from_its_own_engine():
    text = ("query\nSELECT 1\n----\na\n<recorded>\n\n"
            "skipif serenedb\nquery\nSELECT 2\n----\na\n<recorded>\n\n"
            "onlyif serenedb\nquery\nSELECT 2\n----\na\n<recorded>\n")
    shared, pg_side, sdb_side = (key for key, _ in generated.recorded(text))
    postgres = text.replace("SELECT 1\n----\na\n<recorded>", "SELECT 1\n----\na\n1").replace(
        "skipif serenedb\nquery\nSELECT 2\n----\na\n<recorded>", "skipif serenedb\nquery\nSELECT 2\n----\na\n2")
    first = generated.record(text, postgres, "t", {}, "postgres", True)
    assert first == {shared: ("values", ["1"]), pg_side: ("values", ["2"])}
    serenedb = text.replace("SELECT 1\n----\na\n<recorded>", "SELECT 1\n----\na\n9").replace(
        "onlyif serenedb\nquery\nSELECT 2\n----\na\n<recorded>", "onlyif serenedb\nquery\nSELECT 2\n----\na\n3")
    assert generated.record(text, serenedb, "t", first, "serenedb", True) == {
        shared: ("values", ["1"]), pg_side: ("values", ["2"]), sdb_side: ("values", ["3"])}
    assert generated.record(text, serenedb, "t", {}, "serenedb", False) == {
        shared: ("values", ["9"]), sdb_side: ("values", ["3"])}


def test_a_query_under_two_conditions_records_its_answer_and_its_error():
    text = ("onlyif postgres\nskipif pg-wire-extended\nquery\nSELECT 1\n----\na\n<recorded>\n\n"
            "onlyif serenedb\nskipif pg-wire-extended\nquery\nSELECT 1\n----\na\n<recorded>\n")
    pg_side, sdb_side = (key for key, _ in generated.recorded(text))
    assert pg_side != sdb_side
    postgres = text.replace("pg-wire-extended\nquery\nSELECT 1\n----\na\n<recorded>",
                            "pg-wire-extended\nquery\nSELECT 1\n----\na\n1", 1)
    first = generated.record(text, postgres, "t", {}, "postgres", True)
    assert first == {pg_side: ("values", ["1"])}
    serenedb = ("onlyif postgres\nskipif pg-wire-extended\nquery\nSELECT 1\n----\na\n<recorded>\n\n"
                "onlyif serenedb\nskipif pg-wire-extended\nquery error boom\nSELECT 1\n")
    records = generated.record(text, serenedb, "t", first, "serenedb", True)
    assert records == {pg_side: ("values", ["1"]), sdb_side: ("error", "boom")}
    filled, missing = generated.fill(text, records)
    assert missing == 0
    assert filled.endswith("onlyif serenedb\nskipif pg-wire-extended\nquery error\nSELECT 1\n----\n"
                           "boom\n\n")


def test_a_query_records_its_whole_answer_one_row_per_line():
    text = ("query\nSELECT 1\n----\n<recorded rows>\n\n"
            "query\nSELECT 2\n----\na\tb\n<recorded rows>\n\n"
            "query\nSELECT 3\n----\na\n<recorded rows>\n")
    whole, rows, none = (key for key, _ in generated.recorded(text))
    overridden = ("query\nSELECT 1\n----\nx\n1\n\n"
                  "query\nSELECT 2\n----\na\tb\n1\tx\n2\ty\n\n"
                  "query\nSELECT 3\n----\na\n")
    records = generated.record(text, overridden, "t", {}, "serenedb", False)
    assert records == {whole: ("rows", ["x", "1"]), rows: ("rows", ["1\tx", "2\ty"]),
                       none: ("rows", [])}
    assert generated.dump(records) == f"{whole}\n\tx\n\t1\n{rows}\n\t1\tx\n\t2\ty\n{none}\n"
    assert generated.parse(generated.dump(records)) == records
    assert generated.fill(text, records) == (overridden, 0)


def test_a_changed_driver_test_picks_its_file_and_a_helper_every_file_of_its_language(
        monkeypatch, tmp_path):
    files = [unit(f"drivers:python:{name}") for name in ("test_copy", "test_progress", "cli_help")]
    units = [*files, unit("drivers:java")]
    picked, _ = changed(monkeypatch, tmp_path, {"tests/drivers/python/test_copy.py": ""}, units)
    assert picked == files[:1]
    picked, _ = changed(monkeypatch, tmp_path, {"tests/drivers/python/conftest.py": ""}, units)
    assert picked == files


def test_a_changed_test_source_picks_the_compiled_tests_it_defines(monkeypatch, tmp_path):
    units = [unit("gtest:serenedb-tests:batch:Plain.Works+3", members=(
                 "gtest:serenedb-tests:Plain.Works", "gtest:serenedb-tests:Plain.Other",
                 "gtest:serenedb-tests:Each/Param.Runs/0", "gtest:serenedb-tests:Typed/1.Holds")),
             unit("gtest:serenedb-tests:batch:Else.Fails+0", members=("gtest:serenedb-tests:Else.Fails",)),
             unit("gtest:re2-tests:batch:Search.Literal+1",
                  members=("gtest:re2-tests:Search.Literal", "gtest:re2-tests:Set.Unanchored")),
             unit("gtest:croaring-tests:Croaring_toplevel_unit.iterator"),
             unit("gtest:croaring-tests:Croaring_cpp_unit.iterator")]
    files = {"tests/server/plain_test.cpp": "TEST(Plain, Works) {}\nTEST_P(Param, Runs) {}\n"
                                            "TYPED_TEST(Typed, Holds) {}\n",
             "third_party/re2/re2/testing/search_test.cc": "TEST(Search, Literal) {}\n",
             "third_party/croaring/tests/toplevel_unit.c": ""}
    _, tests = changed(monkeypatch, tmp_path, files, units)
    assert tests == {"gtest:serenedb-tests:Plain.Works", "gtest:serenedb-tests:Each/Param.Runs/0",
                     "gtest:serenedb-tests:Typed/1.Holds", "gtest:re2-tests:Search.Literal",
                     "gtest:croaring-tests:Croaring_toplevel_unit.iterator"}
    picked, _ = changed(monkeypatch, tmp_path, files, units, compiled=False)
    assert picked == []


@pytest.mark.parametrize("config,args,targets", [
    ("perf", [], "serenedb"),
    ("bench", [], "serenedb"),
    ("dev", [], "serenedb"),
    ("asan", ["--suite", "sqllogic", "--suite", "gtest", "--changed", "origin/main"], "serenedb"),
    ("tsan", ["--suite", "gtest", "--suite", "croaring", "--suite", "sqlsmith"],
     "serenedb"),
])
def test_every_suite_builds_the_same_binary(config, args, targets):
    script = 'source scripts/ci/config.sh && sdb_config "$@" && echo "${TARGETS[*]}"'
    res = subprocess.run(["bash", "-c", script, "config.sh", config, *args], cwd=ROOT,
                         capture_output=True, text=True, check=True)
    assert res.stdout.strip() == targets


def test_the_bugfix_check_fails_a_changed_test_that_did_not_run():
    sched = scheduler.Scheduler.__new__(scheduler.Scheduler)
    sched.results = [Result("a", "sqllogic", PASSED, 1, 0, 0), Result("b", "sqllogic", FAILED, 1, 0, 0),
                     Result("c", "gtest", SKIPPED, 0, 0, 0, "no result: the batch timed out"),
                     Result("d", "sqllogic", FAILED, 1, 0, 0)]
    sched.invert({"a", "b", "c"})
    assert [r.status for r in sched.results] == [FAILED, PASSED, FAILED, SKIPPED]


def test_a_unit_joins_the_shard_that_starts_its_fixture_unless_that_shard_is_far_ahead():
    def plan(plain_cost):
        units = [unit("plain:0", cost=plain_cost), unit("plain:1", cost=650.0),
                 *(unit(f"iceberg:{i}", fixtures=("svc:iceberg",), cost=50.0) for i in range(2))]
        shards = [{u.id for u in cli.shard(units, i, 2, lambda f: 600.0)} for i in range(2)]
        assert shards[0] | shards[1] == {u.id for u in units} and not shards[0] & shards[1]
        return [sorted(s & {"iceberg:0", "iceberg:1"}) for s in shards]

    assert plan(650.0) == [["iceberg:0", "iceberg:1"], []]
    assert plan(2000.0) == [[], ["iceberg:0", "iceberg:1"]]


def test_a_unit_fails_when_a_fixture_its_fixture_requires_fails_to_start():
    class Broken(scheduler.Fixture):
        def start(self, ctx):
            raise RuntimeError("squid is not installed")

    class Dependent(scheduler.Fixture):
        requires = ("broken",)

    ctx = SimpleNamespace(jobs=2, mem_gb=4.0, budget_end=math.inf, fixtures={}, verbose=False)
    sched = scheduler.Scheduler(ctx, [], {"broken": lambda ctx: Broken(), "dependent": lambda ctx: Dependent()})
    run = threading.Thread(target=sched.run_pass, args=([unit("x:y", fixtures=("dependent",))],), daemon=True)
    run.start()
    run.join(30)
    sched.interrupt()
    assert not run.is_alive()
    assert [(r.unit, r.status) for r in sched.results] == [("x:y", FAILED)]
    assert "squid is not installed" in sched.results[0].detail


def test_shards_balance_cpu_seconds():
    units = [unit("wide", cost=100.0, cpus=4), *(unit(f"narrow:{i}", cost=100.0) for i in range(4))]
    shards = [{u.id for u in cli.shard(units, i, 2)} for i in range(2)]
    assert {"wide"} in shards


def test_a_run_makes_its_temporary_directory_only_once_a_unit_needs_one(monkeypatch, tmp_path):
    monkeypatch.setenv("SDB_TEST_TMP_ROOT", str(tmp_path / "tmp"))
    ctx = scheduler.Context(root=ROOT, build=None, config=SimpleNamespace(slowdown=1.0), out_dir=tmp_path,
                            timing=None, jobs=1, mem_gb=1.0, verbose=False, base_env={})
    assert not (tmp_path / "tmp").exists()
    first, second = ctx.unit_tmp(), ctx.unit_tmp()
    assert first.parent == second.parent == ctx.tmp_root and first.is_dir() and second.is_dir()
    assert ctx.tmp_root.parent == tmp_path / "tmp"


def test_a_failure_after_the_run_was_interrupted_is_not_a_failure():
    out = scheduler._interrupted_outcome(Outcome(FAILED, "exit None", members={
        "m:a": (PASSED, 1.0, ""), "m:b": (FAILED, 0.0, "exit None")}))
    assert out.status == INTERRUPTED
    assert out.members == {"m:a": (PASSED, 1.0, ""), "m:b": (INTERRUPTED, 0.0, "the run was interrupted")}
    assert scheduler._interrupted_outcome(Outcome(PASSED)).status == PASSED


def test_test_durations_below_the_clock_resolution_are_not_zero():
    results, _ = gtest.parse_log("[ RUN      ] A.b\n[       OK ] A.b (0 ms)\n")
    assert results["A.b"][1] > 0


def test_a_bitmap_printed_without_a_newline_does_not_hide_the_gtest_result():
    results, unfinished = gtest.parse_log(
        "[ RUN      ] A.b\n[       OK ] Other.test (4 ms)\n{1,2,3,1000}[       OK ] A.b (1 ms)\n")
    assert results == {"A.b": (PASSED, 0.001)}
    assert not unfinished


def test_untimed_gtests_batch_and_filters_apply_to_each_member(monkeypatch):
    timing = Timing({"gtest:b:A.timed": 1.0, "gtest:b:B.timed": 1.0})
    ctx = SimpleNamespace(timing=timing, skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0),
                          build=SimpleNamespace(bin=lambda name: Path("/bin") / name), base_env={})
    monkeypatch.setattr(gtest, "list_tests", lambda *args: ["A.timed", "B.timed", "C.new", "D.new"])
    binary = gtest.GtestBinary(ctx, "b", "b-test")
    [batch] = binary.units([])
    assert batch.members == ("gtest:b:A.timed", "gtest:b:B.timed", "gtest:b:C.new", "gtest:b:D.new")
    args = SimpleNamespace(test=["gtest:b:*.new"], exclude=["*:C.*"])
    [batch] = binary.units([], args)
    assert batch.members == ("gtest:b:D.new",)


def test_batches_balance_measured_cost_and_keep_parallel_or_long_tests_separate(monkeypatch):
    cases = [(name, cost, 180) for name, cost in zip("abcde", [9, 8, 2, 1, 25])]
    cases.append(("Seeds/PgCopyInStreamRound.ConcurrentReaders/0", 1, 180))
    batches = list(gtest.batches(cases, 10))
    assert sorted(sum(c[1] for c in batch) for batch in batches) == [1, 10, 10, 25]
    assert sorted(c for batch in batches for c in batch) == sorted(cases)
    monkeypatch.setattr(gtest, "BATCH_MAX", 2)
    assert sorted(map(len, gtest.batches([(str(i), 0.1, 180) for i in range(5)], 10))) == [1, 2, 2]


def test_test_generation_runs_once_for_shared_roots_and_skips_an_explicit_static_file(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic" / "generators"
    for root in ("sdb", "any/pg", "recovery", "pg", "duck"):
        (base / root).mkdir(parents=True)
        (base / root / "a.py").touch()
    commands = []
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda cmd, **_: commands.append(Path(cmd[3]).relative_to(base)))
    ctx = SimpleNamespace(root=tmp_path, build=SimpleNamespace(fault_injection=True))
    suites = ["sqllogic", "postgres", "recovery", "internet"]
    sqllogic.prepare_tests(ctx, SimpleNamespace(test=["sqllogic:*:sdb/a.test"]), suites)
    assert not commands
    sqllogic.prepare_tests(ctx, SimpleNamespace(test=[]), suites)
    assert list(map(str, commands)) == ["any/pg/a.py", "pg/a.py", "recovery/a.py", "sdb/a.py"]


def test_session_faults_share_servers_only_in_builds_with_fault_injection(tmp_path):
    base = tmp_path / "tests" / "sqllogic" / "sdb"
    (base / "faults").mkdir(parents=True)
    (base / "faults" / "a.test").write_text("statement ok\nSET SESSION sdb_faults = 'point'\n")
    (base / "b.test").write_text("statement ok\nSELECT 1\n")
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0), build=SimpleNamespace(dir=None, fault_injection=False))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=False)
    for enabled in (False, True):
        ctx.build.fault_injection = enabled
        expected = {"sdb/b.test"}
        if enabled:
            expected.add("sdb/faults/a.test")
        units = sqllogic.sqllogic_units(ctx, args, [])
        assert {u.id for u in units} == {f"sqllogic:{e}:{f}" for f in expected for e in sqllogic.ENGINES}
        assert all(u.shared == ("servers",) for u in units)
        assert set(fuzz._cancellable_files(ctx)) == expected


def test_startup_wait_checks_the_process_and_all_listeners(monkeypatch):
    import serened

    elapsed = []
    monkeypatch.setattr(serened, "time", SimpleNamespace(monotonic=lambda: sum(elapsed), sleep=elapsed.append))
    process = SimpleNamespace(pid=42, poll=lambda: None)
    listeners = []
    monkeypatch.setattr(serened, "listens_on", lambda pid, ports: listeners.append((pid, ports)) or len(elapsed) > 2)

    def ready(host, port):
        return len(elapsed) >= 2

    assert serened.wait_ready(process, 123, [123, 124], ready, 1)
    assert elapsed == [0.01, 0.02, 0.04]
    assert listeners == [(42, [123, 124])] * 2
    process.poll = lambda: 1
    assert not serened.wait_ready(process, 123, [123], ready, 1)


def test_an_inference_test_waits_for_the_shared_model_server(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic" / "sdb"
    base.mkdir(parents=True)
    (base / "a.test").write_text("")
    (base / "b_ollama.test_slow").write_text("")
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=False)
    units = {u.id: u for u in sqllogic.sqllogic_units(ctx, args, [])}
    assert units["sqllogic:pg-wire-simple:sdb/a.test"].timeout == 180.0
    model = units["sqllogic:pg-wire-simple:sdb/b_ollama.test_slow"]
    assert model.timeout == sqllogic.INFERENCE_TIMEOUT
    assert model.cpus == 1 + services.INFERENCE_CPUS


@pytest.mark.parametrize(("service", "threads"), [("ollama", "LLAMA_ARG_THREADS"), ("kev", "OMP_NUM_THREADS")])
def test_a_model_server_computes_on_its_reserved_cpus_ahead_of_the_tests(monkeypatch, service, threads):
    calls = []

    def docker(*args, **kwargs):
        calls.append(args)
        return SimpleNamespace(stdout=b"127.0.0.1:1\n", stderr=b"", returncode=0)

    monkeypatch.setattr(services, "_docker", docker)
    monkeypatch.setattr(services.urllib.request, "urlopen", lambda *args, **kwargs: io.BytesIO(b"{}"))
    services.ServiceSet().start([service])
    run = next(c for c in calls if c[0] == "run")
    options = run[:next(i for i, a in enumerate(run) if a.startswith("serenedb/"))]
    assert options[options.index("--cpu-shares") + 1] == "262144"
    assert options[options.index("-e") + 1] == f"{threads}={services.INFERENCE_CPUS}"


def test_a_file_that_changes_the_server_runs_on_a_server_of_its_own(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic" / "sdb"
    base.mkdir(parents=True)
    for name, text in (("session.test", "statement ok\nSET threads = 1\n"),
                       ("bootstrap.test", "statement ok\n${ICEBERG_BOOTSTRAP}\n"),
                       ("named.test", "statement ok\nCREATE OR REPLACE PERSISTENT SECRET s (TYPE s3)\n"),
                       ("unnamed.test", "statement error\n  create secret (TYPE s3)\n"),
                       ("drop.test", "statement ok\nDROP TEMPORARY SECRET s\n"),
                       ("set.test", "statement ok\nset global threads = 1\n"),
                       ("verify.test", "statement ok\nSET GLOBAL debug_verification = true\n"),
                       ("reset.test", "statement ok\nRESET GLOBAL threads\n"),
                       ("show.test", "query\nSHOW ALL;\n----\n")):
        (base / name).write_text(text)
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=False)
    units = sqllogic.sqllogic_units(ctx, args, [])
    assert {u.id.rsplit("/", 1)[1] for u in units if u.shared} == {"session.test", "bootstrap.test"}
    assert {u.mem_gb for u in units if not u.shared} == {sqllogic.OWN_SERVER_MEM_GB}
    assert set(fuzz._cancellable_files(ctx)) == {"sdb/session.test", "sdb/bootstrap.test"}


@pytest.mark.parametrize(("build_dir", "server_of_set"), [(None, "running"), (Path("/usr"), "own")])
def test_a_running_server_is_changed_only_without_a_build_to_start_another(monkeypatch, tmp_path, build_dir,
                                                                           server_of_set):
    base = tmp_path / "tests" / "sqllogic" / "sdb"
    base.mkdir(parents=True)
    (base / "session.test").write_text("statement ok\nSET threads = 1\n")
    (base / "set.test").write_text("statement ok\nSET GLOBAL threads = 1\n")
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    monkeypatch.setattr(sqllogic, "_private_run", lambda *args: lambda r: "own")
    monkeypatch.setattr(sqllogic, "_shared_run", lambda *args: lambda r: "running")
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0), build=SimpleNamespace(dir=build_dir))
    args = SimpleNamespace(server="127.0.0.1:7890", corpus=False, fast=False, biglake=False, override=False)
    units = sqllogic.sqllogic_units(ctx, args, [])
    for rerun in (False, True):
        assert {(u.id.rsplit("/", 1)[1], u.run(SimpleNamespace(alone=rerun)), u.fixtures_for(int(rerun)))
                for u in units} == {("session.test", "running", ("servers",)),
                                    ("set.test", server_of_set, () if server_of_set == "own" else ("servers",))}


def test_an_installed_package_is_a_build(tmp_path):
    with pytest.raises(SystemExit, match="neither a build directory nor an installed package"):
        Build.load(tmp_path, tmp_path)
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "serened").write_text("")
    build = Build.load(tmp_path, tmp_path)
    assert (build.config_name(), build.fault_injection) == ("perf", False)
    assert build.bin("serened") == tmp_path / "bin" / "serened"


def test_a_file_that_reads_the_internet_runs_only_in_the_internet_suite(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    for rel in ("sdb/local.test", "sdb/remote_internet.test_slow", "recovery/a_internet_s3.test_slow",
                "duck/local.test", "duck/remote_internet.test_slow", "pg/local.test", "pg/remote_internet.test_slow"):
        (base / rel).parent.mkdir(parents=True, exist_ok=True)
        (base / rel).write_text("statement ok\nSELECT 1\n")
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    monkeypatch.setenv("DUCKDB_LIB_DIR", str(tmp_path))
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0), build=SimpleNamespace(dir=None, fault_injection=True))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=False, test=None,
                           exclude=None, pg_regress=False)

    def files(suites):
        return sorted({u.id.split(":")[-1] for u in cli.build_units(ctx, args, suites, [])})

    assert files(["sqllogic", "recovery"]) == ["sdb/local.test"]
    assert files(["internet"]) == ["recovery/a_internet_s3.test_slow", "sdb/remote_internet.test_slow"]
    assert files(["postgres", "duck"]) == ["duck/local.test", "pg/local.test"]
    assert files(["postgres", "duck", "internet"]) == [
        "duck/local.test", "duck/remote_internet.test_slow", "pg/local.test", "pg/remote_internet.test_slow",
        "recovery/a_internet_s3.test_slow", "sdb/remote_internet.test_slow"]
    assert "internet" in cli.DEFAULT_SUITES


def test_a_server_of_one_file_does_not_wait_for_the_disk_either(monkeypatch, tmp_path):
    class Started(Exception):
        pass

    def start(*args, settings, **kwargs):
        raise Started(settings)

    monkeypatch.setattr(sqllogic, "Server", start)
    run = sqllogic._private_run(None, None, "sdb/set.test", "pg-wire-simple", None)
    with pytest.raises(Started) as started:
        run(SimpleNamespace(dir=tmp_path, profile_dir=tmp_path))
    assert started.value.args == ({"fsync_mode": "none"},)


def test_a_shared_server_takes_its_settings_once_it_answers(monkeypatch, tmp_path):
    ctx = SimpleNamespace(build=SimpleNamespace(bin=lambda name: Path("/bin") / name,
                                                sanitizer_env=lambda d: {}, coverage_env=lambda d: {}),
                          root=tmp_path, out_dir=tmp_path, base_env={})
    issued = []
    monkeypatch.setattr(servers.proc, "spawn", lambda *args, **kwargs: SimpleNamespace(poll=lambda: None))
    monkeypatch.setattr(servers.Server, "_wait_ready", lambda self: True)
    monkeypatch.setattr(servers.Server, "_reserve_port", lambda self: 1)
    monkeypatch.setattr(servers, "psql", lambda server, sql, timeout=60: issued.append(sql) or "")
    server = servers.Server(ctx, tmp_path / "s", settings=sqllogic.SERVER_SETTINGS)
    server.start()
    assert issued == ["SET GLOBAL fsync_mode = 'none'"]
    monkeypatch.setattr(servers, "psql", lambda server, sql, timeout=60: None)
    with pytest.raises(RuntimeError, match="did not take SET GLOBAL fsync_mode"):
        server.start()



@pytest.mark.parametrize("suite", ["sqllogic", "drivers"])
def test_every_unit_a_shared_serened_dies_under_is_crashed_even_when_its_records_pass(monkeypatch, tmp_path, suite):
    released = []
    pool = SimpleNamespace(acquire=lambda: (0, 1), release=released.append,
                           watch=lambda r, i: SimpleNamespace(host="127.0.0.1", port=1, ssl_port=None),
                           crashed_during=lambda i, generation: "SIGSEGV in x")
    r = SimpleNamespace(fixture=lambda name: pool, env={}, exec=lambda *args, **kwargs: None,
                        outcome=lambda res: Outcome(PASSED, ""), log=tmp_path / "log.txt")
    ctx = SimpleNamespace(root=tmp_path, config=SimpleNamespace(slowdown=1.0))
    if suite == "sqllogic":
        monkeypatch.setattr(sqllogic, "runner_binary", lambda ctx: "sqllogictest")
        run = sqllogic._shared_run(ctx, SimpleNamespace(override=False), "sdb/a.test", "pg-wire-simple",
                                   "servers", "serenedb")
    else:
        monkeypatch.setattr(drivers, "_run_lang", lambda *args: None)
        run = drivers._driver_run(ctx, "python", False, "")
    out = run(r)
    assert (out.status, out.signature) == (CRASHED, "SIGSEGV in x")
    assert released == [0]


def test_a_test_waits_as_many_times_longer_as_its_build_runs_slower(monkeypatch, tmp_path):
    argvs = []
    pool = SimpleNamespace(acquire=lambda: (0, 1), release=lambda i: None,
                           watch=lambda r, i: SimpleNamespace(host="127.0.0.1", port=1, ssl_port=None),
                           crashed_during=lambda i, generation: None)
    r = SimpleNamespace(fixture=lambda name: pool, env={}, exec=lambda argv, **kwargs: argvs.append(argv),
                        outcome=lambda res: Outcome(PASSED, ""), log=tmp_path / "log.txt")
    monkeypatch.setattr(sqllogic, "runner_binary", lambda ctx: "sqllogictest")
    ctx = SimpleNamespace(root=tmp_path, config=SimpleNamespace(slowdown=8.0))
    run = sqllogic._shared_run(ctx, SimpleNamespace(override=False), "sdb/a.test", "pg-wire-simple",
                               "servers", "serenedb")
    assert run(r).status == PASSED
    assert argvs[0][argvs[0].index("--retry-scale") + 1] == "8"


@pytest.mark.parametrize("platform", ["linux", "darwin"])
def test_a_record_can_ask_for_the_platform_it_needs(monkeypatch, tmp_path, platform):
    monkeypatch.setattr(sqllogic, "runner_binary", lambda ctx: "sqllogictest")
    monkeypatch.setattr(sqllogic.sys, "platform", platform)
    ctx = SimpleNamespace(root=tmp_path, config=SimpleNamespace(slowdown=1.0),
                          timing=SimpleNamespace(expect=lambda unit: 1.0))
    args = SimpleNamespace(override=False)
    server = SimpleNamespace(host="127.0.0.1", port=1, ssl_port=None, pid=lambda: 1, alive=lambda: True,
                             stop=lambda: None)
    argvs = [sqllogic._runner_args(ctx, args, "sdb/a.test", "pg-wire-simple", server, {})]

    def spawn(argv, **kwargs):
        argvs.append(argv)
        raise InterruptedError

    monkeypatch.setattr(fuzz, "Server", lambda *args, **kwargs: SimpleNamespace(start=lambda: server))
    monkeypatch.setattr(fuzz.proc, "spawn", spawn)
    r = SimpleNamespace(env={}, exec=lambda argv, **kwargs: argvs.append(argv), log=tmp_path / "log.txt",
                        outcome=lambda res: Outcome(PASSED, ""), dir=tmp_path, profile_dir=tmp_path,
                        deadline=math.inf, cancelled=lambda: False)
    sqllogic._duck_run(ctx, args, "duck/a.test")(r)
    with pytest.raises(InterruptedError):
        fuzz._cancellation_run(ctx, ["sdb/a.test"], "pg-wire-simple", 60)(r)
    labels = [[argv[i + 1] for i, arg in enumerate(argv) if arg == "--label"] for argv in argvs]
    assert labels == [["serenedb", platform], ["duckdb", platform], ["serenedb", platform]]


@pytest.mark.parametrize("cores, threads", [(3, 8), (8, 0), (64, 0)])
def test_a_sql_test_can_count_on_eight_threads_however_few_cores_the_machine_has(
        monkeypatch, tmp_path, cores, threads):
    started = []

    def start(*args, threads, **kwargs):
        started.append(threads)
        raise InterruptedError

    monkeypatch.setattr(sqllogic, "cpu_count", lambda: cores)
    for name in ("Server", "ServerPool", "RestartingServer"):
        monkeypatch.setattr(sqllogic, name, start)
    ctx = SimpleNamespace(jobs=1, config=SimpleNamespace(units_per_server=4))
    args = SimpleNamespace(server=None, servers=1)
    r = SimpleNamespace(dir=tmp_path, profile_dir=tmp_path)
    for run in (lambda: sqllogic.fixture_factories(ctx, args)["servers"](ctx),
                lambda: sqllogic._private_run(ctx, args, "sdb/a.test", "pg-wire-simple", None)(r),
                lambda: sqllogic._recovery_run(ctx, args, "recovery/a.test")(r)):
        with pytest.raises(InterruptedError):
            run()
    assert started == [threads] * 3


def test_a_shared_serened_crash_is_found_elsewhere_by_its_signature_and_a_test_by_its_name(monkeypatch, tmp_path):
    rows = [{"unit": "server:servers:0", "suite": "server", "status": CRASHED, "attempt": 0,
             "signature": "SIGSEGV in x"},
            {"unit": "sqllogic:pg-wire-simple:sdb/a.test#1/2", "suite": "sqllogic", "status": FAILED,
             "attempt": 0, "signature": "query result mismatch"}]
    results = tmp_path / "results.jsonl"
    results.write_text("".join(json.dumps(r) + "\n" for r in rows))
    (tmp_path / "meta.json").write_text(json.dumps({"run": "9-1", "pr": "5"}))
    monkeypatch.setattr(ci.store, "recent", lambda prefix, days: ["failures/2026-12-10/1-1.parquet"])
    monkeypatch.setattr(ci.store, "fetch_all", lambda keys, work: [tmp_path / "1-1.parquet"])
    queries = []

    def shell(sql, work):
        queries.append(sql)
        return [{"key": "signature:SIGSEGV in x", "pr": "7", "runs": 1, "configs": "tsan", "last": "2026-12-10"},
                {"key": "sqllogic:pg-wire-simple:sdb/a.test", "pr": "", "runs": 2, "configs": "dev",
                 "last": "2026-12-09"}]

    monkeypatch.setattr(ci.store, "shell", shell)
    ci.cmd_elsewhere(SimpleNamespace(results=str(results), days=7))
    assert "key IN ('signature:SIGSEGV in x', 'sqllogic:pg-wire-simple:sdb/a.test')" in queries[0]
    assert [json.loads(line).get("elsewhere") for line in results.read_text().splitlines()] == [
        "#7 (tsan, 1 run(s), last 2026-12-10)", "main (dev, 2 run(s), last 2026-12-09)"]

def test_every_instance_of_a_service_keeps_its_log(monkeypatch, tmp_path):
    monkeypatch.setattr(services, "_docker", lambda *args, **kwargs: SimpleNamespace(
        stdout=f"log of {args[-1]}\n".encode() if args[0] == "logs" else b"", stderr=b"", returncode=0))
    names = []
    for _ in range(2):
        s = services.ServiceSet(log_dir=tmp_path)
        names.append(s.run("minio", "image"))
        s.stop()
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(f"{name}.log" for name in names)
    assert [(tmp_path / f"{name}.log").read_text() for name in names] == [f"log of {name}\n" for name in names]


@pytest.mark.parametrize("start", [
    lambda s: s.run("minio", "image"), lambda s: s.oneshot("minio", "image", []), lambda s: s.pod("minio", [])])
@pytest.mark.parametrize("here", [True, False])
def test_an_image_the_machine_lacks_has_hours_to_download_before_its_container_starts(monkeypatch, start, here):
    calls = []

    def docker(*args, timeout=600, **kwargs):
        calls.append((args, timeout))
        return SimpleNamespace(stdout=b"", stderr=b"", returncode=int(args[0] == "image" and not here))

    monkeypatch.setattr(services, "_docker", docker)
    monkeypatch.setattr(services, "POD_IMAGE", "image")
    start(services.ServiceSet())
    assert [args[0] for args, _ in calls if args[0] in ("pull", "run")] == (["run"] if here else ["pull", "run"])
    assert [call for call in calls if call[0][0] == "pull"] == ([] if here else [(("pull", "image"), 7200)])


@pytest.mark.parametrize(("failures", "pulls"), [(0, 1), (3, 4), (9, 4)])
def test_an_image_that_fails_to_download_is_tried_again_and_the_error_says_why(monkeypatch, tmp_path, failures, pulls):
    docker = tmp_path / "docker"
    docker.write_text(f"""#!/bin/sh
[ "$1" = pull ] || exit 1
echo "$2" >>{tmp_path}/pulls
[ "$(wc -l <{tmp_path}/pulls)" -gt {failures} ] || {{ echo "auth.docker.io: 502 Bad Gateway" >&2; exit 1; }}
""")
    docker.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    waits = []
    monkeypatch.setattr(services, "time", SimpleNamespace(sleep=waits.append))
    if failures < pulls:
        services._fetch("image")
    else:
        with pytest.raises(subprocess.CalledProcessError, match="exit status 1. auth.docker.io: 502 Bad Gateway"):
            services._fetch("image")
    assert (tmp_path / "pulls").read_text().split() == ["image"] * pulls
    assert waits == [1, 2, 4][:pulls - 1]


def test_a_service_that_fails_to_start_goes_with_its_volatile_volume(monkeypatch, tmp_path):
    calls = []

    def docker(*args, **kwargs):
        calls.append(args)
        if args[0] == "run":
            raise subprocess.CalledProcessError(125, ["docker", *args])
        return SimpleNamespace(stdout=b"", stderr=b"", returncode=0)

    monkeypatch.setattr(services, "_docker", docker)
    monkeypatch.setenv("SDB_TEST_TMP_ROOT", str(tmp_path))
    s = services.ServiceSet()
    with pytest.raises(subprocess.CalledProcessError):
        s.run("minio", "image", extra=s.volatile_volume("minio", "/data"))
    (base,) = tmp_path.iterdir()
    assert (base / "upper").stat().st_mode & 0o7777 == 0o1777
    created = next(c for c in calls if c[:2] == ("volume", "create"))
    assert created[-2] == f"o=lowerdir={base}/lower,upperdir={base}/upper,workdir={base}/work,volatile"
    run = next(c for c in calls if c[0] == "run")
    assert f"type=volume,src={s.name}-minio-data,dst=/data,volume-nocopy" in run
    s.stop()
    assert [c for c in calls if c[0] == "rm" or c[:2] == ("volume", "rm")] == [
        ("rm", "-fv", f"{s.name}-minio"), ("volume", "rm", "-f", f"{s.name}-minio-data")]
    assert not base.exists()


def test_an_override_has_time_to_run_every_retry_of_its_file_to_the_end(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    (base / "sdb").mkdir(parents=True)
    (base / "recovery").mkdir()
    (base / "sdb" / "a.test").write_text(
        "statement ok retry 4 backoff 250ms\nSELECT 1\n\n"
        "query ok retry 2 backoff 1s500ms\nSELECT 2\n----\n?column?\n2\n")
    (base / "recovery" / "b.test").write_text(
        "query ok retry $RETRY_ATTEMPTS backoff $BACKOFF_DURATION\nSELECT 1\n----\n?column?\n1\n")
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=True)
    assert [u.timeout for u in sqllogic.sqllogic_units(ctx, args, [])] == [180.0 + 4 * 0.25 + 2 * 1.5]
    assert [u.timeout for u in sqllogic.recovery_units(ctx, args, [])] == [180.0 + 60 * 0.5]
    args.override = False
    assert [u.timeout for u in sqllogic.sqllogic_units(ctx, args, [])] == [180.0, 180.0]
    assert [u.timeout for u in sqllogic.recovery_units(ctx, args, [])] == [180.0]
    ctx.config, ctx.timeout_floor, args.override = SimpleNamespace(slowdown=8.0), 900.0, True
    assert [u.timeout for u in sqllogic.sqllogic_units(ctx, args, [])] == [900.0 + 8 * (4 * 0.25 + 2 * 1.5)]
    assert [u.timeout for u in sqllogic.recovery_units(ctx, args, [])] == [900.0 + 8 * 60 * 0.5]


def test_a_test_that_reads_the_test_resources_checks_them_out_first(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    reads = "query I\nSELECT count(*) FROM read_csv('${TEST_RESOURCES}/duckdb/a.csv')\n----\n1\n"
    for rel, text in (("sdb/a.test", reads), ("sdb/b.test", "query I\nSELECT 1\n----\n1\n"),
                      ("recovery/c.test", reads), ("duck/d.test", reads), ("pg/e.test", reads)):
        (base / rel).parent.mkdir(parents=True, exist_ok=True)
        (base / rel).write_text(text)
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    monkeypatch.setenv("DUCKDB_LIB_DIR", str(tmp_path))
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0), build=SimpleNamespace(dir=None))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=True)
    units = [*sqllogic.sqllogic_units(ctx, args, []), *sqllogic.recovery_units(ctx, args, []),
             *sqllogic.duck_units(ctx, args, []), *sqllogic.postgres_units(ctx, args, [])]
    assert {u.id: "svc:resources/duckdb" in u.fixtures for u in units} == {
        "sqllogic:pg-wire-simple:sdb/a.test": True, "sqllogic:pg-wire-simple:sdb/b.test": False,
        "recovery:recovery/c.test": True, "duck:duckdb:duck/d.test": True, "postgres:pg-wire-simple:pg/e.test": True}
    calls = []
    monkeypatch.setattr(services, "check_out", lambda *args: calls.append(args))
    sqllogic.fixture_factories(ctx, args)["svc:resources/duckdb"](SimpleNamespace(out_dir=tmp_path)).start(ctx)
    assert calls == [(services.REPO, "tests/resources", "duckdb")]


def test_a_python_driver_test_that_reads_the_test_resources_checks_them_out_first(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "drivers" / "python"
    base.mkdir(parents=True)
    (base / "test_reads.py").write_text(
        "f'{TEST_RESOURCES}/duckdb/a.csv {TEST_RESOURCES}/duckdb/b.csv {TEST_RESOURCES}/duckdb_spatial/c'\n")
    (base / "test_plain.py").write_text("from shell_harness import TEST_RESOURCES  # noqa: F401\n")
    monkeypatch.setattr(drivers, "_python_files", lambda ctx: ["test_reads", "test_plain"])
    monkeypatch.setattr(drivers, "LANGS", ("python",))
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0))
    units = drivers.driver_units(ctx, SimpleNamespace(), [])
    assert {u.id: u.fixtures for u in units if u.id.startswith("drivers:")} == {
        "drivers:python:test_reads": ("driver-servers", "svc:resources/duckdb", "svc:resources/duckdb_spatial"),
        "drivers:python:test_plain": ("driver-servers",)}


@pytest.mark.parametrize("text", [
    "SELECT * FROM '${TEST_RESOURCES}/duckdb/a.csv'", 'gzip -dc "$TEST_RESOURCES/duckdb/a.gz"',
    "f'{TEST_RESOURCES}/duckdb/a.csv'", "'FROM ' + TEST_RESOURCES + \"/duckdb/a.csv'\"", "TEST_RESOURCES+f'/duckdb/{name}'",
    "from shell_harness import ShellTest, TEST_RESOURCES, shell\nf'{TEST_RESOURCES}/duckdb/a.csv'"])
def test_the_directory_a_test_reads_is_found_however_the_path_is_written(text):
    assert services.resources_read_in("a.test", text) == ["resources/duckdb"]


@pytest.mark.parametrize("text", [
    "SET VARIABLE data = '${TEST_RESOURCES}'", 'cp -R "$TEST_RESOURCES" .', "f'{TEST_RESOURCES}/{name}'",
    "TEST_RESOURCES + directory", "TEST_RESOURCES / 'duckdb'", "os.path.join(TEST_RESOURCES, 'duckdb')",
    "f'{TEST_RESOURCES}/duckdb/a.csv' + TEST_RESOURCES + directory"])
def test_a_path_that_hides_its_directory_is_refused(text):
    with pytest.raises(ValueError, match="a.test: a test names the directory"):
        services.resources_read_in("a.test", text)


def test_only_the_changed_postgres_tests_run_beside_every_other_suite(monkeypatch, tmp_path):
    units = [unit("postgres:pg-wire-simple:pg/a.test"), unit("postgres:pg-wire-simple:pg/b.test"),
             unit("sqllogic:pg-wire-simple:sdb/c.test"), unit("recovery:recovery/d.test"),
             unit("duck:duckdb:duck/e.test")]
    picked, _ = changed(monkeypatch, tmp_path, {"tests/sqllogic/pg/a.test": ""}, units)
    assert cli.keep_changed(units, picked, {"postgres"}) == [units[0], *units[2:]]


def test_only_the_changed_duck_tests_run_and_a_shared_file_picks_both_of_its_runs(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    (base / "any" / "duck").mkdir(parents=True)
    (base / "sdb" / "duck").mkdir(parents=True)
    (base / "duck").mkdir()
    (base / "duck" / "any").symlink_to("../any/duck/")
    (base / "sdb" / "duck" / "any").symlink_to("../../any/duck/")
    units = [unit("duck:duckdb:duck/any/a.test"), unit("duck:duckdb:duck/any/b.test"),
             unit("sqllogic:pg-wire-simple:sdb/duck/any/a.test"), unit("postgres:pg-wire-simple:pg/c.test"),
             Unit("duck:duckdb:duck/any/d_internet.test_slow", "internet", None)]
    picked, tests = changed(monkeypatch, tmp_path, {"tests/sqllogic/any/duck/a.test": ""}, units)
    assert tests == {"duck:duckdb:duck/any/a.test", "sqllogic:pg-wire-simple:sdb/duck/any/a.test"}
    assert cli.keep_changed(units, picked, {"duck"}) == [units[0], units[2], units[3]]


@pytest.mark.parametrize("argv,suites", [
    (["--duck", "all"], [*cli.DEFAULT_SUITES, "duck"]),
    (["--suite", "sqllogic", "--postgres", "changed", "--duck", "changed"], ["sqllogic", "postgres", "duck"]),
    (["--suite", "duck"], ["duck"]),
])
def test_the_duck_suite_runs_only_when_asked(argv, suites):
    args = cli.parse_args(argv)
    assert cli.run_suites(args) == suites
    assert cli.changed_only(args) == {s for s in ("postgres", "duck") if getattr(args, s) == "changed"}


def test_the_duck_suite_runs_every_duck_file_on_duckdb_with_bounded_threads(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    (base / "any" / "duck").mkdir(parents=True)
    (base / "any" / "duck" / "a.test").write_text("")
    (base / "any" / "duck" / "b.test_slow").write_text("")
    (base / "duck").mkdir()
    (base / "duck" / "any").symlink_to("../any/duck/")
    (base / "duck" / "c.test").write_text("")
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    monkeypatch.setenv("DUCKDB_LIB_DIR", str(tmp_path))
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0), build=SimpleNamespace(dir=None))
    args = SimpleNamespace(fast=False, override=False)
    skips = [SimpleNamespace(pattern="duck:duckdb:duck/c.test", kind="issue", reason="r")]
    units = sqllogic.duck_units(ctx, args, skips)
    assert [(u.id, u.suite) for u in units] == [("duck:duckdb:duck/any/a.test", "duck"),
                                               ("duck:duckdb:duck/any/b.test_slow", "duck")]
    assert [uid for uid, _ in ctx.skips] == ["duck:duckdb:duck/c.test"]
    calls = []
    monkeypatch.setattr(sqllogic, "runner_binary", lambda ctx: "slt")
    r = SimpleNamespace(exec=lambda argv, env, cwd: calls.append((argv, env, cwd)),
                        outcome=lambda res: Outcome(PASSED, ""))
    assert units[0].run(r).status == PASSED
    assert calls == [(["slt", "duck/any/a.test", "--engine", "duckdb", "--jobs", "1", "--label", "duckdb",
                       "--label", sys.platform,
                       "--shutdown-timeout", "60", "--retry-scale", "1"], sqllogic.THREADS, base)]
    monkeypatch.delenv("DUCKDB_LIB_DIR")
    with pytest.raises(SystemExit, match="DUCKDB_LIB_DIR"):
        sqllogic.duck_units(ctx, args, [])


def test_a_runner_failure_names_its_kind_and_record_however_long_the_diff(tmp_path):
    log = tmp_path / "log.txt"
    diff = "".join(f"    +   pg_catalog\tpg_proc\t{i}\tNOT NULL\n" for i in range(5000))
    log.write_text(f"[FAILED] a.test\n\nCaused by:\n    query result mismatch:\n{diff}    ... 564 more lines\n"
                   "    at a.test:37\n\n\nError: some test cases failed:\n[\n    \"a.test\",\n]\n")
    assert sqllogic._runner_failure(log) == "query result mismatch at a.test:37"
    log.write_text("thread 'main' panicked\nconnection refused\n\n")
    assert sqllogic._runner_failure(log) == "connection refused"
    assert sqllogic._runner_failure(tmp_path / "missing.txt") == ""


def test_a_file_that_starts_with_mode_skip_is_skipped_with_its_reason_and_never_run(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    issue = "https://github.com/serenedb/serenedb/issues/1"
    body = "statement ok\nSELECT 1\n"
    for rel, text in (("sdb/skipped.test", f"mode skip {issue}\n{body}\nmode skip\n{body}\nmode unskip\n"),
                      ("sdb/commented.test", f"# a comment\n\nmode skip\n{body}"),
                      ("sdb/region.test", f"mode skip {issue}\n{body}\nmode unskip\n\n{body}"),
                      ("sdb/later.test", f"{body}\nmode skip {issue}\n{body}"),
                      ("recovery/skipped.test", f"mode skip {issue}\n{body}"),
                      ("duck/skipped.test", f"mode skip {issue}\n{body}"),
                      ("pg/skipped.test", f"mode skip {issue}\n{body}")):
        (base / rel).parent.mkdir(parents=True, exist_ok=True)
        (base / rel).write_text(text)
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    monkeypatch.setenv("DUCKDB_LIB_DIR", str(tmp_path))
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0), build=SimpleNamespace(dir=None))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=False)
    units = [*sqllogic.sqllogic_units(ctx, args, []), *sqllogic.recovery_units(ctx, args, []),
             *sqllogic.duck_units(ctx, args, []), *sqllogic.postgres_units(ctx, args, [])]
    assert sorted(u.id for u in units) == [f"sqllogic:{e}:sdb/{f}.test" for e in sorted(sqllogic.ENGINES)
                                           for f in ("later", "region")]
    assert {uid: f"{s.kind}: {s.reason}" for uid, s in ctx.skips} == {
        **{f"sqllogic:{e}:sdb/skipped.test": f"mode skip: {issue}" for e in sqllogic.ENGINES},
        **{f"sqllogic:{e}:sdb/commented.test": "mode skip: no reason given" for e in sqllogic.ENGINES},
        "recovery:recovery/skipped.test": f"mode skip: {issue}",
        "duck:duckdb:duck/skipped.test": f"mode skip: {issue}",
        **{f"postgres:{e}:pg/skipped.test": f"mode skip: {issue}" for e in sqllogic.ENGINES}}
    meta = {"config": "dev", "arch": "x86_64", "shard": "1/1", "started": 0.0, "duration": 1.0,
            "sha": "", "pr": "", "branch": "", "run": "", "check": ""}
    report.write(tmp_path, meta, [], ctx.skips)
    rows = [json.loads(line) for line in (tmp_path / "results.jsonl").read_text().splitlines()]
    assert [(r["status"], r["detail"]) for r in rows] == [(SKIPPED, f"{s.kind}: {s.reason}") for _, s in ctx.skips]
    assert (tmp_path / "summary.txt").read_text().startswith(
        "dev/x86_64 shard 1/1: 0 passed, 0 failed, 0 flaky, 0 stuck, 0 crashed, 8 skipped")


def test_a_skip_is_reported_only_where_its_unit_would_have_run(monkeypatch, tmp_path):
    base = tmp_path / "tests" / "sqllogic"
    for rel in ("sdb/a.test", "sdb/b.test", "duck/c.test", "duck/d.test"):
        (base / rel).parent.mkdir(parents=True, exist_ok=True)
        (base / rel).write_text("mode skip https://github.com/serenedb/serenedb/issues/1\n")
    monkeypatch.setattr(sqllogic.subprocess, "run", lambda *args, **kwargs: None)
    monkeypatch.setenv("DUCKDB_LIB_DIR", str(tmp_path))
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    ctx = SimpleNamespace(root=tmp_path, timing=Timing({}), skips=[], timeout_floor=180.0,
                          config=SimpleNamespace(slowdown=1.0), build=SimpleNamespace(dir=None))
    args = SimpleNamespace(server=None, corpus=False, fast=False, biglake=False, override=False,
                           test=["sqllogic:*:sdb/a.test", "duck:*"], exclude=["duck:duckdb:duck/d.test"])
    assert cli.build_units(ctx, args, ["sqllogic", "duck"], []) == []
    assert sorted(uid for uid, _ in ctx.skips) == ["duck:duckdb:duck/c.test", "sqllogic:pg-wire-extended:sdb/a.test",
                                                   "sqllogic:pg-wire-simple:sdb/a.test"]
    skips = [(uid, None) for uid in ("duck:duckdb:duck/c.test", "duck:duckdb:duck/d.test",
                                     "sqllogic:pg-wire-simple:sdb/b.test")]
    diff = cli.ChangedTests(["tests/sqllogic/duck/c.test"], True)
    assert [uid for uid, _ in cli.changed_skips(skips, diff, False, {"duck"})] == [
        "duck:duckdb:duck/c.test", "sqllogic:pg-wire-simple:sdb/b.test"]
    assert [uid for uid, _ in cli.changed_skips(skips, diff, True, set())] == ["duck:duckdb:duck/c.test"]


@pytest.mark.parametrize("postgres,duck,expected", [
    (None, None, ""), ("changed", None, "--postgres changed --changed origin/main"),
    ("all", None, "--postgres all"), (None, "all", "--duck all"),
    ("changed", "changed", "--postgres changed --duck changed --changed origin/main"),
    ("all", "changed", "--postgres all --duck changed --changed origin/main")])
def test_select_suites_adds_the_reference_validation(capsys, postgres, duck, expected):
    ci.cmd_select_suites(SimpleNamespace(corpus=False, pg_regress=False, es_regress=False, everything=True, iresearch=False,
                                         re2=False, croaring=False, sqlsmith=False, postgres=postgres,
                                         duck=duck))
    assert capsys.readouterr().out.strip() == expected


@pytest.mark.parametrize("croaring", [False, True])
def test_select_suites_runs_the_croaring_tests_a_diff_opens(capsys, croaring):
    ci.cmd_select_suites(SimpleNamespace(corpus=False, pg_regress=False, es_regress=False, everything=False, iresearch=False,
                                         re2=False, croaring=croaring, sqlsmith=False, postgres=None,
                                         duck=None))
    assert ("--suite croaring" in capsys.readouterr().out) is croaring


@pytest.mark.parametrize("sqlsmith", [False, True])
def test_select_suites_fuzzes_with_sqlsmith_when_the_engine_changes(capsys, sqlsmith):
    ci.cmd_select_suites(SimpleNamespace(corpus=False, pg_regress=False, es_regress=False, everything=False, iresearch=False,
                                         re2=False, croaring=False, sqlsmith=sqlsmith, postgres=None, duck=None))
    base = "--suite sqllogic --suite recovery --suite cancellation --suite gtest --suite drivers --suite stress"
    assert capsys.readouterr().out.strip() == base + (" --suite sqlsmith" if sqlsmith else "")


def test_croaring_uses_gtest_filters_and_runs_in_its_data_directory(monkeypatch, tmp_path):
    binary = tmp_path / "bin" / "serenedb"
    binary.parent.mkdir()
    binary.touch()
    ctx = SimpleNamespace(
        root=tmp_path, build=SimpleNamespace(gtests=True, bin=lambda name: binary.parent / name),
        timing=Timing(), config=SimpleNamespace(slowdown=1.0), timeout_floor=180.0, skips=[], base_env={})
    monkeypatch.setattr(gtest, "list_tests", lambda *_: ["Croaring_cpp_unit.iterator", "Croaring_threads_unit.example"])
    skips = [SimpleNamespace(pattern="gtest:croaring-tests:Croaring_threads_unit.*", kind="issue", reason="flaky")]
    [unit] = gtest.croaring_units(ctx, None, skips)
    assert [uid for uid, _ in ctx.skips] == ["gtest:croaring-tests:Croaring_threads_unit.example"]
    assert unit.fixtures == ("svc:resources/croaring",)

    def run(argv, *, cwd, log, env):
        assert argv == [str(binary), "croaring-test", "--gtest_filter=Croaring_cpp_unit.iterator"]
        assert cwd == tmp_path / "third_party" / "croaring"
        log.write_text("[ RUN      ] Croaring_cpp_unit.iterator\n[       OK ] Croaring_cpp_unit.iterator (10 ms)\n")
        return SimpleNamespace(stuck=False, returncode=0)

    result = unit.run(SimpleNamespace(dir=tmp_path, exec=run, env={}, outcome=lambda *a, **k: scheduler.Outcome(PASSED)))
    assert result.members == {"gtest:croaring-tests:Croaring_cpp_unit.iterator": (PASSED, 0.01, "")}
    ctx.build.gtests = False
    assert gtest.croaring_units(ctx, None, skips) == []


def test_the_iresearch_gtests_read_the_test_resources_the_run_checks_out(monkeypatch, tmp_path):
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "serenedb").write_text("")
    ctx = SimpleNamespace(
        root=tmp_path, build=SimpleNamespace(gtests=True, bin=lambda name: tmp_path / "bin" / name),
        timing=Timing(), config=SimpleNamespace(slowdown=1.0), timeout_floor=180.0, skips=[], base_env={})
    listed = []
    monkeypatch.setattr(gtest, "list_tests", lambda command, args, env: listed.extend(args) or ["A.b"])
    [unit] = gtest.iresearch_units(ctx, None, [])
    assert listed[0] == f"--ires_resource_dir={tmp_path / 'tests' / 'resources' / 'iresearch'}"
    assert unit.fixtures == ("svc:resources/iresearch",)


def alive(pid):
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[-1].split()[0]
    except OSError:
        return False
    return state != "Z"


def wait_until(condition, timeout=60.0):
    deadline = time.monotonic() + timeout
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    return condition()


def run_unit(tmp_path, test, *args, **limits):
    return proc.run([sys.executable, "-c", test, *args], env=dict(os.environ), cwd=tmp_path,
                    log_path=tmp_path / "log.txt", stack_dir=tmp_path / "stacks", **limits)


def is_written(path):
    return path.exists() and path.stat().st_size > 0


SERVER_IN_ITS_OWN_SESSION = ("import subprocess, sys, time\n"
                             "server = subprocess.Popen(['sleep', '600'], start_new_session=True)\n"
                             "open(sys.argv[1], 'w').write(str(server.pid))\n"
                             "time.sleep(600)\n")

SERVER_THAT_GETS_ITS_SESSION_LATE = ("import os, sys, time\n"
                                     "from pathlib import Path\n"
                                     "pid_file, dumping, done = map(Path, sys.argv[1:])\n"
                                     "server = os.fork()\n"
                                     "if server:\n"
                                     "    pid_file.write_text(str(server))\n"
                                     "else:\n"
                                     "    while not dumping.exists():\n"
                                     "        time.sleep(0.01)\n"
                                     "    os.setsid()\n"
                                     "    done.touch()\n"
                                     "time.sleep(600)\n")


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="reads /proc")
def test_a_stuck_unit_dumps_and_kills_the_server_its_test_started_in_its_own_session(tmp_path):
    pid_file = tmp_path / "server.pid"
    result = run_unit(tmp_path, SERVER_IN_ITS_OWN_SESSION, pid_file, timeout=0.0,
                      stalled=lambda: 0.0 if is_written(pid_file) else 60.0)
    server = int(pid_file.read_text())
    assert result.stuck
    assert any(path.name.endswith(f"-{server}.txt") for path in result.stacks)
    assert wait_until(lambda: not alive(server))


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="reads /proc")
def test_a_stuck_unit_kills_a_server_that_gets_its_own_session_while_the_stacks_are_dumped(monkeypatch, tmp_path):
    pid_file, dumping, done = (tmp_path / name for name in ("server.pid", "dumping", "done"))

    def dump(pids, out_dir):
        dumping.touch()
        assert wait_until(done.exists)
        return []

    monkeypatch.setattr(proc, "dump_all_stacks", dump)
    result = run_unit(tmp_path, SERVER_THAT_GETS_ITS_SESSION_LATE, pid_file, dumping, done, timeout=0.0,
                      stalled=lambda: 0.0 if is_written(pid_file) else 60.0)
    server = int(pid_file.read_text())
    assert result.stuck
    assert wait_until(lambda: not alive(server))


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="reads /proc")
def test_a_cancelled_unit_kills_the_server_its_test_started_in_its_own_session(tmp_path):
    pid_file = tmp_path / "server.pid"
    result = run_unit(tmp_path, SERVER_IN_ITS_OWN_SESSION, pid_file, timeout=60.0,
                      cancelled=lambda: is_written(pid_file))
    server = int(pid_file.read_text())
    assert not result.stuck
    assert wait_until(lambda: not alive(server))


def test_every_image_a_test_can_start_is_listed_once(capsys):
    ci.main(["images"])
    listed = capsys.readouterr().out.split()
    named = {image for name, image in vars(services).items() if name.endswith("_IMAGE")}
    assert named | {ci.image_name()} <= set(listed) and len(listed) == len(set(listed))
    assert sorted(image.split(":")[0] for image in listed if "serenedb-test-" in image) == [
        f"serenedb/serenedb-test-{fixture}" for fixture in ("kev", "ollama", "postgres")]


def test_the_shard_count_follows_the_work_whatever_box_built_the_config():
    count = partial(ci.shard_count, target_seconds=900.0, max_shards=64)
    assert [count(work) for work in (25208.0, 125543.0, 170038.0, 213144.0)] == [1, 5, 6, 8]
    assert count(0.0) == 1 and count(1e9) == 64


def test_the_shard_lists_of_a_build_become_the_runs_of_its_test_jobs(capsys):
    def shards(count, check=""):
        prefix = f"{check}-" if check else ""
        return [{"spec": f"{i}/{count}", "name": f"{prefix}{i}of{count}", "plan": f"p{check}",
                 "check": check} for i in range(1, count + 1)]

    ci.main(["runs", json.dumps(shards(2)), json.dumps(shards(1, "biglake"))])
    printed = dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())
    assert json.loads(printed["shards"]) == ["1of2", "2of2", "biglake-1of1"]
    assert json.loads(printed["runs"]) == {
        "1of2": {"spec": "1/2", "plan": "p", "check": ""}, "2of2": {"spec": "2/2", "plan": "p", "check": ""},
        "biglake-1of1": {"spec": "1/1", "plan": "pbiglake", "check": "biglake"}}


def test_a_unit_without_timings_costs_what_its_kind_takes_and_keeps_the_default_timeout():
    slow = {f"recovery:recovery/r{i}.test_slow": 6.0 for i in range(TYPICAL_MIN_UNITS)}
    few = {f"sqllogic:pg-wire-simple:sdb/s{i}.test": 0.5 for i in range(TYPICAL_MIN_UNITS - 1)}
    ctx = SimpleNamespace(timing=Timing(slow | few, {"recovery:recovery/prior.test_slow": 30.0}),
                          timeout_floor=900.0, config=SimpleNamespace(slowdown=12.0))
    assert plan(ctx, "recovery:recovery/new.test_slow", 60.0) == (6.0, 7200.0)
    assert plan(ctx, "recovery:recovery/new.test", 10.0) == (120.0, 1200.0)
    assert plan(ctx, "sqllogic:pg-wire-simple:sdb/new.test", 2.0) == (24.0, 900.0)
    assert plan(ctx, "recovery:recovery/prior.test_slow", 60.0) == (30.0, 900.0)
    assert plan(ctx, "recovery:recovery/r0.test_slow", 60.0) == (6.0, 900.0)


def test_timing_learns_main_or_a_calibration_pr():
    main = "40278761535-1-dev-x86_64-1of3.parquet"
    pr = "40278761535-1-pr1880-dev-x86_64-1of3.parquet"
    other = "40278761535-1-pr1932-dev-x86_64-1of3.parquet"

    def learns(pr_number):
        return [ci._learns_from(name, SimpleNamespace(pr=pr_number)) for name in (main, pr, other)]

    assert learns("") == [True, False, False]
    assert learns("1880") == [False, True, False]


def test_only_the_dead_local_runs_of_this_host_lose_their_docker_objects():
    owners = ["local-box-11", "local-box-11", "local-box-12", "local-box-2-13", "local-other-14",
              "ci-runner", "local-box-x", "none"]
    assert cli.dead_local_owners(owners, "box", alive=lambda pid: pid == 12) == ["local-box-11"]
    assert cli.dead_local_owners(owners, "box-2", alive=lambda pid: False) == ["local-box-2-13"]


def test_a_config_s_sqllogic_skip_keeps_its_file_out_of_the_cancellation_unit(tmp_path):
    for rel in ("sdb/duck/a.test", "sdb/duck/b.test"):
        path = tmp_path / "tests" / "sqllogic" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("query I\nSELECT 1\n----\n1\n")
    skips = [Skip("sqllogic:*:sdb/duck/a.test", "slow", "takes long under msan"),
             Skip("sqllogic:pg-wire-extended:sdb/duck/b.test", "issue", "fails on the extended protocol")]
    files = fuzz._cancellable_files(SimpleNamespace(root=tmp_path))
    assert files == ["sdb/duck/a.test", "sdb/duck/b.test"]
    assert fuzz.cancellation_files(files, skips, "pg-wire-simple") == ["sdb/duck/b.test"]
    assert fuzz.cancellation_files(files, skips, "pg-wire-extended") == []
    ctx = SimpleNamespace(root=tmp_path, timeout_floor=180.0, config=SimpleNamespace(slowdown=1.0))
    units = fuzz.cancellation_units(ctx, SimpleNamespace(fuzz_seconds=60), skips)
    assert [u.id for u in units] == ["cancellation:pg-wire-simple"]
