import csv
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import ci  # noqa: E402
import report  # noqa: E402
from testlib.bench import api, box, pgwire, render, runner, stats  # noqa: E402
from testlib.suites import bench  # noqa: E402


def noisy(values, spread, seed):
    rng = random.Random(seed)
    return [v * (1 + rng.uniform(-spread, spread)) for v in values]


def test_the_same_timings_are_the_same():
    base = noisy([0.010] * 20, 0.02, 1)
    head = noisy([0.010] * 20, 0.02, 2)
    assert stats.compare(base, head).verdict == "same"


def test_a_clear_slowdown_is_slower_with_an_interval_around_it():
    base = noisy([0.010] * 20, 0.02, 3)
    head = noisy([0.012] * 20, 0.02, 4)
    c = stats.compare(base, head)
    assert c.verdict == "slower"
    assert 1.15 < c.ratio < 1.25 and c.lo > 1.03 and c.hi > c.ratio > c.lo


def test_a_clear_speedup_is_faster_and_a_larger_index_is_larger():
    assert stats.compare(noisy([1.0] * 20, 0.02, 5), noisy([0.8] * 20, 0.02, 6)).verdict == "faster"
    assert stats.compare([100e6] * 20, [120e6] * 20, "size").verdict == "larger"


def test_a_small_change_with_a_tight_interval_is_the_same():
    c = stats.compare(noisy([1.0] * 30, 0.005, 7), noisy([1.035] * 30, 0.005, 8))
    assert c.verdict == "same" and c.p < 0.01


def test_a_change_the_rounds_cannot_pin_down_is_noisy():
    base = [1.0, 1.3, 0.8, 1.2, 0.9]
    head = [1.2, 1.0, 1.1, 1.5, 1.0]
    assert stats.compare(base, head).verdict == "noisy"


def test_one_sample_needs_a_large_and_absolute_change():
    assert stats.compare([60.0], [75.0]).verdict == "slower"
    assert stats.compare([2.0], [3.0]).verdict == "same"
    assert stats.compare([60.0], [63.0]).verdict == "same"
    assert stats.compare([100e6], [110e6], "size").verdict == "larger"


def test_a_quality_metric_compares_the_difference():
    assert stats.compare([0.95] * 3, [0.935] * 3, "quality").verdict == "worse"
    assert stats.compare([0.942] * 3, [0.948] * 3, "quality").verdict == "same"


def test_the_signed_rank_test_is_exact_for_few_pairs_and_approximate_with_ties():
    assert stats.signed_rank_p([0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]) == pytest.approx(2 / 256)
    assert stats.signed_rank_p([0.1, -0.2, 0.3, -0.4, 0.5, -0.6]) == pytest.approx(54 / 64)
    assert 0.005 < stats.signed_rank_p([0.1] * 3 + [0.2, 0.3, 0.4, 0.5, 0.6]) < 0.02
    assert stats.signed_rank_p([]) == 1.0


def test_confirmation_follows_the_changes_beyond_the_noise():
    assert stats.needs_confirmation(stats.compare([1.0] * 5, [1.1] * 5))
    assert not stats.needs_confirmation(stats.compare([1.0] * 5, [1.01] * 5))
    assert not stats.needs_confirmation(stats.compare([1.0], [1.5]))


def test_statements_split_outside_strings_and_comments():
    text = "SELECT 'a;b' AS x; -- c; d\nSELECT \"e;f\";\n\nSELECT 'it''s';"
    assert api.split_statements(text) == ["SELECT 'a;b' AS x", 'SELECT "e;f"', "SELECT 'it''s'"]


def test_the_comment_above_a_statement_names_its_case():
    cases = api.parse_cases(
        "-- notes about the file\n-- more notes\n-- Q01 task=count freq=hi (two words)\nSELECT 1;\n\n"
        "-- Q02 check=count\nSET a = 1;\nSET b = 2;\nSELECT 2;\n")
    assert [c.id for c in cases] == ["Q01", "Q02"]
    assert cases[0].tags == {"task": "count", "freq": "hi"} and cases[0].check == "sorted"
    assert cases[1].setup == ("SET a = 1", "SET b = 2") and cases[1].sql == "SELECT 2"
    assert cases[1].check == "count"


@pytest.mark.parametrize("text, error", [
    ("SELECT 1;\n-- Q01\nSELECT 2;", "before the first case"),
    ("-- Q01\nSELECT 1;\n-- Q01\nSELECT 2;", "defined twice"),
    ("-- Q01 check=maybe\nSELECT 1;", "check=maybe"),
])
def test_a_broken_queries_file_is_refused(text, error):
    with pytest.raises(ValueError, match=error):
        api.parse_cases(text)


def test_placeholders_need_a_value():
    assert api.substitute("read_parquet({{files}})", {"files": "['a']"}) == "read_parquet(['a'])"
    with pytest.raises(KeyError):
        api.substitute("{{missing}}", {})


def test_the_digest_ignores_row_order_and_float_noise_unless_asked():
    columns = [("a", 23), ("b", 701)]
    one = pgwire.Result(columns, [(b"1", b"0.1000000000001"), (b"2", None)], "SELECT 2")
    two = pgwire.Result(columns, [(b"2", None), (b"1", b"0.1")], "SELECT 2")
    assert api.digest(one, "sorted") == api.digest(two, "sorted")
    assert api.digest(one, "ordered") != api.digest(two, "ordered")
    assert api.digest(one, "count") == "2"
    assert api.digest(one, "none") is None


class FakeInstance:
    def __init__(self, timings, failures, digests, setup):
        self.timings = timings
        self.failures = failures
        self.digests = digests
        self.setup = setup
        self.calls = {}
        self.pid = os.getpid()

    def prepare(self, case):
        pass

    def run(self, case):
        n = self.calls[case.id] = self.calls.get(case.id, 0) + 1
        if case.id in self.failures:
            raise pgwire.QueryError({"M": self.failures[case.id]})
        timing = self.timings[case.id] * (1 + 0.004 * ((n * 7919) % 5 - 2))
        return api.Outcome(self.digests.get(case.id, "same rows"), {"time": timing})

    def explain(self, case):
        return f"plan of {case.id} with 10 rows"

    def alive(self):
        return True

    def reset(self):
        pass

    def log(self):
        return ""

    def close(self):
        return ("exit", 0)


class FakeBenchmark(api.Benchmark):
    name = "fake"
    scales = {"ci": None}

    def __init__(self, sides):
        super().__init__(ROOT, ROOT)
        self.sides = sides

    def cases(self, side):
        return [api.Case(i, sql=sql) for i, sql in self.sides[side.name]["cases"]]

    def open(self, env, side):
        spec = self.sides[side.name]
        return FakeInstance(spec["timings"], spec.get("failures", {}), spec.get("digests", {}),
                            {"load": {"time": spec.get("load", 30.0)}, "size": {"size": 1 << 30}})


def run_fake(tmp_path, monkeypatch, base, head, opts=None):
    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 0.0)
    sides = [api.Side("base", None, ROOT), api.Side("head", None, ROOT)]
    fake = FakeBenchmark({"base": base, "head": head})
    env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path / "data", work=tmp_path / "work",
                  prep=None, log=lambda msg: None)
    out = tmp_path / "bench" / "fake"
    result = runner.run_benchmark(env, fake, sides, lambda case_id: True,
                                  opts or runner.Options(pairs=5, max_pairs=20, budget=60), out, {})
    return result, {(r["case"], r["metric"]): r for r in result.rows}


def test_a_paired_run_finds_the_slower_case_and_the_broken_one(tmp_path, monkeypatch):
    cases = [("Q1", "SELECT 1"), ("Q2", "SELECT 2"), ("Q3", "SELECT 3"), ("Q4", "SELECT 4")]
    base = {"cases": cases, "timings": {"Q1": 0.01, "Q2": 0.02, "Q3": 0.03, "Q4": 0.04}}
    head = {"cases": cases, "timings": {"Q1": 0.01, "Q2": 0.03, "Q3": 0.03, "Q4": 0.04},
            "failures": {"Q4": "boom"}, "digests": {"Q3": "other rows"}, "load": 90.0}
    result, rows = run_fake(tmp_path, monkeypatch, base, head)
    assert rows[("Q1", "time")]["verdict"] == "same"
    assert rows[("Q2", "time")]["verdict"] == "slower" and rows[("Q2", "time")]["ratio"] == pytest.approx(1.5, 0.02)
    assert rows[("Q3", "time")]["results"] == "differ"
    assert rows[("Q4", "time")]["status"] == "error" and rows[("Q4", "time")]["error"] == "boom"
    assert rows[("load", "time")]["verdict"] == "slower" and rows[("size", "size")]["verdict"] == "same"
    assert result.broken == ["Q4: boom"]
    assert (tmp_path / "bench" / "fake" / "samples.jsonl").stat().st_size > 0
    meta = json.loads((tmp_path / "bench" / "fake" / "info.json").read_text())
    assert meta["sides"] == ["base", "head"] and max(map(int, meta["rounds"])) > 5


def test_cases_that_only_one_side_defines_or_that_changed_are_named(tmp_path, monkeypatch):
    base = {"cases": [("Q1", "SELECT 1"), ("Q2", "SELECT 2"), ("Q3", "SELECT 3")],
            "timings": {"Q1": 0.01, "Q2": 0.01, "Q3": 0.01}}
    head = {"cases": [("Q1", "SELECT 1"), ("Q2", "SELECT 2 + 0"), ("Q4", "SELECT 4")],
            "timings": {"Q1": 0.01, "Q2": 0.01, "Q4": 0.01}}
    _, rows = run_fake(tmp_path, monkeypatch, base, head)
    assert rows[("Q2", "time")]["status"] == "redefined"
    assert rows[("Q3", "time")]["status"] == "gone" and rows[("Q4", "time")]["status"] == "new"
    assert rows[("Q4", "time")]["n"] == 0


def test_a_single_build_is_measured_alone(tmp_path, monkeypatch):
    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 0.0)
    fake = FakeBenchmark({"head": {"cases": [("Q1", "SELECT 1")], "timings": {"Q1": 0.02}}})
    env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path, work=tmp_path / "work", prep=None,
                  log=lambda msg: None)
    result = runner.run_benchmark(env, fake, [api.Side("head", None, ROOT)], lambda case_id: True,
                                  runner.Options(pairs=3), tmp_path / "out", {})
    row = next(r for r in result.rows if r["case"] == "Q1")
    assert row["head"] == pytest.approx(0.02, 0.02) and row["n"] == 3 and row["verdict"] == ""


def test_each_side_loads_after_the_caches_are_dropped(tmp_path, monkeypatch):
    events = []
    data = tmp_path / "input.bin"
    data.write_bytes(b"x" * 4096)

    class WithInputs(FakeBenchmark):
        def inputs(self, env):
            return (data,)

        def open(self, env, side):
            events.append(("open", side.name))
            return super().open(env, side)

    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 0.0)
    monkeypatch.setattr(box, "evict", lambda paths: events.append(("evict", tuple(paths))))
    spec = {"cases": [("Q1", "SELECT 1")], "timings": {"Q1": 0.01}}

    def run(drop_caches, dropped=""):
        events.clear()
        monkeypatch.setattr(box, "drop_page_cache", lambda: events.append(("drop",)) or dropped)
        fake = WithInputs({"base": spec, "head": spec})
        env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path / "data",
                      work=tmp_path / "work", prep=None, log=lambda msg: None)
        result = runner.run_benchmark(env, fake, [api.Side("base", None, ROOT), api.Side("head", None, ROOT)],
                                      lambda case_id: True, runner.Options(pairs=3, drop_caches=drop_caches),
                                      tmp_path / "bench" / "fake", {})
        return events[:], [note for note in result.meta["notes"] if "page cache" in note]

    evicted = ("evict", (data,))
    assert run(False) == ([evicted, ("open", "base"), evicted, ("open", "head")], [])
    assert run(True) == ([("drop",), ("open", "base"), ("drop",), ("open", "head")], [])
    assert run(True, "denied") == ([("drop",), evicted, ("open", "base"), ("drop",), evicted, ("open", "head")],
                                   ["the page cache was not dropped (denied): only the inputs were evicted"])


def test_the_page_cache_is_dropped_directly_or_through_a_privileged_container(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(box.os, "sync", lambda: calls.append("sync"))
    monkeypatch.setattr(box, "DROP_CACHES", tmp_path / "drop_caches")
    assert box.drop_page_cache() == "" and (tmp_path / "drop_caches").read_text() == "3\n"
    monkeypatch.setattr(box, "DROP_CACHES", tmp_path / "missing" / "drop_caches")
    monkeypatch.setenv("SDB_DOCKER_OWNER", "ci-runner")
    monkeypatch.setattr(box.subprocess, "run", lambda cmd, **kw: calls.append(cmd) or
                        subprocess.CompletedProcess(cmd, 1, "", "privileged mode is disabled\n"))
    assert box.drop_page_cache() == "privileged mode is disabled"
    assert calls[-1][:6] == ["docker", "run", "--rm", "--privileged", "--label", "serenedb.owner=ci-runner"]
    assert calls[-1][-1] == f"sync && echo 3 > {tmp_path / 'missing' / 'drop_caches'}"
    assert calls.count("sync") == 2


class Reloading(FakeBenchmark):
    def __init__(self, sides):
        super().__init__(sides)
        self.opened = []
        self.instances = []

    def open(self, env, side):
        load = 1 + sum(1 for name, _ in self.opened if name == side.name)
        self.opened.append((side.name, load))
        spec = self.sides[side.name]
        timings = spec["timings"][min(load, len(spec["timings"])) - 1]
        inst = FakeInstance(timings, {}, {}, {"load": {"time": spec["load"][load - 1]}, "size": {"size": 1 << 30}})
        self.instances.append((side.name, load, inst))
        return inst


def run_reloading(tmp_path, monkeypatch, fake, reuse=False, **opts):
    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 0.0)
    env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path / "data", work=tmp_path / "work",
                  prep=None, log=lambda msg: None, reuse=reuse)
    result = runner.run_benchmark(env, fake, [api.Side("base", None, ROOT), api.Side("head", None, ROOT)],
                                  lambda case_id: True, runner.Options(pairs=5, max_pairs=20, budget=60, **opts),
                                  tmp_path / "bench" / "fake", {})
    return result, {(r["case"], r["metric"]): r for r in result.rows}


def test_a_verdict_stands_only_when_a_fresh_load_repeats_it(tmp_path, monkeypatch):
    cases = [("Q1", "SELECT 1"), ("Q2", "SELECT 2"), ("Q3", "SELECT 3")]
    fake = Reloading({
        "base": {"cases": cases, "timings": [{"Q1": 0.01, "Q2": 0.02, "Q3": 0.03}], "load": [30.0, 30.0]},
        "head": {"cases": cases, "timings": [{"Q1": 0.02, "Q2": 0.03, "Q3": 0.03}, {"Q1": 0.01, "Q2": 0.03, "Q3": 0.03}],
                 "load": [90.0, 31.0]},
    })
    result, rows = run_reloading(tmp_path, monkeypatch, fake)
    assert fake.opened == [("base", 1), ("head", 1), ("head", 2), ("base", 2)]
    seen = [(rows[k]["verdict"], rows[k]["first"], rows[k]["again"], rows[k]["loads"])
            for k in (("Q1", "time"), ("Q2", "time"), ("Q3", "time"), ("load", "time"))]
    assert seen == [("unclear", "slower", "same", 2), ("slower", "slower", "slower", 2), ("same", "same", "", 1),
                    ("unclear", "slower", "same", 2)]
    assert {i for name, load, inst in fake.instances if load == 2 for i in inst.calls} == {"Q1", "Q2"}
    assert result.meta["loads"] == 2 and len(result.meta["reload_rounds"]) == 1
    assert render.what(rows[("Q1", "time")]).startswith("unclear: slower, then same (")
    assert render.what(rows[("Q2", "time")]).startswith("slower, again on a fresh load (+50.")
    out = bench.outcome("fake", result)
    assert out.status == "failed" and out.signature == "bench: fake slower, unclear"
    assert out.detail.startswith("Q2 slower +50.")
    samples = [json.loads(line) for line in (tmp_path / "bench" / "fake" / "samples.jsonl").read_text().splitlines()]
    assert {s["load"] for s in samples if s["case"] == "Q2"} == {1, 2} and {s["load"] for s in samples
                                                                         if s["case"] == "Q3"} == {1}
    text = render.write(tmp_path / "bench", {"head": {"label": "abc"}, "base": {"label": "def"}, "box": {}})
    assert "📉 **fake** (ci): 1 slower, 0 faster, 2 same, 2 unclear" in text
    assert "3 checked on a fresh load" in text


def test_without_reloads_or_with_reused_data_the_first_load_decides(tmp_path, monkeypatch):
    cases = [("Q1", "SELECT 1")]
    spec = {"base": {"cases": cases, "timings": [{"Q1": 0.01}], "load": [30.0] * 3},
            "head": {"cases": cases, "timings": [{"Q1": 0.02}, {"Q1": 0.01}], "load": [30.0] * 3}}
    fake = Reloading(spec)
    _, rows = run_reloading(tmp_path, monkeypatch, fake, reloads=0)
    assert len(fake.opened) == 2 and rows[("Q1", "time")]["verdict"] == "slower"
    fake = Reloading(spec)
    result, rows = run_reloading(tmp_path, monkeypatch, fake, reuse=True)
    assert len(fake.opened) == 2 and rows[("Q1", "time")]["verdict"] == "slower"
    assert "no verdict was checked on a fresh load: the run reuses loaded data" in result.meta["notes"]
    fake = Reloading({**spec, "head": {**spec["head"], "timings": [{"Q1": 0.02}]}})
    _, rows = run_reloading(tmp_path, monkeypatch, fake, reloads=2)
    assert fake.opened == [("base", 1), ("head", 1), ("head", 2), ("base", 2), ("base", 3), ("head", 3)]
    assert rows[("Q1", "time")]["verdict"] == "slower" and rows[("Q1", "time")]["loads"] == 3


def test_a_regression_or_a_case_the_runs_cannot_settle_fails_the_suite():
    def row(case, verdict, results="", ratio=1.2):
        return {"case": case, "verdict": verdict, "status": "", "results": results, "base": 1.0, "ratio": ratio}

    def outcome(*rows):
        return bench.outcome("fake", runner.Report(list(rows), {}))

    assert outcome(row("Q1", "same"), row("Q2", "faster", ratio=0.8), row("Q3", "same", "differ")).status == "passed"
    for verdict in ("slower", "larger", "worse", "unclear", "noisy"):
        failed = outcome(row("Q1", "same"), row("Q2", verdict))
        assert failed.status == "failed" and failed.signature == f"bench: fake {verdict}"
        assert failed.detail.startswith(f"Q2 {verdict} +20.0% (")


def test_the_report_lists_changes_first_and_the_csv_every_case(tmp_path, monkeypatch):
    cases = [("Q1", "SELECT 1"), ("Q2", "SELECT count(*) FROM t WHERE x | y")]
    base = {"cases": cases, "timings": {"Q1": 0.01, "Q2": 0.02}}
    head = {"cases": cases, "timings": {"Q1": 0.01, "Q2": 0.04}}
    run_fake(tmp_path, monkeypatch, base, head)
    info = {"head": {"label": "abc", "args": ["--cpu_threads=4"]}, "base": {"label": "def"},
            "box": {"host": "box", "cpu": "cpu", "cpus": 8, "governor": "powersave"}, "repro": "scripts/ci/test.py"}
    text = render.write(tmp_path / "bench", info)
    assert "`abc` `--cpu_threads=4` vs `def`" in text and "governor powersave" in text
    assert "1 slower, 0 faster" in text
    table = [line for line in text.splitlines() if line.startswith("| fake")]
    assert len(table) == 1 and "Q2" in table[0] and "x \\| y" in table[0] and "+100.0%" in table[0]
    with open(tmp_path / "bench" / "diff.csv") as fh:
        rows = list(csv.DictReader(fh))
    assert {r["case"] for r in rows} == {"Q1", "Q2", "load", "size"}
    assert next(r for r in rows if r["case"] == "Q2")["verdict"] == "slower"
    diff = (tmp_path / "bench" / "diff.md").read_text()
    assert diff.startswith("# Benchmarks · `abc`")
    changes = [line for line in diff.split("## Changes")[1].split("## fake (ci)")[0].splitlines()
               if line.startswith("| fake")]
    assert len(changes) == 1 and changes[0].startswith("| fake | Q2 | `SELECT count(*) FROM t WHERE x \\| y` |")
    every = [line for line in diff.split("## fake (ci)")[1].split("## Reproduce")[0].splitlines()
             if line.startswith("| ") and not line.startswith(("| case", "| ---"))]
    assert [line.removeprefix("| ").split()[0] for line in every] == ["load", "size", "Q1", "Q2"]


def test_a_benchmark_whose_baseline_cannot_run_reports_measurements_not_verdicts(tmp_path, monkeypatch):
    class HeadOnly(FakeBenchmark):
        def open(self, env, side):
            if side.name == "base":
                raise api.Unsupported("the baseline has no tools")
            return super().open(env, side)

    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 0.0)
    cases = [("Q1", "SELECT 1")]
    fake = HeadOnly({"base": {"cases": cases, "timings": {"Q1": 0.01}},
                     "head": {"cases": cases, "timings": {"Q1": 0.02}}})
    env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path, work=tmp_path / "work",
                  prep=None, log=lambda msg: None)
    result = runner.run_benchmark(env, fake, [api.Side("base", None, ROOT), api.Side("head", None, ROOT)],
                                  lambda case_id: True, runner.Options(pairs=3), tmp_path / "bench" / "fake", {})
    assert result.meta["sides"] == ["head"] and "base skipped: the baseline has no tools" in result.meta["notes"]
    text = render.write(tmp_path / "bench", {"head": {"label": "abc"}, "base": {"label": "def"}, "box": {}})
    assert "1 cases measured" in text and "same" not in text.split("\n")[2]
    assert all(render.flag(r) == "" for r in result.rows)
    diff = (tmp_path / "bench" / "diff.md").read_text()
    assert "## Changes" not in diff and "## fake (ci)\n\n| case | query | median | n | notes |" in diff


def test_the_ci_report_carries_the_benchmark_section(tmp_path, monkeypatch):
    cases = [("Q1", "SELECT 1")]
    run_fake(tmp_path, monkeypatch, {"cases": cases, "timings": {"Q1": 0.01}},
             {"cases": cases, "timings": {"Q1": 0.02}})
    render.write(tmp_path / "bench", {"head": {"label": "abc"}, "base": {"label": "def"}, "box": {}})
    benches = report.load_bench(tmp_path)
    body, summary = report.build_report([], [], {}, "https://example.com/runs/7", bench=benches)
    assert "**Benchmarks** · `abc` vs `def`" in body and "-n results-bench-linux-amd64" in body
    assert [r["case"] for r in summary["bench"][0]["changes"]] == ["Q1"]
    assert report.run_options({"LOCATION": "linux-amd64", "BUILD_CONFIG": '{"BENCH": "all"}'}) == "benchmarks"
    assert report.run_options({"LOCATION": "linux-amd64", "BUILD_CONFIG":
                               '{"BENCH": "searchbench vectorbench", "BENCH_SCALE": "large"}'}) == (
        "benchmarks searchbench vectorbench large")
    assert report.run_options({"LOCATION": "linux-amd64", "BUILD_CONFIG": '{"BENCH": "", "BENCH_SCALE": "ci"}'}) == (
        "default")
    assert report.run_options({"LOCATION": "bench-only", "BUILD_CONFIG": '{"BENCH": "all"}'}) == "benchmarks only"
    assert report.run_options({"LOCATION": "bench-only", "BUILD_CONFIG": '{"BENCH": "clickbench"}'}) == (
        "benchmarks clickbench only")
    assert report.bench_warnings(benches) == ["fake: 1 worse (Q1 slower +100.0%)"]
    benches[0]["metas"][0]["fatal"] = "head: serened died during Q1"
    assert report.bench_warnings(benches) == ["fake: head: serened died during Q1"]


def test_every_shipped_benchmark_loads_and_parses_its_cases():
    head = api.Side("head", None, ROOT)
    found = {b.name: b for b in bench.discover(ROOT)}
    assert {"clickbench", "searchbench", "search-benchmark-game", "vectorbench"} <= found.keys()
    counts = {name: len(b.cases(head)) for name, b in found.items()}
    assert counts["clickbench"] == 43 and counts["searchbench"] == 92 and counts["vectorbench"] >= 3
    assert counts["search-benchmark-game"] > 3 * 10
    assert all(c.title for b in found.values() for c in b.cases(head))
    game = {c.id: c.title for c in found["search-benchmark-game"].cases(head)}
    assert game["count/two-phase-critic"] == '1 query: +"the who" +uk'
    assert game["top_100/bool_and"].startswith('20 queries: +"griffith observatory" +the · ')
    for b in found.values():
        assert b.default_scale in b.scales and set(b.cost) == set(b.scales) == set(b.disk_gb)
        assert not b.large_scale or b.large_scale in b.scales
        if isinstance(b, api.SqlBenchmark):
            for _, files in b.phases:
                for name in files:
                    assert (b.dir / name).is_file()


def test_the_large_scale_is_each_benchmarks_own():
    found = {b.name: b for b in bench.discover(ROOT)}
    scale = {name: bench.scale_for(SimpleNamespace(bench_scale=["large"]), b) for name, b in found.items()}
    assert scale["searchbench"] == "1b" and scale["clickbench"] == "full" and scale["vectorbench"] == "10m"
    assert scale["search-benchmark-game"] == "ci"
    pinned = SimpleNamespace(bench_scale=["large", "searchbench=smoke"])
    assert bench.scale_for(pinned, found["searchbench"]) == "smoke"
    assert bench.scale_for(pinned, found["clickbench"]) == "full"
    with pytest.raises(SystemExit, match="no scale 'huge'"):
        bench.scale_for(SimpleNamespace(bench_scale=["huge"]), found["clickbench"])


def test_the_trigger_offers_a_box_per_benchmark():
    workflow = (ROOT / ".github" / "workflows" / "pr-build-trigger.yml").read_text()
    listed = next(line.split(":", 1)[1].split() for line in workflow.splitlines()
                  if line.strip().startswith("BENCHMARKS:"))
    assert sorted(listed) == sorted(b.name for b in bench.discover(ROOT))


def test_case_selection_takes_the_unit_or_its_cases():
    assert bench.selector("bench:clickbench", [])("Q01")
    assert bench.selector("bench:clickbench", ["bench:*"])("Q01")
    pick = bench.selector("bench:clickbench", ["bench:clickbench:Q2*"])
    assert pick("Q20") and not pick("Q01")


def _locked(tmp_path, mode, name, seconds):
    script = (f'python3 -c "import time; print(time.time())" > {tmp_path}/{name}.start; sleep {seconds}; '
              f'python3 -c "import time; print(time.time())" > {tmp_path}/{name}.end')
    return subprocess.Popen([str(ROOT / "scripts" / "ci" / "machine.sh"), mode, "bash", "-c", script],
                            env={**os.environ, "SDB_MACHINE_LOCKS": str(tmp_path / "locks")})


def _stamp(tmp_path, name, edge):
    return float((tmp_path / f"{name}.{edge}").read_text())


def test_a_benchmark_has_the_machine_to_itself_while_builds_and_tests_share_it(tmp_path):
    first = _locked(tmp_path, "shared", "build", 1.0)
    second = _locked(tmp_path, "shared", "test", 1.0)
    time.sleep(0.3)
    bench = _locked(tmp_path, "exclusive", "bench", 1.0)
    time.sleep(0.3)
    late = _locked(tmp_path, "shared", "late", 0.1)
    for p in (first, second, bench, late):
        assert p.wait(timeout=30) == 0
    assert abs(_stamp(tmp_path, "build", "start") - _stamp(tmp_path, "test", "start")) < 0.5
    assert _stamp(tmp_path, "bench", "start") >= max(_stamp(tmp_path, n, "end") for n in ("build", "test"))
    assert _stamp(tmp_path, "late", "start") >= _stamp(tmp_path, "bench", "end")


def test_benchmarks_build_as_the_release_does_with_frame_pointers():
    script = 'source scripts/ci/config.sh && sdb_config bench && echo "$BUILDMODE|$SDB_LTO|$SDB_DEV|$EXTRA_CMAKE_FLAGS"'
    res = subprocess.run(["bash", "-c", script], cwd=ROOT, capture_output=True, text=True, check=True)
    mode, lto, dev, extra = res.stdout.strip().split("|")
    assert (mode, lto, dev) == ("Release", "On", "Off")
    assert "-DSDB_FRAME_POINTERS=ON" in extra.split() and "-DSDB_REMAP_EXECUTABLE=OFF" in extra.split()
    assert api.REMAP in api.SqlBenchmark.server_args


def _git(cwd, *args):
    return subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True).stdout.strip()


def test_the_merge_base_builds_with_the_build_scripts_of_the_head(tmp_path):
    origin, work = tmp_path / "origin.git", tmp_path / "work"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(origin)], check=True)
    subprocess.run(["git", "clone", "-q", str(origin), str(work)], check=True, capture_output=True)
    for key, value in (("user.name", "t"), ("user.email", "t@t"), ("commit.gpgsign", "false")):
        _git(work, "config", key, value)
    build = work / "scripts" / "ci" / "build_bundle.sh"
    build.parent.mkdir(parents=True)

    def commit(version, source):
        build.write_text(f'#!/bin/bash\necho "scripts={version} source=$(cat source.txt) args=$*" > "$OUT"\n'
                         'echo "digest=$(git hash-object source.txt)" >> "$GITHUB_OUTPUT"\n')
        build.chmod(0o755)
        (work / "source.txt").write_text(source)
        _git(work, "add", "-A")
        _git(work, "commit", "-q", "-m", version)
        return _git(work, "rev-parse", "HEAD")

    base = commit("main", "merge base\n")
    _git(work, "push", "-q", "origin", "main")
    (work / "scripts" / "ci" / "build_base.sh").write_bytes((ROOT / "scripts" / "ci" / "build_base.sh").read_bytes())
    (work / "scripts" / "ci" / "build_base.sh").chmod(0o755)
    head = commit("pr", "pr\n")
    out, outputs = tmp_path / "built", tmp_path / "outputs"

    def build_base(ref):
        out.unlink(missing_ok=True)
        outputs.unlink(missing_ok=True)
        subprocess.run([str(work / "scripts" / "ci" / "build_base.sh"), ref, "bench", "--suite", "bench"], cwd=work,
                       env={**os.environ, "OUT": str(out), "GITHUB_OUTPUT": str(outputs), "WORKSPACE": str(work)},
                       check=True, capture_output=True)

    build_base("origin/main")
    assert out.read_text().strip() == "scripts=pr source=merge base args=bench --suite bench"
    base_digest = _git(work, "rev-parse", f"{base}:source.txt")
    assert outputs.read_text().splitlines() == [f"base={base}", f"base_digest={base_digest}"]
    assert _git(work, "rev-parse", "HEAD") == head and (work / "source.txt").read_text() == "pr\n"
    assert _git(work, "status", "--porcelain") == ""
    build_base(head)
    assert not out.exists() and outputs.read_text().splitlines() == [f"base={head}"]


def test_benchmark_definitions_are_no_build_input_but_their_tools_are():
    assert not ci._is_build_input("tests/bench/clickbench/queries.sql")
    assert not ci._is_build_input("tests/bench/search-benchmark-game/bench.py")
    assert not ci._is_build_input("tests/bench/README.md")
    assert not ci._is_build_input("scripts/ci/bench.sh")
    assert ci._is_build_input("tests/bench/search-benchmark-game/build_index.cpp")
    assert "bin/search-benchmark-game-query" in ci.BUNDLE_PATHS
