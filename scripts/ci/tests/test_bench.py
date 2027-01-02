import contextlib
import csv
import http.client
import json
import math
import os
import platform
import random
import re
import signal
import subprocess
import sys
import time
import urllib.error
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness"),
                str(ROOT / "tests" / "sqllogic"), str(ROOT / "tests" / "pg_regress")]

import ci  # noqa: E402
import report  # noqa: E402
from testlib import cli, proc, scheduler  # noqa: E402
from testlib.bench import api, box, pgwire, profile, published, render, runner, stats, tpc  # noqa: E402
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


class Upstream:
    def __init__(self, monkeypatch, tmp_path, files):
        self.files, self.fetched = files, []
        monkeypatch.setattr(api, "UPSTREAM_CACHE", tmp_path / "cache")
        monkeypatch.setattr(api.urllib.request, "urlopen", self.urlopen)

    def urlopen(self, url, timeout):
        self.fetched.append(url)
        return contextlib.nullcontext(SimpleNamespace(read=lambda: self.files[url].encode()))


def git(repo, *argv):
    return subprocess.run(["git", "-C", str(repo), *argv], capture_output=True, text=True, check=True).stdout.strip()


def test_a_side_reads_the_queries_its_own_revision_pins_once(tmp_path, monkeypatch):
    old, new = "a" * 40, "b" * 40
    up = Upstream(monkeypatch, tmp_path, {f"https://raw.githubusercontent.com/o/r/{old}/q.sql": "SELECT 1;",
                                          f"https://raw.githubusercontent.com/o/r/{new}/q.sql": "SELECT 2;"})
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    (repo / "queries.pin").write_text(f"o/r@{old}:q.sql\n")
    git(repo, "add", "queries.pin")
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "pin")
    base = api.Side("base", None, repo, rev=git(repo, "rev-parse", "HEAD"))
    (repo / "queries.pin").write_text(f"o/r@{new}:q.sql\n")
    head = api.Side("head", None, repo)
    assert [base.upstream(repo / "queries.pin"), head.upstream(repo / "queries.pin")] == ["SELECT 1;", "SELECT 2;"]
    assert head.upstream(repo / "queries.pin") == "SELECT 2;" and len(up.fetched) == 2
    (repo / "queries.pin").write_text("o/r@main:q.sql\n")
    with pytest.raises(ValueError, match="must name <owner>/<repo>@<40-digit commit>:<path>"):
        head.upstream(repo / "queries.pin")


def test_queries_are_fetched_again_unless_the_server_refuses_them(monkeypatch):
    answers, waits = [], []

    def urlopen(url, timeout):
        answer = answers.pop(0)
        if isinstance(answer, int):
            raise urllib.error.HTTPError(url, answer, "", None, None)
        if isinstance(answer, Exception):
            raise answer
        return contextlib.nullcontext(SimpleNamespace(read=lambda: answer))

    monkeypatch.setattr(api.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(api.time, "sleep", waits.append)
    answers[:] = [503, http.client.IncompleteRead(b"SEL"), b"SELECT 1;"]
    assert api.fetch_text("q.sql") == "SELECT 1;" and waits == [1, 2]
    waits.clear()
    answers[:] = [503, TimeoutError(), 429, 503, b"SELECT 1;"]
    with pytest.raises(urllib.error.HTTPError, match="503"):
        api.fetch_text("q.sql")
    assert waits == [1, 2, 4]
    waits.clear()
    answers[:] = [404, b"SELECT 1;"]
    with pytest.raises(urllib.error.HTTPError, match="404"):
        api.fetch_text("q.sql")
    assert not waits


def test_clickbench_and_searchbench_run_the_queries_their_repositories_publish(tmp_path, monkeypatch):
    found = {b.name: b for b in bench.discover(ROOT)}
    urls = {}
    for name in ("clickbench", "searchbench"):
        pin = api.UPSTREAM.fullmatch((ROOT / "tests" / "bench" / name / "queries.pin").read_text().strip())
        assert pin.group(3) == "serenedb/queries.sql", name
        urls[name] = api.UPSTREAM_URL.format(*pin.groups())
    Upstream(monkeypatch, tmp_path, {urls["clickbench"]: "SELECT COUNT(*) FROM hits;\n" + "".join(
                                         f"SELECT {i};\n" for i in range(2, 13)),
                                     urls["searchbench"]: "-- Q01 task=count\nSELECT 1;\n-- Q02 task=top_k\nSELECT 2;\n"})
    side = api.Side("head", None, ROOT)
    clickbench = found["clickbench"].cases(side)
    assert [(c.id, c.sql, c.check) for c in clickbench[:2]] == [("Q01", "SELECT COUNT(*) FROM hits", "sorted"),
                                                                ("Q02", "SELECT 2", "sorted")]
    assert (clickbench[-1].id, clickbench[-1].tags, clickbench[-1].check) == ("Q12", {"check": "count"}, "count")
    searchbench = found["searchbench"].cases(side)
    assert [(c.id, c.tags["task"], c.check) for c in searchbench] == [("Q01", "count", "sorted"),
                                                                      ("Q02", "top_k", "count")]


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


def test_each_side_loads_alone_and_both_restart_before_the_cases_run(tmp_path, monkeypatch):
    events = []

    class Pausing(FakeInstance):
        def pause(self):
            events.append(("pause", self.name))
            return ("exit", 0)

        def resume(self):
            events.append(("resume", self.name))

    class Alone(FakeBenchmark):
        def open(self, env, side):
            events.append(("open", side.name))
            inst = Pausing(self.sides[side.name]["timings"], {}, {}, {"load": {"time": 30.0}})
            inst.name = side.name
            return inst

    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 0.0)
    monkeypatch.setattr(box, "wait_quiet", lambda limit, threshold, log: events.append(("quiet",)) or
                        {"busy_cpus": 0.0, "waited_s": 0.0, "quiet": True})
    spec = {"cases": [("Q1", "SELECT 1")], "timings": {"Q1": 0.01}}
    fake = Alone({"base": spec, "head": spec})
    env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path / "data", work=tmp_path / "work",
                  prep=None, log=lambda msg: None)
    runner.run_benchmark(env, fake, [api.Side("base", None, ROOT), api.Side("head", None, ROOT)],
                         lambda case_id: True, runner.Options(pairs=3), tmp_path / "bench" / "fake", {})
    assert events[:9] == [("quiet",), ("open", "base"), ("pause", "base"), ("quiet",), ("open", "head"),
                          ("pause", "head"), ("resume", "base"), ("resume", "head"), ("quiet",)]


def test_once_a_wait_for_a_quiet_box_runs_out_the_rest_of_the_run_does_not_wait(tmp_path, monkeypatch):
    limits = []
    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 8.0)
    monkeypatch.setattr(box, "wait_quiet", lambda limit, threshold, log: limits.append(limit) or
                        {"busy_cpus": 8.0, "waited_s": limit, "quiet": False})
    spec = {"cases": [("Q1", "SELECT 1")], "timings": {"Q1": 0.01}}
    opts = runner.Options(pairs=3, quiet_s=600.0)
    for name in ("first", "second"):
        fake = FakeBenchmark({"base": spec, "head": spec})
        env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path / "data",
                      work=tmp_path / "work" / name, prep=None, log=lambda msg: None)
        result = runner.run_benchmark(env, fake, [api.Side("base", None, ROOT), api.Side("head", None, ROOT)],
                                      lambda case_id: True, opts, tmp_path / "bench" / name, {})
        assert result.meta["busy_cpus_max"] == 8.0
    assert limits[0] == 600.0 and len(limits) > 3 and set(limits[1:]) == {0.0}


def test_the_page_cache_is_dropped_and_memory_compacted_directly_or_through_a_privileged_container(tmp_path,
                                                                                                   monkeypatch):
    calls = []
    monkeypatch.setattr(box.os, "sync", lambda: calls.append("sync"))
    monkeypatch.setattr(box, "DROP_CACHES", tmp_path / "drop_caches")
    monkeypatch.setattr(box, "COMPACT_MEMORY", tmp_path / "compact_memory")
    assert box.drop_page_cache() == "" and (tmp_path / "drop_caches").read_text() == "3\n"
    assert not (tmp_path / "compact_memory").exists()
    assert box.drop_page_cache(compact=True) == "" and (tmp_path / "compact_memory").read_text() == "1\n"
    missing = tmp_path / "missing"
    monkeypatch.setattr(box, "DROP_CACHES", missing / "drop_caches")
    monkeypatch.setattr(box, "COMPACT_MEMORY", missing / "compact_memory")
    monkeypatch.setenv("SDB_DOCKER_OWNER", "ci-runner")
    monkeypatch.setattr(box.subprocess, "run", lambda cmd, **kw: calls.append(cmd) or
                        subprocess.CompletedProcess(cmd, 1, "", "privileged mode is disabled\n"))
    assert box.drop_page_cache() == "privileged mode is disabled"
    assert calls[-1][:6] == ["docker", "run", "--rm", "--privileged", "--label", "serenedb.owner=ci-runner"]
    assert calls[-1][-1] == f"sync && echo 3 > {missing / 'drop_caches'}"
    assert box.drop_page_cache(compact=True) == "privileged mode is disabled"
    assert calls[-1][-1] == f"sync && echo 3 > {missing / 'drop_caches'} && echo 1 > {missing / 'compact_memory'}"
    assert calls.count("sync") == 4


def test_the_share_of_the_code_on_huge_pages_counts_its_anonymous_executable_mappings(tmp_path):
    (tmp_path / "42").mkdir()
    (tmp_path / "42" / "smaps").write_text(
        "00200000-0b7f6000 r--p 00000000 08:02 77      /usr/bin/serened\n"
        "Rss:              120000 kB\n"
        "AnonHugePages:         0 kB\n"
        "0b800000-21a00000 r-xp 00000000 00:00 0 \n"
        "Rss:              364544 kB\n"
        "AnonHugePages:     90112 kB\n"
        "VmFlags: rd ex mr mw me hg\n"
        "7f0000000000-7f0040000000 rw-p 00000000 00:00 0 \n"
        "Rss:             1048576 kB\n"
        "AnonHugePages:   1048576 kB\n"
        "7ffd00000000-7ffd00002000 r-xp 00000000 00:00 0       [vdso]\n"
        "Rss:                   8 kB\n"
        "AnonHugePages:         0 kB\n")
    assert box.code_huge_pages(42, tmp_path) == 25
    (tmp_path / "43").mkdir()
    (tmp_path / "43" / "smaps").write_text("00200000-0b7f6000 r-xp 00000000 08:02 77      /usr/bin/serened\n"
                                           "Rss:              120000 kB\n"
                                           "AnonHugePages:         0 kB\n")
    assert box.code_huge_pages(43, tmp_path) is None
    assert box.code_huge_pages(44, tmp_path) is None


def test_memory_is_compacted_before_the_servers_restart_and_the_sides_take_turns_restarting_first(tmp_path,
                                                                                                   monkeypatch):
    events = []
    shares = {("base", 1): 100, ("head", 1): 40, ("base", 2): 100, ("head", 2): 98, ("base", 3): 99,
              ("head", 3): 100}

    class Restarting(Reloading):
        def open(self, env, side):
            inst = super().open(env, side)
            load = self.opened[-1][1]
            inst.pause = lambda: ("exit", 0)
            inst.resume = lambda: events.append(("resume", side.name, load))
            return inst

    monkeypatch.setattr(box, "drop_page_cache", lambda compact=False: events.append(("drop", compact)) or "")
    monkeypatch.setattr(box, "code_huge_pages", lambda pid: shares[events[-1][1:]])
    cases = [("Q1", "SELECT 1")]
    fake = Restarting({"base": {"cases": cases, "timings": [{"Q1": 0.01}], "load": [30.0] * 3},
                       "head": {"cases": cases, "timings": [{"Q1": 0.02}, {"Q1": 0.01}, {"Q1": 0.02}],
                                "load": [30.0] * 3}})
    result, rows = run_reloading(tmp_path, monkeypatch, fake, drop_caches=True)
    assert rows[("Q1", "time")]["votes"] == ["slower", "same", "slower"]
    cold = [("drop", False)] * 2
    assert events == [*cold, ("drop", True), ("resume", "base", 1), ("resume", "head", 1),
                      *cold, ("drop", True), ("resume", "head", 2), ("resume", "base", 2),
                      *cold, ("drop", True), ("resume", "base", 3), ("resume", "head", 3)]
    assert result.meta["huge_pages"] == {"base": [100, 100, 99], "head": [40, 98, 100]}
    assert [note for note in result.meta["notes"] if "huge pages" in note] == [
        "load 1: base had 100% of its code on huge pages and head 40%, which can change times without changing "
        "instructions"]
    line = render.bench_line("fake", result.rows, result.meta)
    assert "code on huge pages base 100/100/99%, head 40/98/100%" in line and "load 1: base had 100%" in line


def test_serened_starts_without_address_randomization_where_the_machine_allows_it(tmp_path, monkeypatch):
    calls = []
    for rc, prefix in ((0, ("setarch", platform.machine(), "-R")), (1, ())):
        box.no_aslr.cache_clear()
        monkeypatch.setattr(box.subprocess, "run", lambda cmd, **kw: calls.append(cmd) or
                            subprocess.CompletedProcess(cmd, rc))
        assert box.no_aslr() == prefix and box.no_aslr() == prefix
        server = api.BenchServer(SimpleNamespace(out_dir=tmp_path, root=tmp_path), tmp_path, binary="/b/serened",
                                 extra_args=["--x"])
        assert server.argv()[:len(prefix) + 1] == [*prefix, "/b/serened"] and server.argv()[-1] == "--x"
    assert calls == [["setarch", platform.machine(), "-R", "true"]] * 2
    box.no_aslr.cache_clear()


@pytest.mark.parametrize("reuse", (False, True))
def test_a_load_that_fails_stops_the_server_it_started(tmp_path, reuse):
    events = []

    class FakeServer:
        datadir = None

        def start(self, fresh=True):
            events.append("start")

        def stop(self):
            events.append("stop")

    class Failing(api.SqlBenchmark):
        name = "failing"

        def server(self, env, side):
            return FakeServer()

        def load_key(self, env, side):
            return "key"

        def instance(self, server, timeout, setup, limited=True):
            raise RuntimeError("no such function")

    env = SimpleNamespace(reuse=reuse, data=tmp_path, log=lambda msg: None)
    side = SimpleNamespace(name="base", bin=lambda name: Path(__file__))
    with pytest.raises(RuntimeError, match="no such function"):
        Failing(tmp_path, tmp_path).open(env, side)
    assert events == ["start", "stop"]


def _topology(root, caches, cores):
    for cache in caches:
        for cpu in cache:
            folder = root / f"cpu{cpu}"
            (folder / "cache" / "index3").mkdir(parents=True)
            (folder / "topology").mkdir()
            (folder / "cache" / "index3" / "shared_cpu_list").write_text(box.cpu_text(cache) + "\n")
            (folder / "topology" / "thread_siblings_list").write_text(f"{cpu % cores},{cpu % cores + cores}\n")
    return root


def test_the_servers_get_the_cpus_of_one_cache_and_the_client_a_core_of_its_own(tmp_path):
    assert box.cpu_list("0-2,8,10-11") == {0, 1, 2, 8, 10, 11} and box.cpu_text({0, 1, 2, 8, 10, 11}) == "0-2,8,10-11"
    two = _topology(tmp_path / "two", [{*range(0, 8), *range(16, 24)}, {*range(8, 16), *range(24, 32)}], 16)
    assert box.cpu_plan(range(32), two) == ((7, 23), (*range(8, 16), *range(24, 32)))
    assert box.cpu_plan({2, 3, 4, 5, 10, 11, 12, 13}, two) == ((5,), (10, 11, 12, 13))
    one = _topology(tmp_path / "one", [set(range(16))], 8)
    assert box.cpu_plan(range(16), one) == ((7, 15), (*range(0, 7), *range(8, 15)))
    assert box.cpu_plan(range(6), tmp_path / "unknown") == ((5,), (0, 1, 2, 3, 4))
    assert box.cpu_plan({0, 1, 2}, two) == ((), ())


def test_the_servers_start_on_their_cpus_and_the_client_measures_on_its_own(tmp_path, monkeypatch):
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 2:
        pytest.skip("needs two CPUs")
    server, client = (allowed[-1],), (allowed[0],)
    seen = []

    class Pinned(FakeBenchmark):
        def open(self, env, side):
            seen.append(("open", frozenset(os.sched_getaffinity(0))))
            inst = super().open(env, side)
            run = inst.run
            inst.run = lambda case: seen.append(("run", frozenset(os.sched_getaffinity(0)))) or run(case)
            return inst

    monkeypatch.setattr(box, "busy_cpus", lambda seconds=1.0: 0.0)
    spec = {"cases": [("Q1", "SELECT 1")], "timings": {"Q1": 0.01}}
    fake = Pinned({"base": spec, "head": spec})
    env = api.Env(ctx=None, run=None, bench=fake, scale="ci", data_root=tmp_path / "data", work=tmp_path / "work",
                  prep=None, log=lambda msg: None)
    result = runner.run_benchmark(env, fake, [api.Side("base", None, ROOT), api.Side("head", None, ROOT)],
                                  lambda case_id: True, runner.Options(pairs=3, cpus=server, client_cpus=client),
                                  tmp_path / "bench" / "fake", {})
    assert {s for kind, s in seen if kind == "open"} == {frozenset(server)}
    assert {s for kind, s in seen if kind == "run"} == {frozenset(client)}
    assert os.sched_getaffinity(0) == set(allowed)
    assert result.meta["cpus"] == str(server[0]) and result.meta["client_cpus"] == str(client[0])


def test_the_cpus_are_tuned_in_a_privileged_container_that_undoes_it_when_stopped(monkeypatch):
    script = box.TUNE_SCRIPT.replace("{latency}", "1")
    assert subprocess.run(["sh", "-n", "-c", script]).returncode == 0
    calls = []

    def docker(logs, running):
        def run(cmd, **kw):
            calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, {"logs": logs, "inspect": running}.get(cmd[1], ""), "")
        return run

    monkeypatch.setenv("SDB_DOCKER_OWNER", "ci-runner")
    monkeypatch.setattr(box.subprocess, "run", docker("tuned boost=on\n", "true\n"))
    tuning = box.Tuning()
    assert tuning.start() == "" and tuning.boost == "on"
    tuning.stop()
    calls.clear()
    monkeypatch.setattr(box.subprocess, "run", docker("tuned boost=off\n", "true\n"))
    tuning = box.Tuning()
    assert tuning.start() == "" and tuning.boost == "off"
    assert calls[0][:3] == ["docker", "rm", "-f"] and calls[1][:4] == ["docker", "run", "-d", "--privileged"]
    assert "serenedb.tune" in calls[1] and "serenedb.owner=ci-runner" in calls[1] and "/var/tmp:/host" in calls[1]
    assert calls[1][-1] == script
    tuning.stop()
    tuning.stop()
    assert [c[1] for c in calls[-2:]] == ["stop", "rm"] and sum(c[1] == "stop" for c in calls) == 1
    calls.clear()
    monkeypatch.setattr(box.subprocess, "run", docker("no /dev/cpu_dma_latency\n", "false\n"))
    assert box.Tuning().start() == "no /dev/cpu_dma_latency"
    assert [c[1] for c in calls[-2:]] == ["stop", "rm"]
    info = {"box": {"host": "ci-1", "governor": "powersave", "serened_cpus": "8-15,24-31"}}
    assert render.header(info, [{"tuned": True}, {"tuned": True}])[0] == \
        "`head` alone · ci-1, serened on CPUs 8-15,24-31, performance governor, C-states up to C1"
    assert render.header(info, [{"tuned": True}, {"tuned": False}])[0].endswith("8-15,24-31, governor powersave")
    info["box"]["aslr"] = "off"
    assert render.header(info, [{"tuned": True, "boost": "off"}, {"tuned": True, "boost": "off"}])[0] == \
        ("`head` alone · ci-1, serened on CPUs 8-15,24-31, performance governor, boost off, C-states up to C1, "
         "address randomization off")
    assert ", performance governor, C-states up to C1," in \
        render.header(info, [{"tuned": True, "boost": "off"}, {"tuned": True, "boost": "on"}])[0]


@pytest.mark.parametrize("files, during, boost", [
    ({"cpufreq/policy0/scaling_governor": "powersave", "cpufreq/policy1/scaling_governor": "schedutil",
      "cpufreq/boost": "1", "perf_event_paranoid": "4"},
     {"cpufreq/policy0/scaling_governor": "performance", "cpufreq/policy1/scaling_governor": "performance",
      "cpufreq/boost": "0", "perf_event_paranoid": "2"}, "off"),
    ({"intel_pstate/no_turbo": "0", "cpufreq/policy0/scaling_governor": "powersave", "perf_event_paranoid": "2"},
     {"intel_pstate/no_turbo": "1", "cpufreq/policy0/scaling_governor": "performance", "perf_event_paranoid": "2"},
     "off"),
    ({"cpufreq/policy0/scaling_governor": "powersave", "cpufreq/policy0/scaling_max_freq": "5752000",
      "cpu0/acpi_cppc/nominal_freq": "4300", "cpufreq/policy1/scaling_governor": "powersave",
      "cpufreq/policy1/scaling_max_freq": "5752000", "cpu1/acpi_cppc/nominal_freq": "4300",
      "perf_event_paranoid": "-1"},
     {"cpufreq/policy0/scaling_governor": "performance", "cpufreq/policy0/scaling_max_freq": "4300000",
      "cpufreq/policy1/scaling_governor": "performance", "cpufreq/policy1/scaling_max_freq": "4300000",
      "perf_event_paranoid": "-1"}, "off"),
    ({"cpufreq/policy0/scaling_governor": "powersave"},
     {"cpufreq/policy0/scaling_governor": "performance"}, "on"),
])
def test_the_tuning_turns_boost_off_and_lowers_perf_event_paranoid_where_it_can_and_restores_everything_it_changed(
        tmp_path, files, during, boost):
    root = tmp_path / "cpu"
    for path, value in files.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(value + "\n")
    (tmp_path / "latency").write_text("")
    env = {**os.environ, "SDB_TUNE_CPUS": str(root), "SDB_TUNE_STATE": str(tmp_path / "state"),
           "SDB_TUNE_LATENCY": str(tmp_path / "latency"), "SDB_TUNE_PARANOID": str(root / "perf_event_paranoid")}
    proc = subprocess.Popen(["sh", "-c", box.TUNE_SCRIPT.replace("{latency}", "1")], env=env,
                            stdout=subprocess.PIPE, text=True, start_new_session=True)
    try:
        assert proc.stdout.readline().strip() == f"tuned boost={boost}"
        assert {path: (root / path).read_text().strip() for path in during} == during
        assert (tmp_path / "latency").read_text() == "1"
        proc.terminate()
        assert proc.wait(timeout=30) == 0
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        proc.stdout.close()
    assert {path: (root / path).read_text().strip() for path in files} == files
    assert not (tmp_path / "state").exists()


REAP_DOCKER = r"""#!/bin/sh
echo "$*" >> "$DOCKER_LOG"
if [ "$1" = ps ]; then
  case " $* " in
    *" label=serenedb.tune "*) echo sdb-bench-tune-7 ;;
    *) printf 'sdb-bench-tune-7\nci-runner-shard\n' ;;
  esac
fi
"""


def test_reaping_a_jobs_containers_stops_its_cpu_tuning_first_so_that_the_tuning_restores_the_machine(tmp_path):
    (tmp_path / "docker").write_text(REAP_DOCKER)
    (tmp_path / "docker").chmod(0o755)
    log = tmp_path / "docker.log"
    env = {**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "DOCKER_LOG": str(log)}
    res = subprocess.run(["bash", str(ROOT / "scripts" / "ci" / "reap_owned_docker.sh"), "ci-runner"], env=env,
                         capture_output=True, text=True)
    assert res.returncode == 0, res.stdout + res.stderr
    calls = log.read_text().splitlines()
    stop, remove = "stop -t 30 sdb-bench-tune-7", "rm -fv sdb-bench-tune-7 ci-runner-shard"
    assert stop in calls and remove in calls and calls.index(stop) < calls.index(remove)
    assert not any(call.startswith("stop") and "ci-runner-shard" in call for call in calls)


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


def test_most_of_three_loads_decide_a_verdict(tmp_path, monkeypatch):
    cases = [(f"Q{i}", f"SELECT {i}") for i in range(1, 6)]
    fake = Reloading({
        "base": {"cases": cases, "timings": [{"Q1": 0.01, "Q2": 0.02, "Q3": 0.03, "Q4": 0.04, "Q5": 0.05}],
                 "load": [30.0] * 3},
        "head": {"cases": cases, "load": [90.0, 31.0, 30.0], "timings": [
            {"Q1": 0.02, "Q2": 0.03, "Q3": 0.03, "Q4": 0.06, "Q5": 0.10},
            {"Q1": 0.01, "Q2": 0.03, "Q3": 0.03, "Q4": 0.04, "Q5": 0.05},
            {"Q1": 0.01, "Q2": 0.03, "Q3": 0.03, "Q4": 0.06, "Q5": 0.025}]},
    })
    result, rows = run_reloading(tmp_path, monkeypatch, fake)
    assert fake.opened == [("base", 1), ("head", 1), ("head", 2), ("base", 2), ("base", 3), ("head", 3)]
    seen = {k[0]: (rows[k]["verdict"], rows[k]["votes"], rows[k]["loads"])
            for k in rows if k[1] == "time"}
    assert seen == {"Q1": ("same", ["slower", "same", "same"], 3), "Q2": ("slower", ["slower", "slower"], 2),
                    "Q3": ("same", [], 1), "Q4": ("slower", ["slower", "same", "slower"], 3),
                    "Q5": ("unclear", ["slower", "same", "faster"], 3), "load": ("same", ["slower", "same", "same"], 3)}
    assert [sorted({i for name, load, inst in fake.instances if load == n for i in inst.calls}) for n in (2, 3)] == \
        [["Q1", "Q2", "Q4", "Q5"], ["Q1", "Q4", "Q5"]]
    assert result.meta["loads"] == 3 and len(result.meta["reload_rounds"]) == 2
    assert render.what(rows[("Q1", "time")]).startswith("same on 2 of 3 loads (+100.")
    assert render.what(rows[("Q2", "time")]).startswith("slower on both loads (+50.")
    assert render.what(rows[("Q4", "time")]).startswith("slower on 2 of 3 loads (+50.")
    assert render.what(rows[("Q5", "time")]).startswith("unclear: slower, same, faster on 3 loads (+100.")
    out = bench.outcome("fake", result)
    assert out.status == "failed" and out.signature == "bench: fake slower, unclear"
    assert out.detail.startswith("Q2 slower +50.")
    samples = [json.loads(line) for line in (tmp_path / "bench" / "fake" / "samples.jsonl").read_text().splitlines()]
    assert {s["load"] for s in samples if s["case"] == "Q2"} == {1, 2} and {s["load"] for s in samples
                                                                         if s["case"] == "Q3"} == {1}
    text = render.write(tmp_path / "bench", {"head": {"label": "abc"}, "base": {"label": "def"}, "box": {}})
    assert "📉 **fake** (ci): 2 slower, 0 faster, 4 same, 1 unclear" in text
    assert "5 checked on a fresh load" in text
    with open(tmp_path / "bench" / "diff.csv") as fh:
        q4 = next(r for r in csv.DictReader(fh) if r["case"] == "Q4")
    assert q4["votes"] == "slower same slower"
    assert [float(c) for c in q4["changes"].split()] == pytest.approx([0.5, 0.0, 0.5], abs=0.01)


def test_a_noisy_case_goes_to_the_vote_too(tmp_path, monkeypatch):
    cases = [("Q1", "SELECT 1")]

    class Swinging(Reloading):
        def open(self, env, side):
            inst = super().open(env, side)
            if self.opened[-1] == ("head", 1):
                run = inst.run

                def swinging(case):
                    outcome = run(case)
                    outcome.metrics["time"] *= 1.05 + 0.15 * math.sin(inst.calls[case.id] * 2.4)
                    return outcome

                inst.run = swinging
            return inst

    fake = Swinging({"base": {"cases": cases, "timings": [{"Q1": 0.01}], "load": [30.0] * 3},
                     "head": {"cases": cases, "timings": [{"Q1": 0.01}], "load": [30.0] * 3}})
    _, rows = run_reloading(tmp_path, monkeypatch, fake)
    row = rows[("Q1", "time")]
    assert (row["first"], row["votes"], row["verdict"]) == ("noisy", ["noisy", "same", "same"], "same")
    assert render.what(row).startswith("same on 2 of 3 loads (")


def test_one_load_or_reused_data_keeps_the_first_verdict_and_more_loads_need_a_larger_majority(tmp_path,
                                                                                                 monkeypatch):
    cases = [("Q1", "SELECT 1")]
    spec = {"base": {"cases": cases, "timings": [{"Q1": 0.01}], "load": [30.0] * 5},
            "head": {"cases": cases, "timings": [{"Q1": 0.02}, {"Q1": 0.01}], "load": [30.0] * 5}}
    fake = Reloading(spec)
    _, rows = run_reloading(tmp_path, monkeypatch, fake, loads=1)
    assert len(fake.opened) == 2 and rows[("Q1", "time")]["verdict"] == "slower"
    fake = Reloading(spec)
    result, rows = run_reloading(tmp_path, monkeypatch, fake, reuse=True)
    assert len(fake.opened) == 2 and rows[("Q1", "time")]["verdict"] == "slower"
    assert "no verdict was checked on a fresh load: the run reuses loaded data" in result.meta["notes"]
    fake = Reloading(spec)
    _, rows = run_reloading(tmp_path, monkeypatch, fake, loads=2)
    assert len(fake.opened) == 4 and rows[("Q1", "time")]["verdict"] == "unclear"
    fake = Reloading({**spec, "head": {**spec["head"], "timings": [{"Q1": 0.02}]}})
    _, rows = run_reloading(tmp_path, monkeypatch, fake, loads=5)
    assert fake.opened == [("base", 1), ("head", 1), ("head", 2), ("base", 2), ("base", 3), ("head", 3)]
    assert rows[("Q1", "time")]["verdict"] == "slower" and rows[("Q1", "time")]["loads"] == 3


def test_a_regression_or_a_case_the_runs_cannot_settle_fails_the_suite():
    def row(case, verdict, results="", ratio=1.2):
        return {"case": case, "verdict": verdict, "status": "", "results": results, "base": 1.0, "ratio": ratio}

    def outcome(*rows):
        return bench.outcome("fake", runner.Report(list(rows), {}))

    assert outcome(row("Q1", "same"), row("Q2", "faster", ratio=0.8), row("Q3", "same", "differ"),
                   {**row("Q4", "noisy"), "steady": True}).status == "passed"
    assert render.what({**row("Q4", "noisy"), "steady": True, "plan": "", "reused": False}) == \
        "noisy, same instructions"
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
    assert report.run_options({"LOCATION": "linux-amd64", "BUILD_CONFIG": json.dumps({
        "BENCH": "clickbench tpch", "BENCH_SCALE": "clickbench=large tpch=10"})}) == (
        "benchmarks clickbench tpch clickbench=large tpch=10")
    assert report.run_options({"LOCATION": "bench-only", "BUILD_CONFIG": '{"BENCH": "all"}'}) == "benchmarks only"
    assert report.run_options({"LOCATION": "bench-only", "BUILD_CONFIG": '{"BENCH": "clickbench"}'}) == (
        "benchmarks clickbench only")
    assert report.bench_warnings(benches) == ["fake: 1 worse (Q1 slower +100.0%)"]
    benches[0]["metas"][0]["fatal"] = "head: serened died during Q1"
    assert report.bench_warnings(benches) == ["fake: head: serened died during Q1"]
    failed = {"bench": {"result": "failure"}}
    assert report.bench_warnings(benches, failed) == ["fake: head: serened died during Q1"]
    assert report.bench_warnings([], failed) == ["the benchmark job: failure"]
    assert report.bench_warnings([], {"bench": {"result": "success"}}) == []


def test_every_shipped_benchmark_loads_and_parses_its_cases():
    head = api.Side("head", None, ROOT)
    every = {b.name: b for b in bench.discover(ROOT)}
    assert {name for name, b in every.items() if not b.versus_base} == {
        "ssb", "job", "jsonbench", "mgbench", "ontime", "uk", "taxi", "coffeeshop"}
    found = {name: b for name, b in every.items() if b.versus_base}
    assert {"clickbench", "searchbench", "search-benchmark-game", "vectorbench", "tpch", "tpcds"} <= found.keys()
    counts = {name: len(b.cases(head)) for name, b in found.items()}
    assert counts["clickbench"] == 43 and counts["searchbench"] == 92 and counts["vectorbench"] >= 3
    assert counts["search-benchmark-game"] > 3 * 10
    assert counts["tpch"] == 22 and counts["tpcds"] == 99
    assert all(c.title for b in found.values() for c in b.cases(head))
    game = {c.id: c.title for c in found["search-benchmark-game"].cases(head)}
    assert game["count/two-phase-critic"] == '1 query: +"the who" +uk'
    assert game["top_100/bool_and"].startswith('20 queries: +"griffith observatory" +the · ')
    for b in found.values():
        assert b.default_scale in b.scales and all(b.scale_cost(s) and b.scale_disk(s) for s in b.scales)
        assert not b.large_scale or b.has_scale(b.large_scale)
        if isinstance(b, api.SqlBenchmark):
            for _, files in b.phases:
                for name in files:
                    assert (b.dir / name).is_file()


def test_the_large_scale_is_each_benchmarks_own():
    found = {b.name: b for b in bench.discover(ROOT)}
    scale = {name: bench.scale_for(SimpleNamespace(bench_scale=["large"]), b) for name, b in found.items()}
    assert scale["searchbench"] == "1b" and scale["clickbench"] == "full" and scale["vectorbench"] == "10m"
    assert scale["search-benchmark-game"] == "ci" and scale["tpch"] == scale["tpcds"] == "10"
    pinned = SimpleNamespace(bench_scale=["large", "searchbench=smoke"])
    assert bench.scale_for(pinned, found["searchbench"]) == "smoke"
    assert bench.scale_for(pinned, found["clickbench"]) == "full"
    with pytest.raises(SystemExit, match="no scale 'huge'"):
        bench.scale_for(SimpleNamespace(bench_scale=["huge"]), found["clickbench"])


def test_a_tpc_scale_is_any_scale_factor():
    found = {b.name: b for b in bench.discover(ROOT)}
    tpch = found["tpch"]
    assert bench.scale_for(SimpleNamespace(bench_scale=["ci", "tpch=2.5"]), tpch) == "2.5"
    assert [bench.scale_for(SimpleNamespace(bench_scale=[f"tpch={sf}"]), tpch) for sf in ("1", "1.0", "0.01")] == [
        "ci", "ci", "smoke"]
    assert tpch.scale_params("2.5") == 2.5 and tpch.scale_params("smoke") == 0.01
    assert tpch.scale_cost("10") > tpch.scale_cost("ci") and tpch.scale_disk("10") == pytest.approx((4.0, 15.0))
    for bad in ("0", "-1", "nan", "huge", "1e3", "1_0", "inf"):
        with pytest.raises(SystemExit, match=f"no scale '{bad}': smoke, ci or a scale factor"):
            bench.scale_for(SimpleNamespace(bench_scale=[f"tpch={bad}"]), tpch)
    with pytest.raises(SystemExit, match="no scale '10'"):
        bench.scale_for(SimpleNamespace(bench_scale=["clickbench=10"]), found["clickbench"])


def test_tpc_runs_only_when_named():
    found = {b.name: b for b in bench.discover(ROOT)}
    assert bench.wanted(found["clickbench"], None) and bench.wanted(found["clickbench"], ["bench:*"])
    for name in ("tpch", "tpcds"):
        assert not bench.wanted(found[name], None) and not bench.wanted(found[name], ["bench:*", "bench:tpc*"])
        assert bench.wanted(found[name], [f"bench:{name}"]) and bench.wanted(found[name], [f"bench:{name}:Q01"])
    assert not bench.wanted(found["clickbench"], ["bench:tpch"]) and bench.wanted(found["clickbench"], ["bench:c*:Q1"])
    for case in ("*:Q01", "bench*:Q01"):
        assert bench.wanted(found["clickbench"], [case]) and not bench.wanted(found["tpch"], [case])
    asked = SimpleNamespace(bench_scale=["10"], test=["bench:tpch"])
    assert {b.name: bench.scale_for(asked, b) for b in found.values() if bench.wanted(b, asked.test)} == {"tpch": "10"}
    every = list(found.values())
    assert bench.unmatched(every, ["bench:tpch", "bench:clickbench:Q1", "bench:*", "bench:click*", "sdb:x"]) == []
    assert bench.unmatched(every, ["bench:tcph", "bench:tpch", "bench:nope:Q1", "bench:", "bench:tpc*"]) == [
        "bench:", "bench:nope:Q1", "bench:tcph", "bench:tpc*"]


def test_tpc_data_is_generated_in_parts_and_every_part_is_loaded(tmp_path):
    found = {b.name: b for b in bench.discover(ROOT)}
    calls = []

    class Env:
        params = 25.0
        prep = api.Side("head", None, ROOT)

        def shell(self, sql, cwd):
            calls.append(sql)
            for statement in sql.split("; ")[1:]:
                Path(statement.split("'")[1]).write_text("")

        def prepared(self, name, build):
            (tmp_path / name).mkdir()
            build(tmp_path / name)
            return tmp_path / name

    tpch, tpcds = found["tpch"], found["tpcds"]
    tpch.prepare(Env())
    assert [c.split("; ")[0] for c in calls] == [f"CALL dbgen(sf=25, children=3, step={i})" for i in range(3)]
    assert all(c.count("; COPY ") == len(tpch.tables()) == 8 for c in calls)
    assert tpch.substitutions(None)["lineitem"].count("lineitem.parquet") == 3 and len(tpch.inputs(None)) == 24
    calls.clear()
    tmp_path = tmp_path / "ds"
    tmp_path.mkdir()
    tpcds.prepare(Env())
    assert len(calls) == 1 and calls[0].startswith("CALL dsdgen(sf=25); COPY ") and len(tpcds.tables()) == 24
    calls.clear()
    tmp_path = tmp_path / "precise"
    tmp_path.mkdir()
    Env.params = 1.2345678
    tpcds.prepare(Env())
    assert calls[0].startswith("CALL dsdgen(sf=1.2345678); COPY ")
    assert tpcds.folder.name == f"sf1.2345678-{tpcds.generator_digest(Env.prep)}"


def test_tpc_data_is_kept_per_source_of_the_generator_that_wrote_it(tmp_path):
    source = tmp_path / "third_party" / "gen"
    (source / "queries").mkdir(parents=True)
    (source / "dbgen.cpp").write_text("v1")
    (source / "queries" / "1.sql").write_text("SELECT 1")
    gen = SimpleNamespace(queries_dir="third_party/gen/queries")
    head = api.Side("head", None, tmp_path)
    first = tpc.TpcBenchmark.generator_digest(gen, head)
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "v1")
    base = api.Side("base", None, tmp_path, _git(tmp_path, "rev-parse", "HEAD"))
    at_base = tpc.TpcBenchmark.generator_digest(gen, base)
    (source / "dbgen.cpp").write_text("v2")
    assert tpc.TpcBenchmark.generator_digest(gen, head) != first
    assert tpc.TpcBenchmark.generator_digest(gen, base) == at_base


def test_tpc_cases_are_the_queries_the_generators_are_built_with():
    head = api.Side("head", None, ROOT)
    found = {b.name: b for b in bench.discover(ROOT)}
    tpch = {c.id: c for c in found["tpch"].cases(head)}
    assert list(tpch) == [f"Q{i:02d}" for i in range(1, 23)]
    assert tpch["Q01"].check == "sorted" and tpch["Q03"].check == "count"
    assert tpch["Q01"].sql == (ROOT / "third_party" / "dbgen" / "queries" / "q01.sql").read_text().strip().rstrip(";")
    tpcds = {c.id: c for c in found["tpcds"].cases(head)}
    assert list(tpcds) == [f"Q{i:02d}" for i in range(1, 100)]
    assert sum(c.check == "count" for c in tpcds.values()) == 84


def test_every_bench_machine_has_an_architecture_and_a_disk_the_runner_pools_can_take():
    registry = json.loads((ROOT / "scripts" / "ci" / "bench_machines.json").read_text())
    machines = registry["machines"]
    clickbench = {"t3a.small", "c6a.large", "c6a.xlarge", "c6a.2xlarge", "c6a.4xlarge", "c6a.metal",
                  "c7a.metal-48xl", "c8g.4xlarge", "c8g.metal-48xl"}
    assert set(registry["benchmarks"]["clickbench"]) == clickbench
    assert {b.name for b in bench.discover(ROOT)} <= registry["benchmarks"].keys()
    for name, listed in registry["benchmarks"].items():
        assert listed and set(listed) <= machines.keys() and len(set(listed)) == len(listed), name
        assert not set(listed) & clickbench or listed == registry["benchmarks"]["clickbench"], name
    for name, machine in machines.items():
        assert machine["arch"] == ("arm64" if name.startswith("c8g.") else "x64"), name
        assert machine["volume_type"] in ("gp2", "gp3") and machine["disk_gb"] > 0, name
        assert machine["volume_type"] == "gp3" or not {"iops", "throughput"} & machine.keys(), name
        if name in clickbench:
            assert (machine["volume_type"], machine["disk_gb"]) == ("gp2", 500), name


def test_the_aws_build_vms_take_builds_but_never_the_benchmarks_of_the_boxes():
    vms = json.loads((ROOT / "scripts" / "ci" / "aws" / "runners.json").read_text())["vms"]
    pools = [set(vm["labels"]) for vm in vms.values()]
    assert {"linux-amd64", "build"} in pools and {"linux-arm64", "build", "test"} in pools
    workflow = (ROOT / ".github" / "workflows" / "bench.yml").read_text()
    asked = [set(re.findall(r"- (\S+)", block)) for block in re.findall(r"runs-on:\n((?:\s+- \S+\n)+)", workflow)]
    assert asked and all(labels - pool for labels in asked for pool in pools)


def test_case_selection_takes_the_unit_or_its_cases():
    clickbench = SimpleNamespace(name="clickbench", in_all=True)
    assert bench.selector(clickbench, [])("Q01")
    assert bench.selector(clickbench, ["bench:*"])("Q01")
    pick = bench.selector(clickbench, ["bench:clickbench:Q2*"])
    assert pick("Q20") and not pick("Q01")
    tpch = SimpleNamespace(name="tpch", in_all=False)
    pick = bench.selector(tpch, ["bench:*", "bench:tpch:Q01"])
    assert pick("Q01") and not pick("Q02")
    assert bench.selector(tpch, ["bench:tpch"])("Q02")


def _locked(tmp_path, mode, name):
    script = (f"date +%s.%N > {tmp_path}/{name}.now && mv {tmp_path}/{name}.now {tmp_path}/{name}.start; "
              f"while [ ! -e {tmp_path}/released ]; do sleep 0.02; done; date +%s.%N > {tmp_path}/{name}.end")
    with open(tmp_path / f"{name}.log", "w") as log:
        return subprocess.Popen([str(ROOT / "scripts" / "ci" / "machine.sh"), mode, "bash", "-c", script], stderr=log,
                                env={**os.environ, "SDB_MACHINE_LOCKS": str(tmp_path / "locks")})


def _until(condition):
    deadline = time.monotonic() + 60
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.02)


def _stamp(tmp_path, name, edge):
    return float((tmp_path / f"{name}.{edge}").read_text())


def test_a_benchmark_has_the_machine_to_itself_while_builds_and_tests_share_it(tmp_path):
    jobs = [_locked(tmp_path, "shared", "build"), _locked(tmp_path, "shared", "test")]
    _until(lambda: all((tmp_path / f"{name}.start").exists() for name in ("build", "test")))
    jobs.append(_locked(tmp_path, "exclusive", "bench"))
    _until(lambda: "waiting for the other CI jobs" in (tmp_path / "bench.log").read_text())
    jobs.append(_locked(tmp_path, "shared", "late"))
    (tmp_path / "released").touch()
    for p in jobs:
        assert p.wait(timeout=60) == 0
    assert _stamp(tmp_path, "bench", "start") >= max(_stamp(tmp_path, n, "end") for n in ("build", "test"))
    assert _stamp(tmp_path, "late", "start") >= _stamp(tmp_path, "bench", "end")


def test_benchmarks_build_as_the_release_does_with_frame_pointers():
    script = 'source scripts/ci/config.sh && sdb_config bench && echo "$BUILDMODE|$SDB_LTO|$SDB_DEV|$EXTRA_CMAKE_FLAGS"'
    res = subprocess.run(["bash", "-c", script], cwd=ROOT, capture_output=True, text=True, check=True)
    mode, lto, dev, extra = res.stdout.strip().split("|")
    assert (mode, lto, dev) == ("Release", "On", "Off")
    assert "-DSDB_FRAME_POINTERS=ON" in extra.split() and "-DSDB_REMAP_EXECUTABLE=OFF" in extra.split()
    assert api.REMAP in api.SqlBenchmark.server_args


def test_the_folded_stacks_name_each_frame_by_its_symbol_without_looking_up_inlined_functions(tmp_path, monkeypatch):
    perf = tmp_path / "perf"
    perf.write_text('#!/bin/sh\necho "$@" > "$0.args"\n'
                    'printf "sdb_worker \\n\\t    55d1 Leaf\\n\\t    55d2 Caller\\n\\n"\n'
                    'printf "sdb_worker \\n\\t    55d1 Leaf\\n\\t    55d2 Caller\\n\\n"\n'
                    'printf "serened \\n\\t    55e0 main\\n"\n')
    perf.chmod(0o755)
    monkeypatch.setattr(profile, "_perf", str(perf))
    profile.fold(tmp_path / "base.perf.data", tmp_path / "base.folded")
    assert "--no-inline" in (tmp_path / "perf.args").read_text().split()
    assert (tmp_path / "base.folded").read_text() == "sdb_worker;Caller;Leaf 2\nserened;main 1\n"


def _git(cwd, *args):
    return subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True).stdout.strip()


def test_the_merge_base_builds_clean_with_the_build_scripts_of_the_head(tmp_path):
    origin, work = tmp_path / "origin.git", tmp_path / "work"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(origin)], check=True)
    subprocess.run(["git", "clone", "-q", str(origin), str(work)], check=True, capture_output=True)
    for key, value in (("user.name", "t"), ("user.email", "t@t"), ("commit.gpgsign", "false")):
        _git(work, "config", key, value)
    build = work / "scripts" / "ci" / "build_bundle.sh"
    build.parent.mkdir(parents=True)

    def commit(version, source):
        build.write_text(f'#!/bin/bash\necho "scripts={version} source=$(cat source.txt) args=$* dirty='
                         '$(git diff --quiet --ignore-submodules=dirty HEAD -- && echo no || echo yes)" > "$OUT"\n'
                         'echo "digest=$(git hash-object source.txt)" >> "$GITHUB_OUTPUT"\n'
                         'mkdir -p "build_$1/include" out/logs && touch "build_$1/include/ctype.h" out/logs/build.log\n')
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
    assert out.read_text().strip() == "scripts=pr source=merge base args=bench --suite bench dirty=no"
    base_digest = _git(work, "rev-parse", f"{base}:source.txt")
    assert outputs.read_text().splitlines() == [f"base={base}", f"base_digest={base_digest}"]
    assert _git(work, "rev-parse", "HEAD") == head and (work / "source.txt").read_text() == "pr\n"
    assert _git(work, "status", "--porcelain") == "?? out/"
    build_base(head)
    assert not out.exists() and outputs.read_text().splitlines() == [f"base={head}"]


def test_benchmark_definitions_are_no_build_input_but_their_tools_are():
    assert not ci._is_build_input("tests/bench/clickbench/create.sql")
    assert not ci._is_build_input("tests/bench/clickbench/queries.pin")
    assert not ci._is_build_input("tests/bench/search-benchmark-game/bench.py")
    assert not ci._is_build_input("tests/bench/README.md")
    assert not ci._is_build_input("scripts/ci/bench.sh")
    for path in ("scripts/ci/bench_machines.json", "scripts/ci/bench_cloud.py", "scripts/ci/bench_cloud.sh",
                 "scripts/ci/bench_report.py", "scripts/ci/bench_trigger.py", "scripts/ci/rerun_lost.py",
                 "scripts/ci/aws/runners.tf",
                 "scripts/ci/aws/vm.sh", "scripts/ci/tests/test_bench.py"):
        assert not ci._is_build_input(path), path
    assert ci._is_build_input("tests/bench/search-benchmark-game/build_index.cpp")
    assert "bin/search-benchmark-game-query" in ci.BUNDLE_PATHS


CLICKBENCH_LOG = """\
Startup time: 0.512
Load time: 12.5
[0.120,0.020,0.019],
a line about a retry
[1.5,null,0.9],
Concurrent QPS: 17.25
Concurrent error ratio: 0.000
Data size: 1000
"""
CLICKBENCH_TEMPLATE = {"system": "SereneDB", "proprietary": "no", "hardware": "cpu", "tuned": "no", "tags": ["C++"]}


def published_origin(tmp_path, monkeypatch, repo, branches):
    origin = tmp_path / "origin" / f"{repo}.git"
    origin.mkdir(parents=True)
    _git(origin, "init", "-q", "-b", "main")
    for branch, files in branches.items():
        if branch != "main":
            _git(origin, "checkout", "-q", "-b", branch, "main")
        for path, text in files.items():
            (origin / path).parent.mkdir(parents=True, exist_ok=True)
            (origin / path).write_text(text)
            (origin / path).chmod(0o755)
        _git(origin, "add", "-A")
        _git(origin, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "commit", "-q",
             "-m", branch)
    _git(origin, "checkout", "-q", "main")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", f"url.file://{tmp_path / 'origin'}/.insteadOf")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "https://github.com/serenedb/")


def run_published(tmp_path, monkeypatch, *argv, skips=()):
    monkeypatch.setenv("SDB_TEST_TMP_ROOT", str(tmp_path / "tmp"))
    args = cli.parse_args(["--suite", "bench", "--bench-published", "--bench-data", str(tmp_path / "data"), *argv])
    build = SimpleNamespace(bin=lambda name: tmp_path / "build" / "bin" / name, sanitizer_env=lambda d: {},
                            coverage_env=lambda d: {})
    ctx = scheduler.Context(root=ROOT, build=build, config=SimpleNamespace(slowdown=1.0), out_dir=tmp_path / "out",
                            timing=None, jobs=1, mem_gb=1.0, verbose=False, base_env=dict(os.environ))
    runs = {}
    for unit in bench.bench_units(ctx, args, list(skips)):
        r = scheduler.Run(ctx, unit, 0, lambda: False)
        outcome = unit.run(r)
        runs[unit.id] = (outcome, r.log.read_text() if r.log.exists() else "")
    return runs


@pytest.fixture
def clickbench_origin(tmp_path, monkeypatch):
    driver = "#!/bin/bash\necho \"binary: $SERENED_BIN\"\n"
    published_origin(tmp_path, monkeypatch, "ClickBench", {
        "main": {"lib/benchmark-common.sh": "true\n", "umbra/benchmark.sh": "exit 1\n",
                 "serenedb-parquet/benchmark.sh": "#!/bin/bash\necho parquet\n",
                 "serenedb/benchmark.sh": f"{driver}cat <<'EOF'\n{CLICKBENCH_LOG}EOF\n",
                 "serenedb/queries.sql": "SELECT 1;\n\nSELECT 2;", "serenedb/template.json": json.dumps(CLICKBENCH_TEMPLATE)},
        "unfinished": {"serenedb/benchmark.sh": f"{driver}echo 'Load time: 1'\necho '[1,1,1],'\n"},
        "broken": {"serenedb/benchmark.sh": f"{driver}exit 3\n"},
    })


def test_a_published_driver_measures_this_build_and_keeps_its_result(tmp_path, monkeypatch, clickbench_origin):
    (outcome, log), = run_published(tmp_path, monkeypatch, "--test", "bench:clickbench",
                                    "--bench-machine", "c6a.metal").values()
    assert outcome.status == scheduler.PASSED, outcome.detail
    assert outcome.detail == str(tmp_path / "out" / "bench" / "clickbench" / "result.json")
    result = json.loads(Path(outcome.detail).read_text())
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", result.pop("date"))
    assert result == {"system": "SereneDB", "machine": "c6a.metal", "cluster_size": 1, "proprietary": "no",
                      "hardware": "cpu", "tuned": "no", "tags": ["C++"], "load_time": 12.5, "data_size": 1000,
                      "concurrent_qps": 17.25, "concurrent_error_ratio": 0.0, "startup_time": 0.512,
                      "result": [[0.12, 0.02, 0.019], [1.5, None, 0.9]]}
    assert f"binary: {tmp_path / 'build' / 'bin' / 'serened'}\n" in log
    assert (tmp_path / "out" / "bench" / "clickbench" / "driver.log").read_text() == log
    checkout = tmp_path / "data" / "clickbench" / "published" / "ClickBench"
    assert (checkout / "serenedb").is_dir() and not (checkout / "umbra").exists()
    path = "serenedb/queries.sql"
    assert json.loads((tmp_path / "out" / "bench" / "clickbench" / "source.json").read_text()) == {
        "repo": "serenedb/ClickBench", "commit": _git(tmp_path / "origin" / "ClickBench.git", "rev-parse", "main"),
        "queries": {"Q0": {"path": path, "line": 1, "sql": "SELECT 1;"},
                    "Q1": {"path": path, "line": 3, "sql": "SELECT 2;"}}}


def test_searchbench_names_the_line_and_the_statements_under_each_query_header(tmp_path):
    (tmp_path / "serenedb").mkdir()
    (tmp_path / "serenedb" / "queries.sql").write_text(
        "-- notes about the file\n\n-- Q01 task=count\nSELECT count(*)\nFROM t;\n\n-- Q02 task=top_k\n"
        "SET a = 1;\n-- a comment\nSELECT 2;\n")
    found = {b.name: b for b in bench.discover(ROOT)}
    path = "serenedb/queries.sql"
    assert found["searchbench"].query_sources(tmp_path) == {
        "Q01": {"path": path, "line": 3, "sql": "SELECT count(*) FROM t;"},
        "Q02": {"path": path, "line": 7, "sql": "SET a = 1; SELECT 2;"}}
    (tmp_path / "serenedb" / "queries").mkdir()
    (tmp_path / "serenedb" / "queries" / "tpcds.sql").write_text("-- Q01\nSELECT 1;\n-- Q99\nSELECT 99;\n")
    assert found["tpcds"].query_sources(tmp_path)["Q99"] == {"path": "serenedb/queries/tpcds.sql", "line": 3,
                                                             "sql": "SELECT 99;"}


@pytest.mark.parametrize("argv, detail", [
    (("--bench-entry", "serenedb-parquet"),
     "serenedb-parquet of serenedb/ClickBench at its default branch does not take SERENED_BIN, so it would not "
     "measure this build"),
    (("--bench-ref", "unfinished"), "the log has 1 of 2 queries and no data_size: the run did not finish"),
    (("--bench-ref", "broken"), "./benchmark.sh exited with 3: "),
    (("--bench-ref", "missing"), "git clone .* exited with 128: "),
])
def test_a_published_run_that_would_not_measure_this_build_or_did_not_finish_fails(
        tmp_path, monkeypatch, clickbench_origin, argv, detail):
    (outcome, log), = run_published(tmp_path, monkeypatch, "--test", "bench:clickbench", *argv).values()
    assert outcome.status == scheduler.FAILED and re.match(detail, outcome.detail), outcome.detail
    assert not (tmp_path / "out" / "bench" / "clickbench" / "result.json").exists()
    assert (tmp_path / "out" / "bench" / "clickbench" / "driver.log").read_text() == log


def test_published_runs_take_the_benchmarks_with_a_driver_and_a_dataset_their_driver_has(tmp_path, monkeypatch):
    found = bench.discover(ROOT)
    taken = {}
    for b in found:
        b.published = lambda run, b=b: taken.setdefault(b.name, {"scale": run.scale})
    monkeypatch.setattr(bench, "discover", lambda root: found)
    runs = run_published(tmp_path, monkeypatch)
    assert sorted(runs) == ["bench:clickbench", "bench:search-benchmark-game", "bench:searchbench", "bench:vectorbench"]
    assert taken == {"clickbench": {"scale": ""}, "search-benchmark-game": {"scale": ""},
                     "searchbench": {"scale": "100m"}, "vectorbench": {"scale": "1m"}}
    taken.clear()
    run_published(tmp_path, monkeypatch, "--test", "bench:*bench", "--bench-scale", "large",
                  "--bench-scale", "vectorbench=247m")
    assert taken == {"clickbench": {"scale": ""}, "searchbench": {"scale": "1b"}, "vectorbench": {"scale": "247m"}}
    taken.clear()
    assert list(run_published(tmp_path, monkeypatch, "--test", "bench:*bench",
                              skips=[SimpleNamespace(pattern="bench:*search*")])) == ["bench:clickbench",
                                                                                     "bench:vectorbench"]
    assert list(taken) == ["clickbench", "vectorbench"]
    with pytest.raises(SystemExit, match="^a scale of searchbench is smoke, ci, large or a dataset of "
                                         "serenedb/searchbench by its rows, such as 1b, not 7$"):
        run_published(tmp_path, monkeypatch, "--test", "bench:searchbench", "--bench-scale", "searchbench=7")
    taken.clear()
    run_published(tmp_path, monkeypatch, "--test", "bench:tpch", "--test", "bench:tpcds", "--bench-scale", "tpch=10")
    assert taken == {"tpch": {"scale": "10"}, "tpcds": {"scale": "1"}}
    for b in found:
        if b.name == "tpch":
            b.published = None
    with pytest.raises(SystemExit, match="^tpch has no published driver: run it without --bench-published$"):
        run_published(tmp_path, monkeypatch, "--test", "bench:tpch")
    taken.clear()
    run_published(tmp_path, monkeypatch, "--test", "bench:ssb", "--test", "bench:job", "--bench-scale", "ssb=sf30")
    assert taken == {"ssb": {"scale": "sf30"}, "job": {"scale": "full"}}
    with pytest.raises(SystemExit, match="^a scale of ssb is smoke, ci, large or a scale factor such as sf30, not 30$"):
        run_published(tmp_path, monkeypatch, "--test", "bench:ssb", "--bench-scale", "ssb=30")
    alone = cli.parse_args(["--suite", "bench", "--test", "bench:ssb", "--test", "bench:job"])
    with pytest.raises(SystemExit, match="^job, ssb runs only its published driver, without a merge base: add "
                                         "--bench-published$"):
        bench.bench_units(SimpleNamespace(root=ROOT), alone, [])
    with pytest.raises(SystemExit, match="the --bench-\\* options apply to --suite bench"):
        cli.main(["--suite", "sqllogic", "--bench-published"])


def test_a_dataset_of_a_published_driver_is_named_by_its_rows():
    found = {b.name: b for b in bench.discover(ROOT)}
    assert [published.dataset(found["searchbench"], s) for s in ("smoke", "ci", "large", "1b", "10b", "7", "")] == [
        "10m", "100m", "1b", "1b", "10b", "", ""]
    assert [published.dataset(found["vectorbench"], s) for s in ("smoke", "ci", "large", "10m")] == [
        "100k", "1m", "10m", "10m"]
    odd = SimpleNamespace(name="odd", scales={"ci": 1234, "big": 2_000_000_000}, large_scale="big", dataset_size=None)
    assert (published.dataset(odd, "ci"), published.dataset(odd, "large")) == ("", "2b")
    assert published.datasets_text(found["vectorbench"]) == (
        "smoke, ci, large or a dataset of serenedb/vectorbench by its rows, such as 10m")


def test_a_dataset_of_analyticsbench_is_named_by_its_size():
    found = {b.name: b for b in bench.discover(ROOT)}
    sizes = {"ssb": ("sf1", "sf10", "sf100"), "jsonbench": ("1m", "10m", "100m"), "taxi": ("1", "8", "65"),
             "ontime": ("2010-2010", "full", "full"), "coffeeshop": ("1m", "50m", "500m"), "uk": ("full",) * 3}
    for name, expected in sizes.items():
        assert tuple(published.dataset(found[name], s) for s in ("smoke", "ci", "large")) == expected, name
    taken = {"ssb": "sf30", "jsonbench": "1000m", "taxi": "65", "ontime": "2005-2010", "coffeeshop": "70m"}
    refused = {"ssb": "sf0", "jsonbench": "5m", "taxi": "66", "ontime": "1986-1990", "coffeeshop": "7", "job": "10"}
    for name, size in taken.items():
        assert published.dataset(found[name], size) == size, name
    for name, size in refused.items():
        assert published.dataset(found[name], size) == "", name
    assert published.datasets_text(found["taxi"]) == "smoke, ci, large or 1 to 65 files of about 20 million trips"


class DriverRecorder:
    def __init__(self, work, scale="", during=None):
        self.work, self.scale, self.during, self.calls = work, scale, during, []

    def rel(self, value):
        return str(value).replace(str(self.work), "W")

    def binary(self, name="serened"):
        return f"/build/bin/{name}"

    def clone(self, repo, *dirs):
        self.calls.append(("clone", repo, *dirs))
        (self.work / repo).mkdir(parents=True, exist_ok=True)
        return self.work / repo

    def takes(self, entry, variable):
        self.calls.append(("takes", self.rel(entry), variable))

    def venv(self, path, *install):
        self.calls.append(("venv", self.rel(path), *map(self.rel, install)))
        return Path(path) / "bin" / "python"

    def sh(self, argv, cwd, env=None):
        self.calls.append(("sh", [self.rel(a) for a in argv], self.rel(cwd),
                           {k: self.rel(v) for k, v in (env or {}).items()}))
        if self.during:
            self.during(argv)

    def load(self, path):
        self.calls.append(("load", self.rel(path)))
        return {}


def test_each_published_driver_runs_its_entry_on_this_build(tmp_path):
    found = {b.name: b for b in bench.discover(ROOT)}
    run = DriverRecorder(tmp_path / "s", "100m")
    found["searchbench"].published(run)
    assert run.calls == [
        ("clone", "searchbench", "lib", "serenedb"), ("takes", "W/searchbench/serenedb", "SERENED_BIN"),
        ("venv", "W/venv", "-r", "W/searchbench/lib/requirements.txt"),
        ("sh", ["./benchmark.sh", "--index"], "W/searchbench/serenedb",
         {"SERENED_BIN": "/build/bin/serened", "SEARCHBENCH_DATASET": "otel_logs_100m", "SEARCHBENCH_DATA_DIR": "W/data",
          "SEARCHBENCH_RESULTS": "W/results.json", "SEARCHBENCH_PYTHON": "W/venv/bin/python"}),
        ("load", "W/results.json")]
    run = DriverRecorder(tmp_path / "v", "1m")
    found["vectorbench"].published(run)
    assert run.calls == [
        ("clone", "vectorbench", "lib", "datasets", "serenedb-hnsw-quant"),
        ("takes", "W/vectorbench/serenedb-hnsw-quant", "VB_BINARY"), ("venv", "W/vectorbench/.venv", "-e", "W/vectorbench"),
        ("sh", ["W/vectorbench/.venv/bin/python", "-m", "vectorbench.cli", "prepare", "--dataset", "wiki-v3-1024-1m",
                "--workers", "8"], "W/vectorbench", {"VECTORBENCH_DATA_DIR": "W/data", "PYTHONPATH": "lib"}),
        ("sh", ["./benchmark.sh", "--index"], "W/vectorbench/serenedb-hnsw-quant",
         {"VECTORBENCH_DATA_DIR": "W/data", "VB_BINARY": "/build/bin/serened", "VECTORBENCH_DATASET": "wiki-v3-1024-1m"}),
        ("load", "W/vectorbench/serenedb-hnsw-quant/results/serenedb-hnsw-quant_wiki-v3-1024-1m.json")]
    for name, scale, dataset in (("tpch", "10", "tpch_sf10"), ("ssb", "sf30", "ssb_sf30"), ("job", "full", "job")):
        run = DriverRecorder(tmp_path / name, scale)
        found[name].published(run)
        assert run.calls == [
            ("clone", "analyticsbench", "lib", "serenedb"), ("takes", "W/analyticsbench/serenedb", "SERENED_BIN"),
            ("sh", ["./benchmark.sh"], "W/analyticsbench/serenedb",
             {"SERENED_BIN": "/build/bin/serened", "ANALYTICSBENCH_DATASET": dataset, "ANALYTICSBENCH_DATA_DIR": "W/data",
              "ANALYTICSBENCH_RESULTS": "W/results.json"}),
            ("load", "W/results.json")]
    run = DriverRecorder(tmp_path / "g")
    found["search-benchmark-game"].published(run)
    assert run.calls == [
        ("clone", "search-benchmark-game", "engines/iresearch", "src"),
        *(("sh", ["make", *target], "W/search-benchmark-game", {}) for target in (
            ["corpus"], ["index", "ENGINES=iresearch"], ["bench", "ENGINES=iresearch"], ["merge"])),
        ("load", "W/search-benchmark-game/results.json")]
    tools = tmp_path / "g" / "search-benchmark-game" / "engines" / "iresearch" / "build" / "bin"
    assert {p.name: os.readlink(p) for p in tools.iterdir()} == {
        "search-benchmark-game-build": "/build/bin/search-benchmark-game-build",
        "search-benchmark-game-query": "/build/bin/search-benchmark-game-query"}
    built = tmp_path / "r" / "search-benchmark-game" / "engines" / "iresearch" / "build" / "bin" / \
        "search-benchmark-game-build"

    def rebuild(argv):
        if "index" in argv:
            built.unlink()
            built.write_text("built from the game's own sources")

    with pytest.raises(RuntimeError, match="^the game's driver replaced search-benchmark-game-build, so it did not "
                                           "measure this build$"):
        found["search-benchmark-game"].published(DriverRecorder(tmp_path / "r", during=rebuild))


def test_a_published_run_sets_up_its_python_and_names_what_did_not_finish(tmp_path):
    unit = SimpleNamespace(log=tmp_path / "log.txt", dir=tmp_path,
                           exec=lambda argv, cwd, env: proc.ProcResult(None, 9.0, stuck=True))
    run = published.Run(unit, build=None, bench="searchbench", scale="1b", entry="", ref="", work=tmp_path / "w",
                        log=lambda msg: None)
    with pytest.raises(RuntimeError, match=f"^make bench did not finish in time; stacks in {tmp_path}$"):
        run.sh(["make", "bench"], tmp_path)
    assert unit.log.read_text() == "$ make bench\n"
    calls = []
    run.sh = lambda argv, cwd, env=None: calls.append([str(a) for a in argv])
    assert run.venv(tmp_path / "venv", "-r", "requirements.txt") == tmp_path / "venv" / "bin" / "python"
    assert calls == [["python3", "-m", "venv", str(tmp_path / "venv")],
                     [str(tmp_path / "venv" / "bin" / "pip"), "install", "-q", "-r", "requirements.txt"]]
    with pytest.raises(RuntimeError, match="^searchbench wrote no result to .*results.json$"):
        run.load(tmp_path / "results.json")
    (tmp_path / "results.json").write_text('{"queries": []}')
    assert run.load(tmp_path / "results.json") == {"queries": []}
