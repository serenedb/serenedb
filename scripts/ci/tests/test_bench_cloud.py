import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import bench_cloud  # noqa: E402
import ci  # noqa: E402
from testlib.suites import bench  # noqa: E402

REG = {
    "machines": {"a.small": {"arch": "x64"}, "b.large": {"arch": "x64"}, "g.arm": {"arch": "arm64"}},
    "benchmarks": {"tpch": ["a.small", "g.arm"], "clickbench": ["a.small", "b.large", "g.arm"],
                   "searchbench": ["b.large"]},
    "storages": {"clickbench": {"serenedb": "table", "serenedb-parquet": "Parquet, one file"}},
}


def test_a_target_is_a_pr_or_any_ref_of_the_repository():
    asked = []

    def api(path):
        asked.append(path)
        return {"head": {"sha": "f" * 40}} if "/pulls/" in path else {"sha": "e" * 40}

    assert bench_cloud.resolve("#123", "o/r", api) == ("f" * 40, "123")
    assert bench_cloud.resolve(" #45 ", "o/r", api) == ("f" * 40, "45")
    assert bench_cloud.resolve("202612", "o/r", api) == ("e" * 40, "")
    assert bench_cloud.resolve("v26.12.1", "o/r", api) == ("e" * 40, "")
    assert bench_cloud.resolve("1234567abc", "o/r", api) == ("e" * 40, "")
    assert asked == ["repos/o/r/pulls/123", "repos/o/r/pulls/45", "repos/o/r/commits/202612",
                     "repos/o/r/commits/v26.12.1", "repos/o/r/commits/1234567abc"]
    with pytest.raises(SystemExit, match="nothing to benchmark"):
        bench_cloud.resolve("  ", "o/r", api)


def test_the_runs_are_the_benchmarks_machines_times_its_scales():
    runs = bench_cloud.plan(REG, "tpch", "all", "ci 10 ci")
    assert runs == [{"benchmark": "tpch", "machine": "a.small", "arch": "x64", "scale": "ci", "storage": ""},
                    {"benchmark": "tpch", "machine": "a.small", "arch": "x64", "scale": "10", "storage": ""},
                    {"benchmark": "tpch", "machine": "g.arm", "arch": "arm64", "scale": "ci", "storage": ""},
                    {"benchmark": "tpch", "machine": "g.arm", "arch": "arm64", "scale": "10", "storage": ""}]
    with pytest.raises(SystemExit, match="tpch runs on a.small, g.arm, or all of them, not b.large"):
        bench_cloud.plan(REG, "tpch", "a.small b.large", "ci")
    assert bench_cloud.plan(REG, "tpch", "ALL a.small", "ci") == bench_cloud.plan(REG, "tpch", "all", "ci")
    with pytest.raises(SystemExit, match="vectorbench has no machines"):
        bench_cloud.plan(REG, "vectorbench", "all", "ci")
    with pytest.raises(SystemExit, match="no scale"):
        bench_cloud.plan(REG, "tpch", "all", " ")
    with pytest.raises(SystemExit, match="tpch has one storage"):
        bench_cloud.plan(REG, "tpch", "all", "ci", "serenedb")


def test_a_scale_factor_is_checked_before_anything_is_built():
    assert [r["scale"] for r in bench_cloud.plan(REG, "tpch", "a.small", "smoke ci large 0.5 .25 10")] == [
        "smoke", "ci", "large", "0.5", ".25", "10"]
    with pytest.raises(SystemExit, match="a scale of tpch is smoke, ci, large or a scale factor .* not abc 0 1/2 -1 1e3"):
        bench_cloud.plan(REG, "tpch", "a.small", "10 abc 0 1/2 -1 1e3")


def test_a_run_without_machines_takes_the_benchmarks_first_one():
    assert [r["machine"] for r in bench_cloud.plan(REG, "tpch", " ", "ci")] == ["a.small"]
    assert [r["machine"] for r in bench_cloud.plan(REG, "searchbench", "", "ci")] == ["b.large"]


def test_a_searchbench_scale_is_a_dataset_of_serenedb_searchbench():
    runs = bench_cloud.plan(REG, "searchbench", "all", "smoke ci large 10b 100k ci")
    assert [r["scale"] for r in runs] == ["10m", "100m", "1b", "10b", "100k"]
    with pytest.raises(SystemExit, match="a scale of searchbench is smoke, ci, large or a dataset .* not 7 1x"):
        bench_cloud.plan(REG, "searchbench", "all", "1b 7 1x")
    with pytest.raises(SystemExit, match="searchbench has one storage"):
        bench_cloud.plan(REG, "searchbench", "all", "ci", "view")


def test_a_vectorbench_scale_is_a_size_of_its_published_dataset():
    reg = {**REG, "benchmarks": {"vectorbench": ["b.large"]}}
    assert [r["scale"] for r in bench_cloud.plan(reg, "vectorbench", "", "smoke ci large 247m")] == [
        "100k", "1m", "10m", "247m"]
    with pytest.raises(SystemExit, match="a scale of vectorbench is .* such as 10m, not wiki-v3-1024-1m"):
        bench_cloud.plan(reg, "vectorbench", "", "wiki-v3-1024-1m")


def test_the_search_game_runs_its_whole_corpus():
    reg = {**REG, "benchmarks": {"search-benchmark-game": ["a.small"]}}
    assert bench_cloud.plan(reg, "search-benchmark-game", "", "ci 10") == [
        {"benchmark": "search-benchmark-game", "machine": "a.small", "arch": "x64", "scale": "full", "storage": ""}]


def test_dataset_scales_take_the_rows_they_take_on_our_box():
    found = {b.name: b for b in bench.discover(ROOT)}
    unit = {"k": 10**3, "m": 10**6, "b": 10**9}
    for name, scales in bench_cloud.DATASET_SCALES.items():
        ours = found[name]
        for scale, dataset in scales.items():
            if scale == "large":
                assert dataset == ours.large_scale, name
                continue
            rows = ours.scales[scale]
            rows = rows[0] if isinstance(rows, tuple) else rows
            assert rows == int(dataset[:-1]) * unit[dataset[-1]], (name, scale)


def test_clickbench_runs_all_of_its_data_once_per_storage():
    assert bench_cloud.plan(REG, "clickbench", "b.large b.large", "ci 10") == [
        {"benchmark": "clickbench", "machine": "b.large", "arch": "x64", "scale": "full", "storage": "serenedb"}]
    runs = bench_cloud.plan(REG, "clickbench", "a.small g.arm", "", "serenedb serenedb-parquet serenedb")
    assert [(r["machine"], r["storage"]) for r in runs] == [
        ("a.small", "serenedb"), ("a.small", "serenedb-parquet"), ("g.arm", "serenedb"), ("g.arm", "serenedb-parquet")]
    with pytest.raises(SystemExit, match="clickbench stores its data as serenedb, serenedb-parquet, not duckdb"):
        bench_cloud.plan(REG, "clickbench", "all", "", "serenedb duckdb")


def test_the_plan_prints_the_outputs_of_the_workflow(monkeypatch, capsys):
    monkeypatch.setattr(bench_cloud, "registry", lambda: REG)
    monkeypatch.setattr(bench_cloud, "gh_api", lambda path: {"head": {"sha": "abc"}})
    assert bench_cloud.main(["--target", "#7", "--repo", "o/r", "--benchmark", "tpch", "--machines", "g.arm"]) == 0
    out = dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())
    run = '[{"benchmark":"tpch","machine":"g.arm","arch":"arm64","scale":"ci","storage":""}]'
    assert out == {"sha": "abc", "pr": "7", "branch": "", "matrix": run, "arm64": run, "x64": "[]"}


@pytest.mark.parametrize("target,branch", [("main", "main"), ("v26.12.1", "v26.12.1"), ("DEF012", ""), ("def0123", "")])
def test_the_results_name_a_branch_only_when_the_target_is_one(monkeypatch, capsys, target, branch):
    monkeypatch.setattr(bench_cloud, "registry", lambda: REG)
    monkeypatch.setattr(bench_cloud, "gh_api", lambda path: {"sha": "def0123456789"})
    assert bench_cloud.main(["--target", target, "--repo", "o/r", "--benchmark", "tpch"]) == 0
    assert dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())["branch"] == branch


def test_runs_of_several_benchmarks_take_one_plan_and_one_build(monkeypatch, capsys):
    monkeypatch.setattr(bench_cloud, "registry", lambda: REG)
    monkeypatch.setattr(bench_cloud, "gh_api", lambda path: {"sha": "def"})
    runs = [{"benchmark": "clickbench", "machines": "b.large", "scale": "ci", "storage": "serenedb-parquet"},
            {"benchmark": "tpch", "machines": "all", "scale": "1 10", "storage": ""}]
    assert bench_cloud.main(["--target", "main", "--repo", "o/r", "--runs", json.dumps(runs)]) == 0
    out = dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())
    assert [(r["benchmark"], r["machine"], r["scale"], r["storage"]) for r in json.loads(out["matrix"])] == [
        ("clickbench", "b.large", "full", "serenedb-parquet"), ("tpch", "a.small", "1", ""), ("tpch", "a.small", "10", ""),
        ("tpch", "g.arm", "1", ""), ("tpch", "g.arm", "10", "")]
    assert [[r["machine"] for r in json.loads(out[arch])] for arch in ("x64", "arm64")] == [
        ["b.large", "a.small", "a.small"], ["g.arm", "g.arm"]]
    with pytest.raises(SystemExit, match="vectorbench has no machines"):
        bench_cloud.main(["--target", "main", "--repo", "o/r", "--runs", '[{"benchmark": "vectorbench"}]'])


def test_every_benchmark_machine_list_is_in_the_registry_the_workflow_reads():
    reg = bench_cloud.registry()
    for name, machines in reg["benchmarks"].items():
        assert bench_cloud.plan(reg, name, "all", "ci"), name


def test_results_measured_on_aws_stay_out_of_the_history_of_our_boxes(tmp_path, monkeypatch):
    bench_dir = tmp_path / "test-bench-1of1" / "bench"
    (bench_dir / "tpch").mkdir(parents=True)
    (bench_dir.parent / "meta.json").write_text(json.dumps({"sha": "abc", "branch": "main", "arch": "x86_64",
                                                            "started": 0}))
    (bench_dir / "summary.json").write_text(json.dumps({"info": {"box": {"host": "ip-10-0-0-1"}, "head": {}}}))
    (bench_dir / "tpch" / "cases.jsonl").write_text(json.dumps({"case": "Q01"}) + "\n")
    names = []
    monkeypatch.setattr(ci.store, "jsonl_to_parquet", lambda src, dest: Path(dest).write_text(""))
    monkeypatch.setattr(ci.store, "put", lambda name, src: names.append(name))
    ci.main(["bench-results", "--dir", str(bench_dir), "--run", "7-1-10-c6a.metal", "--prefix", "bench/cloud/tpch"])
    ci.main(["bench-results", "--dir", str(bench_dir), "--run", "8-1"])
    assert names == ["bench/cloud/tpch/1970-01-01/7-1-10-c6a.metal-main-x86_64-cases.parquet",
                     "bench/1970-01-01/8-1-main-x86_64-cases.parquet"]
