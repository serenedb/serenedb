import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import bench_cloud  # noqa: E402
import bench_trigger  # noqa: E402
import ci  # noqa: E402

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


def job_checkout(workflow, job, tmp_path):
    text = (ROOT / ".github" / "workflows" / workflow).read_text()
    steps = re.search(rf"^  {re.escape(job)}:\n(.*?)(?=^  \S|\Z)", text, re.M | re.S).group(1)
    listed = re.search(r"sparse-checkout: (?:\|\n((?:[ \t]+\S+\n)+)|(\S+)\n)", steps)
    paths = (listed.group(1) or listed.group(2)).split()
    files = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--", *paths], capture_output=True, text=True,
                           check=True).stdout.split("\0")
    for name in filter(None, files):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, tmp_path / name)
    return tmp_path


def test_the_plan_job_checks_out_every_file_the_plan_reads(tmp_path):
    checkout = job_checkout("bench-cloud.yml", "plan", tmp_path)
    probe = ("import json, sys; sys.path.insert(0, 'scripts/ci'); import bench_cloud; reg = bench_cloud.registry(); "
             "print(json.dumps([r for b in reg['benchmarks'] for r in bench_cloud.plan(reg, b, 'all', 'large')]))")
    res = subprocess.run([sys.executable, "-I", "-c", probe], cwd=checkout, capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    reg = bench_cloud.registry()
    assert json.loads(res.stdout) == [r for b in reg["benchmarks"] for r in bench_cloud.plan(reg, b, "all", "large")]


def test_the_report_job_checks_out_every_file_the_table_reads(tmp_path):
    checkout = job_checkout("bench-cloud.yml", "report", tmp_path / "checkout")
    found = tmp_path / "results" / "bench-cloud-tpch-10-c6a.metal"
    (found / "bench" / "tpch").mkdir(parents=True)
    job = {"benchmark": "tpch", "label": "10", "machine": "c6a.metal"}
    (found / "bench" / "tpch" / "comparison.json").write_text(json.dumps({**job, "note": "No earlier run."}))
    (found / "cost.json").write_text(json.dumps({**job, "usd": {"total": 0.42}}))
    res = subprocess.run([sys.executable, "-I", "scripts/ci/bench_report.py", "table", "--dir", str(tmp_path / "results")],
                         cwd=checkout, capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    assert res.stdout.splitlines()[:5] == ["#### tpch 10", "", "| on | place | this run | best other | cost |",
                                           "| --- | ---: | ---: | --- | ---: |", "| c6a.metal | | | No earlier run. | $0.42 |"]


FAKE_PYTHON = """import json, os, sys
from pathlib import Path
with open(os.environ["FAKE_CALLS"], "a") as f:
    f.write(json.dumps([Path(sys.argv[0]).name, *sys.argv[1:]]) + "\\n")
argv = sys.argv[1:]
if argv[0] == "fetch":
    print("/bundle")
    sys.exit(int(os.environ.get("FAKE_FETCH_RC", "0")))
out = Path(argv[argv.index("--out") + 1]) if "--out" in argv else None
if Path(sys.argv[0]).name == "test.py":
    found = out / "bench" / argv[argv.index("--test") + 1].split(":")[1]
    found.mkdir(parents=True)
    (found / "result.json").write_text("{}")
    sys.exit(int(os.environ.get("FAKE_TEST_RC", "0")))
if out:
    out.mkdir(parents=True, exist_ok=True)
    for kind in {"cost": ["cost"], "compare": ["comparison", "rows"]}.get(argv[0], []):
        (out / f"{kind}.json").write_text("{}")
"""


def cloud_job(tmp_path, benchmark, machine, env):
    work = tmp_path / "work"
    (work / "scripts" / "ci").mkdir(parents=True)
    for name in ("bench_cloud.sh", "bench_machines.json"):
        shutil.copy(ROOT / "scripts" / "ci" / name, work / "scripts" / "ci" / name)
    for name in ("ci.py", "bench_report.py", "test.py"):
        (work / "scripts" / "ci" / name).write_text(FAKE_PYTHON)
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "sudo").write_text('#!/bin/sh\necho "$@" >> "$FAKE_CALLS.sudo"\n')
    (tmp_path / "bin" / "sudo").chmod(0o755)
    calls = tmp_path / "calls.jsonl"
    environ = {"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin", "HOME": str(tmp_path), "GITHUB_ACTIONS": "true",
               "SDB_STORE_S3": "s3://bucket", "SDB_RUN_ID": "9-1", "FAKE_CALLS": str(calls), **env}
    res = subprocess.run(["bash", "scripts/ci/bench_cloud.sh", "sha256:abc", benchmark, "10", "serenedb", machine],
                         cwd=work, env=environ, capture_output=True, text=True, timeout=60)
    return res, [json.loads(line) for line in calls.read_text().splitlines()]


@pytest.mark.parametrize("benchmark, machine, swap", [("clickbench", "c6a.metal", True), ("ssb", "t3a.small", True),
                                                      ("searchbench", "m7i.8xlarge", False)])
def test_every_benchmark_has_clickbenchs_swap_on_the_machines_clickbench_publishes_for(tmp_path, benchmark, machine, swap):
    res, _ = cloud_job(tmp_path, benchmark, machine, {})
    assert res.returncode == 0, res.stderr
    assert ("swapon /swapfile" in (tmp_path / "calls.jsonl.sudo").read_text().splitlines()) == swap


@pytest.mark.parametrize("benchmark, env, rc, stored", [
    ("tpch", {}, 0, ["", "-comparison", "-rows", "-cost"]),
    ("tpch", {"FAKE_TEST_RC": "2"}, 2, ["-cost"]),
    ("clickbench", {"FAKE_FETCH_RC": "1"}, 1, ["-cost"])])
def test_a_benchmark_job_prices_its_vm_however_it_ends_and_stores_the_cost_beside_its_result(
        tmp_path, benchmark, env, rc, stored):
    days = {time.strftime("%Y-%m-%d", time.gmtime())}
    res, found = cloud_job(tmp_path, benchmark, "c6a.metal", env)
    days.add(time.strftime("%Y-%m-%d", time.gmtime()))
    assert res.returncode == rc, res.stderr
    cost = next(c for c in found if c[:2] == ["bench_report.py", "cost"])
    label = "serenedb" if benchmark == "clickbench" else "10"
    assert cost[2:] == ["--benchmark", benchmark, "--label", label, "--machine", "c6a.metal", "--out", "out/bench-cloud"]
    uploads = [c[3] for c in found if c[:2] == ["ci.py", "upload"]]
    assert uploads in ([f"bench/cloud/{benchmark}/{day}/9-1-{label}-c6a.metal{kind}.json" for kind in stored]
                       for day in days)
    assert found[-1][:2] == ["ci.py", "upload"] and found[-1][2] == "out/bench-cloud/cost.json"


def test_the_trigger_job_checks_out_every_file_the_form_reads(tmp_path):
    checkout = job_checkout("pr-build-trigger.yml", "handle", tmp_path)
    res = subprocess.run([sys.executable, "-I", "scripts/ci/bench_trigger.py", "form"], cwd=checkout,
                         capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    assert res.stdout == bench_trigger.form(bench_cloud.registry(), bench_cloud.benchmarks()) + "\n"


def test_the_search_game_runs_its_whole_corpus():
    reg = {**REG, "benchmarks": {"search-benchmark-game": ["a.small"]}}
    assert bench_cloud.plan(reg, "search-benchmark-game", "", "ci 10") == [
        {"benchmark": "search-benchmark-game", "machine": "a.small", "arch": "x64", "scale": "full", "storage": ""}]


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
