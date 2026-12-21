import io
import re
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import bench_cloud  # noqa: E402
import bench_trigger  # noqa: E402
from testlib.suites import bench  # noqa: E402

REG = {
    "machines": {"a.small": {"arch": "x64"}, "b.large": {"arch": "x64"}, "g.arm": {"arch": "arm64"}},
    "benchmarks": {"clickbench": ["a.small", "b.large", "g.arm"], "searchbench": ["b.large"],
                   "tpch": ["a.small", "b.large"], "aws-only": ["a.small"]},
    "storages": {"clickbench": {"serenedb": "table", "serenedb-parquet": "Parquet, one file"}},
}
LOCAL = {
    "clickbench": SimpleNamespace(name="clickbench", large_scale="full", scales={"ci": 1}, default_scale="ci"),
    "searchbench": SimpleNamespace(name="searchbench", large_scale="1b", scales={"ci": 1}, default_scale="ci"),
    "tpch": SimpleNamespace(name="tpch", large_scale="10", scales={"smoke": 0.01, "ci": 1.0}, default_scale="ci",
                            factor_scale=True),
    "game": SimpleNamespace(name="game", large_scale=None, scales={"ci": None}, default_scale="ci"),
}


def tick(body, *labels):
    for label in labels:
        assert f"- [ ] {label}\n" in body, label
        body = body.replace(f"- [ ] {label}\n", f"- [x] {label}\n")
    return body


def test_each_benchmark_gets_its_own_boxes():
    form = bench_trigger.form(REG, LOCAL)
    labels = re.findall(r"^- \[ \] (.+)$", form, re.M)
    assert len(labels) == len(set(labels))
    assert labels[:9] == [
        "clickbench: table", "clickbench: Parquet, one file",
        "clickbench: vs merge base (our CI server)", "clickbench: vs merge base, full (our CI server)",
        "clickbench: AWS, all 3 machines",
        "clickbench: AWS a.small", "clickbench: AWS b.large", "clickbench: AWS g.arm (arm64)",
        "searchbench: vs merge base (our CI server)"]
    assert "searchbench: AWS b.large (1b)" in labels and "tpch: vs merge base, 10 (our CI server)" not in labels
    assert "- tpch scale factor: 1\n" in form
    assert labels[-1] == bench_trigger.ONLY
    assert "aws-only: vs merge base (our CI server)" not in labels and "aws-only: AWS a.small" in labels
    assert form.count("<details>") == form.count("</details>") == 8


def test_the_ticked_boxes_are_the_runs():
    form = bench_trigger.form(REG, LOCAL)
    body = tick(form, "clickbench: vs merge base (our CI server)", "clickbench: vs merge base, full (our CI server)",
                "clickbench: AWS a.small", "clickbench: AWS g.arm (arm64)", "clickbench: Parquet, one file",
                "searchbench: AWS b.large (1b)", "tpch: vs merge base (our CI server)", "tpch: AWS, all 2 machines")
    body = body.replace("- tpch scale factor: 1\n", "- tpch scale factor: 10 0.5\n")
    config, only = bench_trigger.parse(body, REG, LOCAL)
    assert not only
    assert config == {
        "BENCH": "clickbench tpch", "BENCH_SCALE": "clickbench=large tpch=10",
        "BENCH_AWS": [
            {"benchmark": "clickbench", "machines": "a.small g.arm", "scale": "ci", "storage": "serenedb-parquet"},
            {"benchmark": "searchbench", "machines": "b.large", "scale": "large", "storage": ""},
            {"benchmark": "tpch", "machines": "all", "scale": "10 0.5", "storage": ""}]}
    assert bench_trigger.summary(config, only) == (
        "benchmarks clickbench tpch clickbench=large tpch=10, AWS clickbench on a.small g.arm as serenedb-parquet, "
        "AWS searchbench on b.large, AWS tpch on all at 10 0.5")


def test_a_benchmark_ticked_only_in_its_storage_runs_vs_its_merge_base():
    body = tick(bench_trigger.form(REG, LOCAL), "clickbench: table")
    assert bench_trigger.parse(body, REG, LOCAL)[0] == {"BENCH": "clickbench", "BENCH_SCALE": "", "BENCH_AWS": []}


def test_benchmarks_only_runs_every_benchmark_vs_its_merge_base_when_none_is_ticked():
    form = bench_trigger.form(REG, LOCAL)
    assert bench_trigger.parse(form, REG, LOCAL) == ({"BENCH": "", "BENCH_SCALE": "", "BENCH_AWS": []}, False)
    config, only = bench_trigger.parse(tick(form, bench_trigger.ONLY), REG, LOCAL)
    assert (config["BENCH"], only) == ("all", True)
    assert bench_trigger.summary(config, only) == "benchmarks only"
    config, only = bench_trigger.parse(tick(form, bench_trigger.ONLY, "aws-only: AWS a.small"), REG, LOCAL)
    assert (config["BENCH"], [r["benchmark"] for r in config["BENCH_AWS"]], only) == ("", ["aws-only"], True)


def test_every_box_of_the_real_form_is_a_run_the_aws_plan_takes():
    reg = bench_cloud.registry()
    local = {b.name: b for b in bench.discover(ROOT)}
    form = bench_trigger.form(reg, local)
    labels = re.findall(r"^- \[ \] (.+)$", form, re.M)
    assert len(labels) == len(set(labels))
    config, _ = bench_trigger.parse(tick(form, *labels), reg, local)
    assert config["BENCH"] == "all"
    assert {r["benchmark"] for r in config["BENCH_AWS"]} == set(reg["benchmarks"])
    for run in config["BENCH_AWS"]:
        assert bench_cloud.plan(reg, run["benchmark"], run["machines"], run["scale"], run["storage"])


def test_the_command_prints_the_options_of_the_build(monkeypatch, capsys):
    monkeypatch.setattr(bench_cloud, "registry", lambda: REG)
    monkeypatch.setattr(bench, "discover", lambda root: list(LOCAL.values()))
    assert bench_trigger.main(["form"]) == 0
    form = capsys.readouterr().out
    monkeypatch.setattr(sys, "stdin", io.StringIO(tick(form, "searchbench: vs merge base, 1b (our CI server)")))
    assert bench_trigger.main(["parse"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        'config={"BENCH":"searchbench","BENCH_SCALE":"searchbench=large","BENCH_AWS":[]}', "only=false",
        "summary=benchmarks searchbench searchbench=large"]
