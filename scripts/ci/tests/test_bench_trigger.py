import io
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import bench_cloud  # noqa: E402
import bench_trigger  # noqa: E402
import pytest  # noqa: E402
from testlib.bench import api  # noqa: E402
from testlib.suites import bench  # noqa: E402

REG = {
    "machines": {"a.small": {"arch": "x64"}, "b.large": {"arch": "x64"}, "g.arm": {"arch": "arm64"}},
    "benchmarks": {"clickbench": ["a.small", "b.large", "g.arm"], "searchbench": ["b.large"],
                   "tpch": ["a.small", "b.large"], "ssb": ["b.large"], "job": ["a.small"], "aws-only": ["a.small"]},
    "storages": {"clickbench": {"serenedb": "table", "serenedb-parquet": "Parquet, one file"}},
}


def benchmark(name, **members):
    return type(name, (api.Benchmark,), {"name": name, **members})(".", ".")


LOCAL = {b.name: b for b in (
    benchmark("clickbench", large_scale="full", scales={"ci": 1}),
    benchmark("searchbench", large_scale="1b", scales={"ci": 1}, published_datasets=True, aws_scale="large"),
    benchmark("tpch", large_scale="10", scales={"smoke": 0.01, "ci": 1.0}, factor_scale=True),
    benchmark("game", large_scale=None, scales={"ci": None}),
    benchmark("ssb", versus_base=False, published_datasets=True, scales={"ci": "sf10"}, dataset_size=re.compile(r"sf\d+")),
    benchmark("job", versus_base=False, published_datasets=True, scales={"ci": "full"}, dataset_size=re.compile("full")),
)}


def tick(body, *labels):
    for label in labels:
        assert f"- [ ] {label}\n" in body, label
        body = body.replace(f"- [ ] {label}\n", f"- [x] {label}\n")
    return body


def runs(form):
    labels = re.findall(r"^- \[ \] (.+)$", form, re.M)
    large = {label.split(":")[0] for label in labels if ": vs merge base, " in label}
    return [label for label in labels if not (label.endswith(": vs merge base (our CI server)")
                                              and label.split(":")[0] in large)]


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
    assert [label for label in labels if label.startswith(("ssb", "job"))] == ["ssb: AWS b.large (sf10)",
                                                                               "job: AWS a.small"]
    assert form.count("<details>") == form.count("</details>") == 10


def test_the_ticked_boxes_are_the_runs():
    form = bench_trigger.form(REG, LOCAL)
    body = tick(form, "clickbench: vs merge base, full (our CI server)",
                "clickbench: AWS a.small", "clickbench: AWS g.arm (arm64)", "clickbench: Parquet, one file",
                "searchbench: AWS b.large (1b)", "tpch: vs merge base (our CI server)", "tpch: AWS, all 2 machines")
    body = body.replace("- tpch scale factor: 1\n", "- tpch scale factor: 10 0.5\n")
    config, only, untick = bench_trigger.parse(body, REG, LOCAL)
    assert not only
    assert untick == ["clickbench: Parquet, one file", "clickbench: AWS a.small", "clickbench: AWS g.arm (arm64)",
                      "searchbench: AWS b.large (1b)", "tpch: AWS, all 2 machines"]
    assert config == {
        "BENCH": "clickbench tpch", "BENCH_SCALE": "clickbench=large tpch=10",
        "BENCH_AWS": [
            {"benchmark": "clickbench", "machines": "a.small g.arm", "scale": "ci", "storage": "serenedb-parquet"},
            {"benchmark": "searchbench", "machines": "b.large", "scale": "large", "storage": ""},
            {"benchmark": "tpch", "machines": "all", "scale": "10 0.5", "storage": ""}]}
    assert bench_trigger.summary(config, only) == (
        "benchmarks clickbench tpch clickbench=large tpch=10, AWS clickbench on a.small g.arm as serenedb-parquet, "
        "AWS searchbench on b.large, AWS tpch on all at 10 0.5")


def test_a_scale_factor_that_is_no_scale_stops_the_trigger_before_any_build():
    form = bench_trigger.form(REG, LOCAL)
    body = tick(form, "tpch: vs merge base (our CI server)").replace("- tpch scale factor: 1\n",
                                                                      "- tpch scale factor: 10 1o\n")
    with pytest.raises(SystemExit, match="tpch scale factor: 1o is not a scale of tpch"):
        bench_trigger.parse(body, REG, LOCAL)
    unticked = form.replace("- tpch scale factor: 1\n", "- tpch scale factor: 1o\n")
    assert bench_trigger.parse(unticked, REG, LOCAL)[0]["BENCH"] == ""


def test_a_comment_saved_with_crlf_reads_the_same():
    body = tick(bench_trigger.form(REG, LOCAL), "tpch: AWS a.small", "searchbench: vs merge base (our CI server)")
    body = body.replace("- tpch scale factor: 1\n", "- tpch scale factor: 10\n")
    assert bench_trigger.parse(body.replace("\n", "\r\n"), REG, LOCAL) == bench_trigger.parse(body, REG, LOCAL)
    assert bench_trigger.parse(body.replace("\n", "\r\n"), REG, LOCAL)[0]["BENCH_AWS"] == [
        {"benchmark": "tpch", "machines": "a.small", "scale": "10", "storage": ""}]


def test_only_the_boxes_of_the_benchmarks_section_are_read():
    form = tick(bench_trigger.form(REG, LOCAL), "clickbench: vs merge base (our CI server)")
    comment = f"- [x] Dev only (the amd64 dev config alone)\n\n{form}\n\n---\n- [x] **Trigger Jobs**\n"
    assert bench_trigger.parse(comment, REG, LOCAL)[0]["BENCH"] == "clickbench"
    assert bench_trigger.parse("- [x] Dev only\n\n---\n- [x] **Trigger Jobs**\n", REG, LOCAL)[0]["BENCH"] == ""


def test_a_comment_drawn_before_the_benchmark_boxes_changed_stops_the_trigger():
    old = ("- [ ] Dev only (the amd64 dev config alone)\n\n"
           "#### Benchmarks (a release build against its merge base)\n"
           "- [x] clickbench\n- [ ] searchbench\n"
           "- [ ] Large scale (searchbench 1b, clickbench full, vectorbench 10m; every benchmark when none is ticked)\n"
           "- [x] Benchmarks only (the ticked benchmarks, every one when none is ticked, without the build & test "
           "configs)\n\n---\n- [x] **Trigger Jobs**\n")
    with pytest.raises(SystemExit, match=r"no longer draws: Benchmarks only \(the ticked .*\); clickbench; untick "
                                         r"them, or label the PR spawn-build-bot"):
        bench_trigger.parse(old, REG, LOCAL)
    assert bench_trigger.parse(old.replace("[x]", "[ ]"), REG, LOCAL)[0]["BENCH"] == ""


def test_a_storage_is_one_of_the_aws_runs():
    form = bench_trigger.form(REG, LOCAL)
    for boxes in (["clickbench: table"], ["clickbench: Parquet, one file"],
                  ["clickbench: Parquet, one file", "clickbench: vs merge base (our CI server)"]):
        with pytest.raises(SystemExit, match=f"{boxes[0]}: a storage of the AWS runs, so tick an AWS machine"):
            bench_trigger.parse(tick(form, *boxes), REG, LOCAL)
    body = tick(form, "clickbench: Parquet, one file", "clickbench: vs merge base (our CI server)", "clickbench: AWS a.small")
    config = bench_trigger.parse(body, REG, LOCAL)[0]
    assert (config["BENCH"], config["BENCH_AWS"][0]["storage"]) == ("clickbench", "serenedb-parquet")


def test_a_run_vs_the_merge_base_takes_one_scale():
    body = tick(bench_trigger.form(REG, LOCAL), "searchbench: vs merge base (our CI server)",
                "searchbench: vs merge base, 1b (our CI server)")
    with pytest.raises(SystemExit, match="searchbench: tick one of its vs merge base boxes"):
        bench_trigger.parse(body, REG, LOCAL)


def test_benchmarks_only_runs_every_benchmark_vs_its_merge_base_when_none_is_ticked():
    form = bench_trigger.form(REG, LOCAL)
    assert bench_trigger.parse(form, REG, LOCAL) == ({"BENCH": "", "BENCH_SCALE": "", "BENCH_AWS": []}, False, [])
    config, only, untick = bench_trigger.parse(tick(form, bench_trigger.ONLY), REG, LOCAL)
    assert (config["BENCH"], only, untick) == ("all", True, [])
    assert bench_trigger.summary(config, only) == "benchmarks only"
    config, only, untick = bench_trigger.parse(tick(form, bench_trigger.ONLY, "aws-only: AWS a.small"), REG, LOCAL)
    assert (config["BENCH"], [r["benchmark"] for r in config["BENCH_AWS"]], only) == ("", ["aws-only"], True)
    assert untick == ["aws-only: AWS a.small", bench_trigger.ONLY]
    assert bench_trigger.summary(config, only) == "AWS aws-only on a.small"
    _, _, untick = bench_trigger.parse(tick(form, bench_trigger.ONLY, "aws-only: AWS a.small",
                                            "game: vs merge base (our CI server)"), REG, LOCAL)
    assert untick == ["aws-only: AWS a.small"]
    every = [label for label in re.findall(r"^- \[ \] (.+)$", form, re.M) if "vs merge base (our CI" in label]
    config, _, _ = bench_trigger.parse(tick(form, *every), REG, LOCAL)
    assert config["BENCH"] == "clickbench searchbench tpch game"


def test_every_box_of_the_real_form_is_a_run_the_aws_plan_takes():
    reg = bench_cloud.registry()
    local = {b.name: b for b in bench.discover(ROOT)}
    form = bench_trigger.form(reg, local)
    labels = re.findall(r"^- \[ \] (.+)$", form, re.M)
    assert len(labels) == len(set(labels))
    config, _, _ = bench_trigger.parse(tick(form, *runs(form)), reg, local)
    assert sorted(config["BENCH"].split()) == sorted(name for name, b in local.items() if b.versus_base)
    assert {r["benchmark"] for r in config["BENCH_AWS"]} == set(reg["benchmarks"])
    for run in config["BENCH_AWS"]:
        assert bench_cloud.plan(reg, run["benchmark"], run["machines"], run["scale"], run["storage"])


def test_the_trigger_runs_on_the_standard_library_alone():
    script = [sys.executable, "-S", "-I", str(ROOT / "scripts" / "ci" / "bench_trigger.py")]
    form = subprocess.run([*script, "form"], capture_output=True, text=True, timeout=120)
    assert form.returncode == 0, form.stderr
    parsed = subprocess.run([*script, "parse"], input=tick(form.stdout, *runs(form.stdout)), capture_output=True,
                            text=True, timeout=120)
    assert parsed.returncode == 0, parsed.stderr


def test_a_comment_with_no_benchmark_box_ticked_loads_no_benchmark_code():
    script = str(ROOT / "scripts" / "ci" / "bench_trigger.py")
    probe = (f"import runpy, sys; sys.path.insert(0, {str(ROOT / 'scripts' / 'ci')!r}); import bench_cloud; "
             f"bench_cloud.registry = lambda *a: 1 / 0; sys.modules['testlib.suites.bench'] = None; "
             f"sys.argv = [{script!r}, 'parse']; runpy.run_path({script!r}, run_name='__main__')")
    comment = (f"- [x] Dev only\n\n<details><summary>Benchmarks</summary>\n\n- [ ] clickbench: table\n\n"
               f"- [ ] {bench_trigger.ONLY}\n\n</details>\n\n---\n- [x] **Trigger Jobs**\n")
    res = subprocess.run([sys.executable, "-I", "-c", probe], input=comment, capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    assert res.stdout.splitlines()[0] == 'config={"BENCH":"","BENCH_SCALE":"","BENCH_AWS":[]}'
    ticked = comment.replace(f"- [ ] {bench_trigger.ONLY}", f"- [x] {bench_trigger.ONLY}")
    res = subprocess.run([sys.executable, "-I", "-c", probe], input=ticked, capture_output=True, text=True, timeout=60)
    assert res.returncode != 0 and "ZeroDivisionError" in res.stderr


def test_the_command_prints_the_options_of_the_build(monkeypatch, capsys):
    monkeypatch.setattr(bench_cloud, "registry", lambda: REG)
    monkeypatch.setattr(bench, "discover", lambda root: list(LOCAL.values()))
    assert bench_trigger.main(["form"]) == 0
    form = capsys.readouterr().out
    monkeypatch.setattr(sys, "stdin", io.StringIO(tick(form, "searchbench: vs merge base, 1b (our CI server)")))
    assert bench_trigger.main(["parse"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        'config={"BENCH":"searchbench","BENCH_SCALE":"searchbench=large","BENCH_AWS":[]}', "only=false",
        "summary=benchmarks searchbench searchbench=large", "untick=[]"]
