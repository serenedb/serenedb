import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

import report  # noqa: E402


def shard(config, arch="x86_64", check=""):
    return {"config": config, "arch": arch, "check": check, "duration": 60, "shard": "1/1",
            "plan": "p"}


def unit(config, status, arch="x86_64", check=""):
    return {"unit": f"{config}:u", "config": config, "arch": arch, "check": check, "status": status,
            "attempt": 0, "member_of": "", "wrapper": False, "detail": "", "signature": ""}


def entry(run, verdict):
    return {"run": run, "url": f"https://example.com/runs/{run}", "sha": f"sha{run}",
            "options": "default", "verdict": verdict, "time": f"t{run}"}


def test_the_comment_shows_the_latest_report_and_folds_the_earlier_runs():
    first = report.render_comment("### CI results · first\n", report.updated_history("", entry("1", "✅")))
    second = report.render_comment("### CI results · second\n",
                                   report.updated_history(first, entry("2", "❌ 1 flaky")))
    third = report.render_comment("### CI results · third\n",
                                  report.updated_history(second, entry("3", "✅")))
    assert third.startswith(report.MARKER)
    assert "### CI results · third" in third and "### CI results · second" not in third
    assert "<details><summary>Previous runs (2)</summary>" in third
    rows = [line for line in third.splitlines() if line.startswith("| [")]
    assert rows == ["| [2](https://example.com/runs/2) | `sha2` | default | ❌ 1 flaky | t2 |",
                    "| [1](https://example.com/runs/1) | `sha1` | default | ✅ | t1 |"]


def test_a_rerun_of_the_same_run_replaces_its_entry():
    first = report.render_comment("report\n", report.updated_history("", entry("1", "❌ 1 failed")))
    again = report.updated_history(first, entry("1", "✅"))
    assert [h["verdict"] for h in again] == ["✅"]


def test_the_history_keeps_the_newest_runs():
    comment = ""
    for run in range(report.KEEP_RUNS + 1):
        comment = report.render_comment("report\n", report.updated_history(comment, entry(str(run), "✅")))
    kept = report.updated_history(comment, entry("next", "✅"))
    assert [h["run"] for h in kept] == [str(r) for r in range(2, report.KEEP_RUNS + 1)] + ["next"]


def test_run_options_name_the_ticked_boxes():
    assert report.run_options({"LOCATION": "all", "EVERYTHING": True, "CORPUS": False,
                               "IRESEARCH_SANITIZERS": "true", "PR_SHA": "abc"}) == (
        "everything, iresearch sanitizers, all architectures")
    assert report.run_options({"LOCATION": "linux-amd64", "BUGFIX": False}) == "default"
    assert report.run_options({"LOCATION": "dev-only", "CORPUS": True}) == "corpus, dev only"
    assert report.run_options({"LOCATION": "linux-amd64", "BUILD_CONFIG": '{"FLAKY_RUNS": 3}'}) == (
        "flaky check 3 runs")
    assert report.run_options({"LOCATION": "linux-amd64", "BUILD_CONFIG": '{"FLAKY_RUNS": 1}'}) == "default"


def test_a_failed_job_is_listed_only_when_its_test_lines_do_not_show_it():
    needs = {"asan": {"result": "failure"}, "dev": {"result": "failure"},
             "image": {"result": "failure"}, "perf": {"result": "success"}}
    body, _ = report.build_report([shard("asan"), shard("dev"), shard("perf")],
                                  [unit("asan", "flaky"), unit("dev", "passed"),
                                   unit("perf", "passed")],
                                  needs, "https://example.com/runs/1")
    assert "- ❌ **asan/x86_64**: 0 passed, 0 failed, 1 flaky" in body
    assert "**asan**:" not in body
    assert "- ❌ **dev**: failure outside the tests" in body
    assert "- ❌ **image**: failure\n" in body
    assert "**perf**:" not in body


def test_a_failed_job_finds_its_arm64_and_check_results():
    needs = {"perf-arm64": {"result": "failure"}, "bugfix": {"result": "failure"},
             "tsan": {"result": "failure"}}
    body, _ = report.build_report([shard("perf", "aarch64"), shard("dev", "x86_64", "bugfix")],
                                  [unit("perf", "failed", "aarch64"), unit("dev", "failed", "x86_64", "bugfix")],
                                  needs, "https://example.com/runs/1")
    assert "**perf-arm64**" not in body and "**bugfix**" not in body
    assert "- ❌ **tsan**: failure before any test result" in body


def test_a_job_that_got_no_machine_makes_the_run_red_and_a_skipped_one_does_not():
    needs = {"perf": {"result": "success"}, "macos": {"result": "abandoned"}, "release": {"result": "skipped"}}
    body, summary = report.build_report([shard("perf")], [unit("perf", "passed")], needs, "https://example.com/runs/1")
    assert "- ❌ **macos**: GitHub had no machine for it" in body
    assert "release" not in body
    assert summary["verdict"].startswith("❌")
    assert report.statuses(needs)["tests"] == "failure"


def test_the_benchmarks_stay_out_of_the_verdict_and_the_status_of_the_tests(tmp_path, monkeypatch):
    shards = [shard("perf"), shard("bench")]
    needs = {"perf": {"result": "success"}, "bench": {"result": "failure"}}
    body, summary = report.build_report(shards, [unit("perf", "passed"), unit("bench", "failed")],
                                        needs, "https://example.com/runs/1")
    assert summary["verdict"] == "✅ · benchmarks ❌"
    assert "- ❌ **bench/x86_64**: 0 passed, 1 failed" in body
    assert report.statuses(needs) == {"tests": "success", "bench": "failure"}
    needs = {"perf": {"result": "failure"}, "bench": {"result": "success"}}
    _, summary = report.build_report(shards, [unit("perf", "failed"), unit("bench", "passed")],
                                     needs, "https://example.com/runs/1")
    assert summary["verdict"] == "❌ 1 failed"
    assert report.statuses(needs) == {"tests": "failure", "bench": "success"}
    assert report.statuses({"prepare": {"result": "cancelled"}, "bench": {"result": "skipped"}}) == (
        {"tests": "failure", "bench": "failure"})
    _, summary = report.build_report([], [], {"bench": {"result": "failure"}}, "https://example.com/runs/1")
    assert summary["verdict"] == "✅ · benchmarks ❌"

    (tmp_path / "results").mkdir()
    outputs = tmp_path / "outputs"
    outputs.write_text("earlier=1\n")
    monkeypatch.setenv("NEEDS", '{"dev": {"result": "success"}, "bench": {"result": "failure"}}')
    monkeypatch.delenv("PR_NUMBER", raising=False)
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.setattr(sys, "argv", ["report.py", "--results", str(tmp_path / "results"),
                                      "--status", str(outputs), "--out", str(tmp_path / "report.md")])
    report.main()
    assert outputs.read_text() == "earlier=1\ntests=success\nbench=failure\n"


def test_the_coverage_comes_from_the_coverage_job_and_never_a_test_summary(tmp_path, monkeypatch):
    shard = tmp_path / "results" / "results-dev-linux-amd64-1of4" / "test-dev-1of4"
    shard.mkdir(parents=True)
    (shard / "summary.txt").write_text("dev/x86_64 shard 1/4: 9 passed")
    job = tmp_path / "coverage" / "coverage-dev-linux-amd64" / "coverage-dev"
    job.mkdir(parents=True)
    (job / "summary.txt").write_text("coverage dev/x86_64: 90% lines")
    (job / "coverage.json").write_text('{"uncovered": [{"kind": "line", "file": "a.cpp", "line": 7}]}')
    monkeypatch.setenv("NEEDS", '{"dev": {"result": "success"}}')
    monkeypatch.delenv("PR_NUMBER", raising=False)
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.setattr(sys, "argv", ["report.py", "--results", str(tmp_path / "results"), "--coverage",
                                      str(tmp_path / "coverage"), "--out", str(tmp_path / "report.md")])
    report.main()
    text = (tmp_path / "report.md").read_text()
    assert "coverage dev/x86_64: 90% lines" in text and "`a.cpp:7`" in text and "9 passed" not in text


GITHUB_COMMENT_LIMIT = 65536


def coverage_report(files):
    summary = ("coverage dev/x86_64: lines 1/2, functions 1/2, branches 1/2, MC/DC 1/2\nuncovered: "
               + "  ".join(f"src/file_{i}.cpp:{i}-{i + 5},{i + 9}" for i in range(files)))
    coverage = [{"summary": summary, "uncovered": []}]
    body, data = report.build_report([shard("dev")], [unit("dev", "passed")], {}, "https://example.com/runs/1",
                                     coverage)
    return summary, body, data


def test_a_change_with_too_many_uncovered_files_lists_the_first_and_counts_the_rest():
    summary, body, data = coverage_report(20000)
    comment = report.render_comment(body, report.updated_history("", entry("1", "✅")))
    assert len(summary) > GITHUB_COMMENT_LIMIT and len(comment) < GITHUB_COMMENT_LIMIT
    line = next(line for line in body.splitlines() if line.startswith("uncovered: "))
    shown = line.split("  ... and ")[0][len("uncovered: "):].split("  ")
    assert shown[0] == "src/file_0.cpp:0-5,9" and len(line) <= report.UNCOVERED_CHARS + 100
    assert line.endswith(f"  ... and {20000 - len(shown)} more files (full list: the run's report artifact)")
    assert data["coverage"][0]["summary"] == summary


def test_a_change_with_few_uncovered_files_lists_them_all():
    summary, body, _ = coverage_report(3)
    assert f"```\n{summary}\n```" in body


def size_report(outputs):
    needs = {"prepare": {"result": "success", "outputs": outputs}}
    return report.build_report([shard("dev")], [unit("dev", "passed")], needs, "https://example.com/runs/1")


def test_the_size_of_the_change_is_a_table():
    size = {"code": {"files": 2, "added": 1201, "removed": 2}, "tests": {"files": 0, "added": 0, "removed": 0}}
    body, data = size_report({"size": json.dumps(size)})
    assert "| code | 2 | 1,201 | 2 |\n| tests | 0 | 0 | 0 |\n" in body and data["size"] == size


def test_the_lists_of_precompiled_headers_are_in_the_report_only_when_they_should_change():
    def body(outputs):
        needs = {"dev": {"result": "success", "outputs": outputs}}
        return report.build_report([shard("dev")], [unit("dev", "passed")], needs, "https://example.com/runs/1")[0]

    line = "⚠ server/CMakeLists.txt: remove server/a.hpp: only 3% of its files include it"
    assert f"\n\n**Precompiled headers**\n\n- {line}\n\n" in body({"precompiled_headers": f"{line}\n"})
    for outputs in ({}, {"precompiled_headers": ""}):
        assert "Precompiled headers" not in body(outputs)


def test_what_clang_tidy_finds_is_in_the_report_and_fails_the_run():
    def build(findings, result):
        needs = {"dev": {"result": result, "outputs": {"clang_tidy": "".join(f"{f}\n" for f in findings)}}}
        return report.build_report([shard("dev")], [unit("dev", "passed")], needs, "https://example.com/runs/1")

    body, data = build(["server/a.hpp:9:5: std::vector<int> could be moved [performance-use-std-move]"], "failure")
    assert ("\n\n**clang-tidy on the changed lines**\n\n"
            "- `server/a.hpp:9:5: std::vector<int> could be moved [performance-use-std-move]`\n\n") in body
    assert "- ❌ **dev**: failure outside the tests\n" in body and data["verdict"].startswith("❌")
    body, data = build([f"server/a.cpp:{i}:1: slow" for i in range(50)], "failure")
    assert body.count("- `server/a.cpp:") == 40 and "... and more in the log of `build dev (linux-amd64)`" in body
    assert len(data["clang_tidy"]) == 50
    assert "clang-tidy" not in build([], "success")[0]


def test_a_run_of_main_has_no_size():
    unchanged = json.dumps({"code": {"files": 0, "added": 0, "removed": 0}})
    for outputs in ({}, {"size": unchanged}):
        assert "Size of the change" not in size_report(outputs)[0]
