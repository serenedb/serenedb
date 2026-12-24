import datetime as dt
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

import rerun_lost  # noqa: E402

NOW = dt.datetime(2026, 12, 23, 22, 0, tzinfo=dt.timezone.utc)
LOST = "The self-hosted runner lost communication with the server. Verify the machine is running and has a healthy network connection."
SHUTDOWN = "The runner has received a shutdown signal. This can happen when the runner service is stopped."
FAILED_TEST = "Process completed with exit code 1."


def run(rid, branch="pr-branch", attempt=1, conclusion="failure", status="completed", created="2026-12-23T20:00:00Z"):
    return {"id": rid, "head_branch": branch, "run_attempt": attempt, "conclusion": conclusion, "status": status,
            "created_at": created, "html_url": f"https://github.com/o/r/actions/runs/{rid}"}


def job(jid, runner, conclusion="failure"):
    return {"id": jid, "runner_name": runner, "conclusion": conclusion}


def api_of(runs, jobs, notes):
    def api(path):
        if "/actions/workflows/" in path:
            workflow = path.split("/actions/workflows/")[1].split("/")[0]
            return {"workflow_runs": runs.get(workflow, []) if "page=1" in path else []}
        if path.split("?")[0].endswith("/jobs"):
            rid = int(path.split("/actions/runs/")[1].split("/")[0])
            return {"jobs": jobs.get(rid, []) if "page=1" in path else []}
        jid = int(path.split("/check-runs/")[1].split("/")[0])
        return [{"message": m} for m in notes.get(jid, [])]
    return api


def plan(runs, jobs, notes):
    return [a[:2] for a in rerun_lost.plan("o/r", NOW, api_of(runs, jobs, notes))]


def test_a_run_that_failed_only_by_losing_aws_vms_reruns_its_failed_jobs():
    jobs = {1: [job(11, "aws-bench-i-0abc"), job(12, "aws-bench-i-0def"), job(13, "aws-bench-i-0123", "success")]}
    assert plan({"bench-cloud-manual.yml": [run(1)]}, jobs, {11: [LOST], 12: [SHUTDOWN]}) == [("rerun-failed-jobs", 1)]


def test_a_lost_vm_beside_a_real_failure_reruns_only_the_lost_job():
    jobs = {1: [job(11, "aws-i-0abc"), job(12, "aws-i-0def")]}
    assert plan({"build-manual.yml": [run(1)]}, jobs, {11: [FAILED_TEST], 12: [LOST]}) == [("rerun-job", 12)]


def test_a_real_failure_or_a_lost_runner_off_aws_is_left_alone():
    jobs = {1: [job(11, "aws-i-0abc")], 2: [job(21, "ranetka-1")]}
    runs = {"build-manual.yml": [run(1, "a"), run(2, "b")]}
    assert plan(runs, jobs, {11: [FAILED_TEST], 21: [LOST]}) == []


def test_a_run_gets_at_most_five_reruns():
    jobs = {1: [job(11, "aws-i-0abc")], 2: [job(21, "aws-i-0def")]}
    runs = {"bench-cloud-manual.yml": [run(1, attempt=5), run(2, attempt=6)]}
    assert plan(runs, jobs, {11: [LOST], 21: [LOST]}) == [("rerun-failed-jobs", 1)]


def test_a_run_of_a_branch_a_newer_run_replaced_is_left_alone_but_benchmark_runs_are_not_replaced():
    jobs = {1: [job(11, "aws-i-0abc")], 3: [job(31, "aws-bench-i-0abc")]}
    newer = run(2, conclusion="success", created="2026-12-23T21:00:00Z")
    runs = {"build-manual.yml": [run(1), newer], "bench-cloud-manual.yml": [run(3, "main"),
                                                                           run(4, "main", conclusion="success",
                                                                               created="2026-12-23T21:00:00Z")]}
    assert plan(runs, jobs, {11: [LOST], 31: [LOST]}) == [("rerun-failed-jobs", 3)]


def test_a_run_that_still_runs_or_succeeded_is_left_alone():
    jobs = {1: [job(11, "aws-i-0abc")], 2: [job(21, "aws-i-0abc")]}
    runs = {"jobs-schedule.yml": [run(1, "main", status="in_progress", conclusion=None),
                                  run(2, "other", conclusion="success")]}
    assert plan(runs, jobs, {11: [LOST], 21: [LOST]}) == []


def test_the_command_reruns_what_the_plan_found_and_a_dry_run_only_prints(monkeypatch, capsys):
    calls = []
    jobs = {1: [job(11, "aws-bench-i-0abc")], 2: [job(21, "aws-i-0abc"), job(22, "aws-i-0def")]}
    runs = {"bench-cloud-manual.yml": [run(1, "main")], "build-manual.yml": [run(2)]}
    read = api_of(runs, jobs, {11: [LOST], 21: [FAILED_TEST], 22: [LOST]})

    def gh(path, method="GET"):
        if method == "POST":
            calls.append(path)
            return None
        return read(path)

    monkeypatch.setattr(rerun_lost, "gh", gh)
    monkeypatch.setattr(rerun_lost.dt, "datetime", type("Now", (dt.datetime,), {"now": staticmethod(lambda tz=None: NOW)}))
    assert rerun_lost.main(["--repo", "o/r", "--dry-run"]) == 0
    assert calls == []
    assert "rerun-job 22 of https://github.com/o/r/actions/runs/2 (attempt 1)" in capsys.readouterr().out
    assert rerun_lost.main(["--repo", "o/r"]) == 0
    assert sorted(calls) == ["repos/o/r/actions/jobs/22/rerun", "repos/o/r/actions/runs/1/rerun-failed-jobs"]
