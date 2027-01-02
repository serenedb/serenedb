import os
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

import rerun_lost  # noqa: E402

LOST = "The self-hosted runner lost communication with the server. Verify the machine is running and has a healthy network connection."
SHUTDOWN = "The runner has received a shutdown signal. This can happen when the runner service is stopped."
FAILED_TEST = "Process completed with exit code 1."
CANCELED = "The operation was canceled."
NO_MACHINE = "The job was not acquired by Runner of type hosted even after multiple attempts"
WORKFLOWS = ROOT / ".github" / "workflows"


def run(rid, workflow="build-manual.yml", branch="pr-branch", attempt=1, conclusion="failure", status="completed",
        created="2026-12-23T20:00:00Z"):
    return {"id": rid, "path": f".github/workflows/{workflow}", "head_branch": branch, "run_attempt": attempt,
            "conclusion": conclusion, "status": status, "created_at": created,
            "html_url": f"https://github.com/o/r/actions/runs/{rid}"}


def job(jid, runner, conclusion="failure", attempt=1, name=None, started="2026-12-23T20:01:00Z"):
    return {"id": jid, "runner_name": runner, "conclusion": conclusion, "run_attempt": attempt,
            "name": name or f"job {jid}", "started_at": started}


def api_of(states, jobs, notes, branch_runs=(), logs=None):
    def api(path, text=False):
        if text:
            jid = int(re.fullmatch(r"repos/o/r/actions/jobs/(\d+)/logs", path).group(1))
            return (logs or {}).get(jid, "")
        if re.fullmatch(r"repos/o/r/actions/runs/\d+", path):
            got = states[int(path.rsplit("/", 1)[1])]
            return got.pop(0) if len(got) > 1 else got[0]
        if "/actions/workflows/" in path:
            workflow = path.split("/actions/workflows/")[1].split("/")[0]
            branch = re.search(r"branch=([^&]*)", path).group(1)
            return {"workflow_runs": [r for r in branch_runs
                                      if r["path"].endswith(workflow) and r["head_branch"] == branch]}
        if path.split("?")[0].endswith("/jobs"):
            rid = int(path.split("/actions/runs/")[1].split("/")[0])
            return {"jobs": jobs.get(rid, []) if "page=1" in path else []}
        jid = int(path.split("/check-runs/")[1].split("/")[0])
        return [{"message": m} for m in notes.get(jid, [])]
    return api


def plan(target, jobs, notes, branch_runs=(), attempt=1, logs=None):
    api = api_of({target["id"]: [target]}, jobs, notes, branch_runs, logs)
    return rerun_lost.plan("o/r", target["id"], attempt, api, sleep=lambda s: None)[1]


def test_a_run_that_failed_only_by_losing_aws_vms_reruns_its_failed_jobs():
    jobs = {1: [job(11, "aws-bench-i-0abc"), job(12, "aws-bench-i-0def"), job(13, "aws-bench-i-0123", "success")]}
    assert plan(run(1, "bench-cloud-manual.yml"), jobs, {11: [LOST], 12: [SHUTDOWN]}) == ("rerun-failed-jobs", 1)


def test_a_lost_vm_beside_a_real_failure_reruns_only_the_lost_job():
    jobs = {1: [job(11, "aws-i-0abc"), job(12, "aws-i-0def")]}
    assert plan(run(1), jobs, {11: [FAILED_TEST], 12: [LOST]}) == ("rerun-job", 12)


def test_a_lost_vm_only_the_jobs_log_names_counts_and_another_cancel_or_a_test_that_prints_the_message_does_not():
    jobs = {1: [job(11, "aws-i-0abc")]}
    lost = f"2026-12-25T15:15:23.7838611Z ##[error]{SHUTDOWN}\n2026-12-25T15:15:34.4339828Z ##[error]{CANCELED}\n"
    assert plan(run(1), jobs, {11: [CANCELED]}, logs={11: lost}) == ("rerun-failed-jobs", 1)
    assert plan(run(1), jobs, {11: [CANCELED]}, logs={11: f"2026-12-25T15:15:34.4339828Z ##[error]{CANCELED}\n"}) is None
    assert plan(run(1), jobs, {11: [FAILED_TEST]}, logs={11: f"2026-12-25T15:15:23.7838611Z E  {SHUTDOWN}\n"}) is None


def test_a_real_failure_or_a_lost_runner_off_aws_is_left_alone():
    assert plan(run(1), {1: [job(11, "aws-i-0abc")]}, {11: [FAILED_TEST]}) is None
    assert plan(run(2), {2: [job(21, "ranetka-1")]}, {21: [LOST]}) is None


def test_a_job_github_found_no_machine_for_asks_again_and_one_someone_cancelled_does_not():
    macos = job(12, "", "cancelled")
    assert plan(run(1, "jobs-schedule.yml", "main"), {1: [job(11, "aws-i-0abc", "success"), macos]},
                {12: [NO_MACHINE]}) == ("rerun-failed-jobs", 1)
    assert plan(run(1, "jobs-schedule.yml", "main"), {1: [job(11, "ranetka-1"), macos]},
                {11: [FAILED_TEST], 12: [NO_MACHINE]}) == ("rerun-job", 12)
    assert plan(run(1, "jobs-schedule.yml", "main"), {1: [macos]}, {12: [CANCELED]}) is None
    assert plan(run(1, "jobs-schedule.yml", "main", conclusion="cancelled"), {1: [macos]}, {12: [NO_MACHINE]}) is None


def test_a_run_gets_at_most_five_reruns():
    fifth, sixth = {1: [job(11, "aws-i-0abc", attempt=5)]}, {2: [job(21, "aws-i-0abc", attempt=6)]}
    assert plan(run(1, attempt=5), fifth, {11: [LOST]}, attempt=5) == ("rerun-failed-jobs", 1)
    assert plan(run(2, attempt=6), sixth, {21: [LOST]}, attempt=6) is None


def test_the_next_lost_job_is_rerun_after_the_first_although_the_new_attempt_has_no_notes_and_no_log_of_it():
    first = [job(11, "aws-i-0abc", name="tsan"), job(12, "aws-i-0def", name="msan"), job(13, "aws-i-0123", name="asan")]
    second = [job(21, "aws-i-0abc", attempt=2, name="tsan"), job(23, "aws-i-0123", attempt=2, name="asan"),
              job(22, "aws-i-0456", "success", attempt=2, name="msan", started="2026-12-23T20:30:00Z")]
    read = api_of({1: [run(1, attempt=2)]}, {1: first + second}, {11: [FAILED_TEST], 12: [LOST], 13: [LOST]})

    def api(path, text=False):
        if text and not path.endswith("/11/logs"):
            raise RuntimeError(f"gh api GET {path}: gh: HTTP 404")
        return read(path, text=text)

    assert rerun_lost.plan("o/r", 1, 2, api, sleep=lambda s: None)[1] == ("rerun-job", 23)


def test_a_run_of_a_branch_a_newer_run_replaced_is_left_alone_but_benchmark_runs_are_not_replaced():
    newer = [run(2, conclusion="success", created="2026-12-23T21:00:00Z"),
             run(4, "bench-cloud-manual.yml", "main", conclusion="success", created="2026-12-23T21:00:00Z")]
    jobs = {1: [job(11, "aws-i-0abc")], 3: [job(31, "aws-bench-i-0abc")], 5: [job(51, "aws-i-0abc")]}
    notes = {11: [LOST], 31: [LOST], 51: [LOST]}
    assert plan(run(1), jobs, notes, newer) is None
    assert plan(run(3, "bench-cloud-manual.yml", "main"), jobs, notes, newer) == ("rerun-failed-jobs", 3)
    assert plan(run(5, branch="other"), jobs, notes, newer) == ("rerun-failed-jobs", 5)


def test_a_run_that_succeeded_or_of_another_workflow_is_left_alone():
    jobs = {1: [job(11, "aws-i-0abc")], 2: [job(21, "aws-i-0abc")]}
    assert plan(run(1, conclusion="success"), jobs, {11: [LOST]}) is None
    assert plan(run(2, "release.yml"), jobs, {21: [LOST]}) is None


def test_the_run_is_judged_once_its_attempt_finished_and_not_after_someone_reran_it():
    slept = []
    states = {1: [run(1, status="in_progress", conclusion=None), run(1, status="in_progress", conclusion=None), run(1)],
              2: [run(2, attempt=2, status="queued", conclusion=None)]}
    api = api_of(states, {1: [job(11, "aws-i-0abc")], 2: [job(21, "aws-i-0abc")]}, {11: [LOST], 21: [LOST]})
    assert rerun_lost.plan("o/r", 1, 1, api, sleep=slept.append)[1] == ("rerun-failed-jobs", 1)
    assert slept == [rerun_lost.POLL] * 2
    assert rerun_lost.plan("o/r", 2, 1, api, sleep=slept.append)[1] is None
    assert len(slept) == 2


def test_an_attempt_that_never_finishes_fails_the_job():
    api = api_of({1: [run(1, status="in_progress", conclusion=None)]}, {}, {})
    with pytest.raises(SystemExit, match="attempt 1 of run 1 did not finish in 10 minutes"):
        rerun_lost.plan("o/r", 1, 1, api, sleep=lambda s: None)


def test_a_log_with_terminal_colours_is_read_as_text_and_any_other_answer_as_json(monkeypatch, tmp_path):
    fake = tmp_path / "gh"
    fake.write_text('#!/bin/bash\n'
                    '[[ "$*" != */logs ]] && { echo \'{"id": 1}\'; exit; }\n'
                    '[[ "$*" == *--allow-escape-sequences* ]] || { echo "terminal escape sequences" >&2; exit 1; }\n'
                    'printf "\\033[36mrc=0\\033[0m\\n"\n')
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    assert rerun_lost.gh("repos/o/r/actions/jobs/1/logs", text=True) == "\033[36mrc=0\033[0m\n"
    assert rerun_lost.gh("repos/o/r/actions/runs/1") == {"id": 1}


def test_the_command_reruns_what_the_plan_found_and_a_dry_run_only_prints(monkeypatch, capsys):
    calls = []
    states = {1: [run(1, "bench-cloud-manual.yml", "main")], 2: [run(2)], 3: [run(3, conclusion="success")]}
    jobs = {1: [job(11, "aws-bench-i-0abc")], 2: [job(21, "aws-i-0abc"), job(22, "aws-i-0def")]}
    read = api_of(states, jobs, {11: [LOST], 21: [FAILED_TEST], 22: [LOST]})

    def gh(path, method="GET", text=False):
        if method == "POST":
            calls.append(path)
            return None
        return read(path, text)

    monkeypatch.setattr(rerun_lost, "gh", gh)
    assert rerun_lost.main(["--repo", "o/r", "--run", "2", "--attempt", "1", "--dry-run"]) == 0
    assert calls == []
    assert capsys.readouterr().out == "rerun-job 22 of attempt 1 of https://github.com/o/r/actions/runs/2\n"
    for rid in (1, 2, 3):
        assert rerun_lost.main(["--repo", "o/r", "--run", str(rid), "--attempt", "1"]) == 0
    assert calls == ["repos/o/r/actions/runs/1/rerun-failed-jobs", "repos/o/r/actions/jobs/22/rerun"]
    assert capsys.readouterr().out.splitlines()[-1] == (
        "attempt 1 of https://github.com/o/r/actions/runs/3: nothing to rerun (now attempt 1, success)")


def jobs_of(text):
    body = text.split("\njobs:\n", 1)[1]
    return {name: block for name, block in re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)", body, re.M | re.S)}


def needs_of(block):
    found = re.search(r"^    needs: (\[[^\]]*\]|\S+)$", block, re.M)
    return set(re.findall(r"[\w-]+", found.group(1))) if found else set()


def test_every_watched_workflow_hands_a_failed_run_to_rerun_lost_after_all_its_jobs():
    inputs = re.search(r"workflow_dispatch:\n    inputs:\n(.*?)\n\S", (WORKFLOWS / "rerun-lost.yml").read_text(), re.S)
    assert re.findall(r"^      (\w+):$", inputs.group(1), re.M) == ["run", "attempt"]
    for workflow in rerun_lost.WORKFLOWS:
        jobs = jobs_of((WORKFLOWS / workflow).read_text())
        handing = [name for name, block in jobs.items() if "gh workflow run rerun-lost.yml" in block]
        assert len(handing) == 1, workflow
        block = jobs[handing[0]]
        no_machine = [name for name, other in jobs.items() if "build-macos-reusable.yml" in other]
        condition = " || ".join(["failure()", *(f"needs.{name}.result == 'abandoned'" for name in no_machine)])
        assert f"    if: {condition}\n" in block and "      actions: write\n" in block, workflow
        assert set(no_machine) <= needs_of(block), workflow
        assert ('gh workflow run rerun-lost.yml --repo "$GITHUB_REPOSITORY" -f run="$GITHUB_RUN_ID" '
                '-f attempt="$GITHUB_RUN_ATTEMPT"') in block, workflow
        after, todo = set(), list(needs_of(block))
        while todo:
            name = todo.pop()
            if name not in after:
                after.add(name)
                todo.extend(needs_of(jobs[name]))
        assert after == set(jobs) - {handing[0]}, workflow
