#!/usr/bin/env python3
import argparse
import json
import subprocess
import sys
import time
import urllib.parse

WORKFLOWS = {"build-manual.yml": True, "check-tests.yml": True, "jobs-schedule.yml": True, "bench-cloud-manual.yml": False}
LOST = ("lost communication with the server", "received a shutdown signal")
LOST_IN_LOG = "##[error]The runner has received a shutdown signal"
NO_MACHINE = "was not acquired by Runner"
RERUNS = 5
WAIT = 600
POLL = 10


def gh(path, method="GET", text=False, body=None):
    res = subprocess.run(["gh", "api", "--allow-escape-sequences", "-X", method, path, *(["--input", "-"] if body else [])],
                         input=json.dumps(body) if body else None, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"gh api {method} {path}: {res.stderr.strip()}")
    if text:
        return res.stdout
    return json.loads(res.stdout) if res.stdout.strip() else None


def pages(path, key, api):
    page = 1
    while True:
        got = api(f"{path}{'&' if '?' in path else '?'}per_page=100&page={page}")[key]
        yield from got
        if len(got) < 100:
            return
        page += 1


def where_they_ran(jobs):
    """The id each job had in the attempt that ran it: one that only carries it over gives it a new id, without notes and log."""
    first = {}
    for j in sorted(jobs, key=lambda j: j["run_attempt"]):
        first.setdefault((j["name"], j["started_at"]), j["id"])
    return {j["id"]: first[j["name"], j["started_at"]] for j in jobs}


def on_aws_failed(job):
    return job.get("conclusion") == "failure" and (job.get("runner_name") or "").startswith("aws-")


def noted(repo, job_id, texts, api):
    notes = api(f"repos/{repo}/check-runs/{job_id}/annotations")
    return any(text in (a.get("message") or "") for a in notes for text in texts)


def vm_lost(repo, job_id, api):
    return (noted(repo, job_id, LOST, api)
            or LOST_IN_LOG in api(f"repos/{repo}/actions/jobs/{job_id}/logs", text=True))


def got_no_machine(repo, job, ran, api):
    return (job.get("conclusion") == "cancelled" and not job.get("runner_name")
            and noted(repo, ran, (NO_MACHINE,), api))


def decide(run, newer, jobs, lost):
    if run.get("conclusion") != "failure" or run.get("run_attempt", 1) > RERUNS or newer:
        return None
    failed = [j for j in jobs if j.get("conclusion") == "failure" or j["id"] in lost]
    gone = [j for j in failed if j["id"] in lost]
    if not gone:
        return None
    if len(gone) == len(failed):
        return ("rerun-failed-jobs", run["id"])
    return ("rerun-job", gone[0]["id"])


def finished(repo, run_id, attempt, api, sleep):
    for _ in range(WAIT // POLL):
        run = api(f"repos/{repo}/actions/runs/{run_id}")
        if run.get("run_attempt", 1) != attempt or run.get("status") == "completed":
            return run
        sleep(POLL)
    raise SystemExit(f"attempt {attempt} of run {run_id} did not finish in {WAIT // 60} minutes")


def plan(repo, run_id, attempt, api, sleep=time.sleep):
    run = finished(repo, run_id, attempt, api, sleep)
    workflow = (run.get("path") or "").rsplit("/", 1)[-1]
    if run.get("run_attempt", 1) != attempt or workflow not in WORKFLOWS:
        return run, None
    branch = urllib.parse.quote(run.get("head_branch") or "")
    newer = WORKFLOWS[workflow] and any(
        r["id"] != run["id"] and r["created_at"] > run["created_at"]
        for r in api(f"repos/{repo}/actions/workflows/{workflow}/runs?branch={branch}&per_page=100")["workflow_runs"])
    jobs = list(pages(f"repos/{repo}/actions/runs/{run_id}/jobs?filter=all", "jobs", api))
    ran = where_they_ran(jobs)
    latest = [j for j in jobs if j["run_attempt"] == attempt]
    lost = {j["id"] for j in latest
            if on_aws_failed(j) and vm_lost(repo, ran[j["id"]], api) or got_no_machine(repo, j, ran[j["id"]], api)}
    return run, decide(run, newer, latest, lost)


def main(argv=None):
    ap = argparse.ArgumentParser(description="rerun the jobs of a failed CI run that lost their AWS VM, such as a spot "
                                             "VM that AWS took back, or that GitHub found no machine for")
    ap.add_argument("--repo", required=True)
    ap.add_argument("--run", type=int, required=True)
    ap.add_argument("--attempt", type=int, required=True)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)
    run, action = plan(args.repo, args.run, args.attempt, gh)
    where = f"attempt {args.attempt} of {run.get('html_url') or args.run}"
    if not action:
        print(f"{where}: nothing to rerun (now attempt {run.get('run_attempt', 1)}, {run.get('conclusion')})")
        return 0
    kind, target = action
    print(f"{kind} {target} of {where}")
    if not args.dry_run:
        gh(f"repos/{args.repo}/actions/runs/{target}/rerun-failed-jobs" if kind == "rerun-failed-jobs"
           else f"repos/{args.repo}/actions/jobs/{target}/rerun", method="POST")
    return 0


if __name__ == "__main__":
    sys.exit(main())
