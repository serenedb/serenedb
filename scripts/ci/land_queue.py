#!/usr/bin/env python3
import argparse
import glob
import json
import os
import re
import shlex
import subprocess
import tempfile
import time
from pathlib import Path

import rerun_lost
from rerun_lost import gh

LAND, LAND_FAILED = "land", "land-failed"
FULL, DEV_ONLY, PRE_COMMIT = "serenedb | build & test", "serenedb | dev only", "pre-commit"
GOOD = {"SUCCESS", "SKIPPED", "NEUTRAL"}
RUNNING = {"PENDING", "EXPECTED", "QUEUED", "IN_PROGRESS", "WAITING", "REQUESTED"}
BESIDE_THE_TESTS = ("coverage ", "Report Status", "Rerun the jobs")
NOT_A_TEST = re.compile(r"^server:|:batch:")
LARGEST_BATCH = 10
LAST_START = 3 * 3600
POLL = 60
PRS = """query($owner: String!, $name: String!) { repository(owner: $owner, name: $name) {
  pullRequests(states: OPEN, baseRefName: "main", labels: ["land"], first: 100) { nodes {
    number title isDraft reviewDecision headRefOid
    labels(first: 100) { nodes { name } }
    timelineItems(itemTypes: [LABELED_EVENT], last: 100) { nodes { ... on LabeledEvent { createdAt label { name } } } }
    commits(last: 1) { nodes { commit { statusCheckRollup { contexts(first: 100) { nodes {
      ... on StatusContext { context state }
      ... on CheckRun { name conclusion status } } } } } } } } } } }"""


def git(*args, check=True):
    env = os.environ | {f"GIT_{who}_{what}": value for who in ("AUTHOR", "COMMITTER")
                        for what, value in (("NAME", "serenedb-ci"), ("EMAIL", "ci@localhost"))}
    done = subprocess.run(["git", *args], capture_output=True, text=True, env=env)
    if done.returncode > (0 if check else 1):
        raise RuntimeError(f"git {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout.strip() if check else done


def outcome(pr, name):
    rollup = pr["commits"]["nodes"][0]["commit"]["statusCheckRollup"] or {"contexts": {"nodes": []}}
    states = {check.get("state") or check.get("conclusion") or check["status"]
              for check in rollup["contexts"]["nodes"] if name in (check.get("context"), check.get("name"))}
    return "running" if states & RUNNING else "good" if states and states <= GOOD else "bad"


def named(prs):
    return ", ".join(f"#{pr['number']}" for pr in prs)


def listed(failures):
    return "\n".join(f"- `{config}`: " + (f"`{unit}`" if unit else "the build") for config, unit in sorted(failures, key=str))


def changed_files(pr):
    return git("diff", "--raw", "--no-renames", f"origin/main...{pr['headRefOid']}").splitlines()


class Queue:
    def __init__(self, repo, run, api=gh, sleep=time.sleep, clock=time.time):
        self.actions, self.repo, self.api, self.sleep, self.clock = f"repos/{repo}/actions", repo, api, sleep, clock
        self.prefix, self.branches, self.pending, self.largest = f"land/{run}", [], set(), LARGEST_BATCH

    def serve(self):
        started = self.clock()
        try:
            while batch := self.batch():
                if self.clock() - started > LAST_START:
                    self.api(f"{self.actions}/workflows/land-queue.yml/dispatches", "POST", body={"ref": "main"})
                    return
                self.land(batch)
        finally:
            if self.branches:
                git("push", "-q", "origin", "--delete", *self.branches, check=False)

    def batch(self):
        for _ in range(10):
            waiting = self.waiting()
            if not any(outcome(pr, PRE_COMMIT) == "running" for pr in waiting):
                break
            self.sleep(POLL)
        if waiting:
            git("fetch", "-q", "origin", "+refs/heads/main:refs/remotes/origin/main",
                *(f"+refs/pull/{pr['number']}/head:refs/land/{pr['number']}" for pr in waiting))
        ready = []
        for pr in waiting:
            why = self.refusal(pr)
            if why:
                self.refuse(pr, why)
            elif outcome(pr, PRE_COMMIT) == "good" and "good" in (outcome(pr, DEV_ONLY), outcome(pr, FULL)):
                ready.append(pr)
                if LAND_FAILED in {label["name"] for label in pr["labels"]["nodes"]}:
                    self.api(f"repos/{self.repo}/issues/{pr['number']}/labels/{LAND_FAILED}", "DELETE")
        return ready[:self.largest]

    def waiting(self):
        owner, name = self.repo.split("/")
        found = self.api("graphql", "POST", body={"query": PRS, "variables": {"owner": owner, "name": name}})
        return sorted(found["data"]["repository"]["pullRequests"]["nodes"], key=lambda pr: max(
            event["createdAt"] for event in pr["timelineItems"]["nodes"] if event["label"]["name"] == LAND))

    def refusal(self, pr):
        if pr["isDraft"]:
            return "it is a draft."
        if pr["reviewDecision"] != "APPROVED":
            return "it has no approval."
        if outcome(pr, PRE_COMMIT) == "bad":
            return "pre-commit is not green."
        if outcome(pr, DEV_ONLY) == outcome(pr, FULL) == "bad":
            return "its last commit has no green **Dev only** run."
        changes = changed_files(pr)
        if any("160000" in change[:15] for change in changes):
            return "it changes a fork: `scripts/land.sh` lands it together with the fork's PR."
        if any(change.split("\t")[1].startswith(".github/workflows/") for change in changes):
            return "it changes a workflow, and GitHub lets no workflow merge that: a maintainer merges it by hand."
        return None

    def stack(self, prs):
        tips, kept = [git("rev-parse", "origin/main")], []
        for pr in prs:
            merged = git("merge-tree", "--write-tree", "--name-only", "--no-messages", tips[-1], pr["headRefOid"], check=False)
            tree, *files = merged.stdout.splitlines()
            if merged.returncode:
                first = [other for other in kept if set(files) & {change.split("\t")[1] for change in changed_files(other)}]
                self.refuse(pr, f"it conflicts with {named(first) + ', which lands first,' if first else 'main'} in "
                                f"{', '.join(f'`{file}`' for file in files)}.")
            elif tree == git("rev-parse", f"{tips[-1]}^{{tree}}"):
                self.refuse(pr, f"{named(kept) or 'main'} already has everything it changes.")
            else:
                tips.append(git("commit-tree", tree, "-p", tips[-1], "-m", f"{pr['title']} (#{pr['number']})"))
                kept.append(pr)
        return tips, kept

    def land(self, prs):
        tips, prs = self.stack(prs)
        if not prs:
            return
        run = None
        if len(prs) > 1 or outcome(prs[0], FULL) != "good":
            run = self.start("build-manual.yml", tips[-1], {"LOCATION": "linux-amd64"})
            self.tell(prs, "pending", run, f"Landing {named(prs)}")
            try:
                failures = self.failures(run)
                if any(unit and NOT_A_TEST.search(unit) for _, unit in failures):
                    if len(prs) > 1:
                        self.largest = len(prs) // 2
                        return
                    self.refuse(prs.pop(), f"these fail with it ([run]({run['html_url']})):\n\n{listed(failures)}")
                before, prs = len(prs), self.innocent(prs, tips, failures)
                if any(unit is None and not config.endswith("-arm64") for config, unit in failures):
                    if len(prs) == before:
                        raise SystemExit(f"{run['html_url']}: a build fails, and none of {named(prs)} is the reason")
                    return
            except BaseException:
                self.tell(prs, "error", run, "The landing stopped, see its run")
                raise
        self.largest = LARGEST_BATCH
        self.merge(prs, run)

    def innocent(self, prs, tips, failures):
        on_main = set()
        while failures and prs:
            runs = [self.chosen(tip, failures) for tip in tips]
            results = [self.failures(chosen) for chosen in runs]
            on_main |= failures & results[0]
            guilty = {}
            for failure in failures - on_main:
                for n, result in enumerate(results):
                    if failure in result:
                        guilty.setdefault(n, set()).add(failure)
                        break
            if not guilty:
                break
            for n, broken in sorted(guilty.items()):
                beside = f", together with {named(prs[:n - 1])}" if n > 1 else ""
                self.refuse(prs[n - 1], f"these fail with it{beside} and pass without it "
                                        f"([run]({runs[n]['html_url']})):\n\n{listed(broken)}")
            tips, prs = self.stack([pr for n, pr in enumerate(prs, 1) if n not in guilty])
            failures = self.failures(self.chosen(tips[-1], failures)) - on_main if prs else set()
        return prs

    def start(self, workflow, tip, inputs):
        branch = f"{self.prefix}-{len(self.branches)}"
        git("push", "-q", "origin", f"{tip}:refs/heads/{branch}")
        self.branches.append(branch)
        run = self.api(f"{self.actions}/workflows/{workflow}/dispatches", "POST",
                       body={"ref": branch, "inputs": inputs, "return_run_details": True})
        print(f"{branch}: {run['html_url']} {json.dumps(inputs)}", flush=True)
        return run

    def chosen(self, tip, failures):
        units = sorted({unit for _, unit in failures if unit})
        args = [arg for unit in units for arg in ("--test", glob.escape(unit))]
        args += [arg for suite in ("postgres", "duck") if any(unit.startswith(f"{suite}:") for unit in units) for arg in (f"--{suite}", "all")]
        return self.start("check-tests.yml", tip, {"CONFIGS": json.dumps(sorted({config for config, _ in failures})),
                                                   "TEST_ARGS": shlex.join(args)})

    def finished(self, run):
        reruns = 0
        while True:
            now = self.api(f"{self.actions}/runs/{run['workflow_run_id']}")
            if now["status"] != "completed":
                reruns = 0
            elif now["conclusion"] != "failure" or reruns == 15 or not rerun_lost.plan(
                    self.repo, now["id"], now["run_attempt"], self.api, self.sleep)[1]:
                return now
            else:
                reruns += 1
            self.sleep(POLL)

    def failures(self, run):
        done = self.finished(run)
        if done["conclusion"] == "success":
            return set()
        if done["conclusion"] != "failure":
            raise SystemExit(f"{run['html_url']} is {done['conclusion']}")
        rows = self.report(done["id"])["failures"]
        found = {(row["config"], row["unit"]) for row in rows if row["status"] != "flaky"}
        for job in rerun_lost.pages(f"{self.actions}/runs/{done['id']}/jobs?filter=latest", "jobs", self.api):
            if job["conclusion"] in ("success", "skipped", "neutral") or job["name"].startswith(BESIDE_THE_TESTS):
                continue
            where = re.match(r"(?:check \()?([\w-]+)\)? / (build|test) / ", job["name"])
            if where and where[2] == "build":
                found.add((where[1], None))
            elif not where or where[1] not in {row["config"] for row in rows}:
                raise SystemExit(f"{run['html_url']}: {job['name']} is {job['conclusion']} and no test says why")
        print(f"{run['html_url']} failed:\n{listed(found) or 'only flaky tests'}", flush=True)
        return found

    def report(self, run):
        with tempfile.TemporaryDirectory() as into:
            subprocess.run(["gh", "run", "download", str(run), "--repo", self.repo, "--name", "report", "--dir", into], check=True)
            return json.loads((Path(into) / "report.json").read_text())

    def merge(self, prs, run):
        landed = []
        for pr in prs:
            now = self.api(f"repos/{self.repo}/pulls/{pr['number']}")
            if now["state"] != "open" or now["head"]["sha"] != pr["headRefOid"] or LAND not in {label["name"] for label in now["labels"]}:
                self.tell([pr], "error", run, "It changed while it was tested")
                continue
            self.tell([pr], "success", run, f"Tested together: {named(prs)}")
            for _ in range(20):
                try:
                    self.api(f"repos/{self.repo}/pulls/{pr['number']}/merge", "PUT",
                             body={"sha": pr["headRefOid"], "merge_method": "squash"})
                    landed.append(pr)
                except RuntimeError as e:
                    if "Base branch was modified" in str(e):
                        self.sleep(5)
                        continue
                    self.refuse(pr, f"GitHub does not merge it: {str(e).split(': ', 1)[-1]}")
                break
        print(f"landed: {named(landed) or 'nothing'}", flush=True)
        if landed:
            self.api(f"{self.actions}/workflows/simple.yml/dispatches", "POST", body={"ref": "main"})

    def tell(self, prs, state, run, text):
        for pr in prs if run else ():
            self.api(f"repos/{self.repo}/statuses/{pr['headRefOid']}", "POST", body={
                "state": state, "context": FULL, "target_url": run["html_url"], "description": text[:140]})
            (self.pending.add if state == "pending" else self.pending.discard)(pr["number"])

    def refuse(self, pr, why):
        print(f"#{pr['number']} does not land: {why}", flush=True)
        issue = f"repos/{self.repo}/issues/{pr['number']}"
        self.api(f"{issue}/comments", "POST", body={"body": f"**Not landed:** {why}\n\nOnce that is solved, set the label `{LAND}` again."})
        self.api(f"{issue}/labels", "POST", body={"labels": [LAND_FAILED]})
        self.api(f"{issue}/labels/{LAND}", "DELETE")
        if pr["number"] in self.pending:
            self.pending.discard(pr["number"])
            self.api(f"repos/{self.repo}/statuses/{pr['headRefOid']}", "POST", body={
                "state": "failure", "context": FULL, "description": "Not landed, see the comment"})


def main():
    ap = argparse.ArgumentParser(description="land the approved PRs with the label land, tested together in one CI run")
    ap.add_argument("--repo", required=True)
    ap.add_argument("--run", required=True, help="a name for the temporary branches, such as the id of the workflow run")
    args = ap.parse_args()
    Queue(args.repo, args.run).serve()


if __name__ == "__main__":
    main()
