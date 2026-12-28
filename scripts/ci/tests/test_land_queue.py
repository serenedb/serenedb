import fnmatch
import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

import land_queue  # noqa: E402

WORKFLOWS = ROOT / ".github" / "workflows"
CONFIGS = ("perf", "dev", "asan", "tsan", "msan", "perf-arm64", "dev-arm64")
HOOKS, DEV, FULL = land_queue.PRE_COMMIT, land_queue.DEV_ONLY, land_queue.FULL


def git(*args, cwd, text=None):
    who = ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]
    return subprocess.run(["git", *who, *args], cwd=cwd, input=text, capture_output=True, text=True, check=True).stdout.strip()


class World:
    def __init__(self, path):
        self.origin, self.work = path / "origin.git", path / "work"
        git("init", "-q", "--bare", "-b", "main", str(self.origin), cwd=path)
        git("clone", "-q", str(self.origin), str(self.work), cwd=path)
        self.commit("main", {"base.txt": "base\n", "shared.txt": "one\ntwo\nthree\n", ".github/workflows/a.yml": "a\n"})
        self.prs, self.comments, self.statuses, self.runs, self.asked = {}, {}, [], [], []
        self.landed, self.rules, self.during = [], {}, lambda run: None

    def commit(self, branch, files, base=None):
        if base:
            git("checkout", "-q", "-B", branch, f"origin/{base}", cwd=self.work)
        for name, text in files.items():
            (self.work / name).parent.mkdir(parents=True, exist_ok=True)
            (self.work / name).write_text(text)
        git("add", "-A", cwd=self.work)
        git("commit", "-q", "-m", branch, cwd=self.work)
        git("push", "-q", "-f", "origin", f"HEAD:refs/heads/{branch}", cwd=self.work)
        git("fetch", "-q", "origin", cwd=self.work)
        return git("rev-parse", "HEAD", cwd=self.work)

    def pr(self, number, files, approved=True, draft=False, checks=None, labels=("land",)):
        head = self.commit(f"pr{number}", files, "main")
        git("push", "-q", "-f", "origin", f"HEAD:refs/pull/{number}/head", cwd=self.work)
        self.prs[number] = {"head": head, "approved": approved, "draft": draft, "labels": list(labels), "state": "open",
                            "checks": {HOOKS: "SUCCESS", DEV: "SUCCESS"} | (checks or {}), "at": f"2026-12-28T10:00:{len(self.prs):02}Z"}

    def push(self, number, files):
        head = self.commit(f"pr{number}", files, f"pr{number}")
        git("push", "-q", "-f", "origin", f"HEAD:refs/pull/{number}/head", cwd=self.work)
        self.prs[number] |= {"head": head, "checks": {HOOKS: "SUCCESS"}}

    def files(self, rev):
        return {name: git("show", f"{rev}:{name}", cwd=self.origin) for name in git("ls-tree", "-r", "--name-only", rev, cwd=self.origin).splitlines()}

    def result(self, run):
        inputs = run["inputs"]
        args = shlex.split(inputs.get("TEST_ARGS", ""))
        only = [args[n + 1] for n, arg in enumerate(args) if arg == "--test"]
        configs = json.loads(inputs["CONFIGS"]) if "CONFIGS" in inputs else CONFIGS
        rows, jobs = [], []
        for config in configs:
            broken = self.rules.get((config, None), lambda files: False)(run["files"])
            name = f"check ({config})" if "CONFIGS" in inputs else config
            jobs.append({"name": f"{name} / build / build {config}", "conclusion": "failure" if broken else "success"})
            if broken or config.endswith("-arm64"):
                continue
            found = [{"config": config, "unit": unit, "status": status} for (where, unit), rule in self.rules.items()
                     if where == config and unit and ("CONFIGS" not in inputs or any(fnmatch.fnmatchcase(unit, glob) for glob in only))
                     and (status := rule(run["files"]))]
            jobs.append({"name": f"{name} / test / test {config} 1of1", "conclusion": "failure" if found else "success"})
            rows += found
        jobs.append({"name": "Report Status", "conclusion": "success"})
        return rows, jobs

    def api(self, path, method="GET", text=False, body=None):
        path = path.removeprefix("repos/o/r/")
        self.asked.append((method, path, body))
        if path == "graphql":
            return {"data": {"repository": {"pullRequests": {"nodes": [self.node(n) for n, pr in self.prs.items()
                                                                       if pr["state"] == "open" and "land" in pr["labels"]]}}}}
        if m := re.fullmatch(r"actions/workflows/(.+)/dispatches", path):
            assert (WORKFLOWS / m[1]).exists()
            if m[1] in ("simple.yml", "land-queue.yml"):
                return None
            self.runs.append({"workflow": m[1], "inputs": body["inputs"], "files": self.files(body["ref"]), "conclusion": None})
            return {"workflow_run_id": len(self.runs), "html_url": f"https://ci/{len(self.runs)}"}
        if m := re.fullmatch(r"actions/runs/(\d+)", path):
            run = self.runs[int(m[1]) - 1]
            self.during(run)
            red = any(job["conclusion"] != "success" for job in self.result(run)[1])
            return {"id": int(m[1]), "status": "completed", "conclusion": run["conclusion"] or ("failure" if red else "success"), "run_attempt": 1}
        if m := re.fullmatch(r"actions/runs/(\d+)/jobs\?filter=latest&per_page=100&page=1", path):
            return {"jobs": self.result(self.runs[int(m[1]) - 1])[1]}
        if m := re.fullmatch(r"statuses/(\w+)", path):
            return self.statuses.append((m[1], body["state"]))
        number = int(re.match(r"(?:pulls|issues)/(\d+)", path)[1])
        pr = self.prs[number]
        if path == f"pulls/{number}":
            return {"state": pr["state"], "head": {"sha": pr["head"]}, "labels": [{"name": label} for label in pr["labels"]]}
        if path.endswith("/merge"):
            return self.merge(number, body)
        if path.endswith("/comments"):
            self.comments[number] = body["body"]
        elif method == "DELETE":
            pr["labels"].remove(path.rsplit("/", 1)[1])
        else:
            pr["labels"] += body["labels"]
        return None

    def node(self, number):
        pr = self.prs[number]
        return {"number": number, "title": f"title {number}", "isDraft": pr["draft"], "headRefOid": pr["head"],
                "reviewDecision": "APPROVED" if pr["approved"] else "REVIEW_REQUIRED", "labels": {"nodes": [{"name": n} for n in pr["labels"]]},
                "timelineItems": {"nodes": [{"createdAt": pr["at"], "label": {"name": "land"}}]},
                "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"nodes": [
                    {"name": name, "conclusion": state, "status": "COMPLETED"} if name == HOOKS else {"context": name, "state": state}
                    for name, state in pr["checks"].items()]}}}}]}}

    def merge(self, number, body):
        assert body == {"sha": self.prs[number]["head"], "merge_method": "squash"}
        assert (body["sha"], "success") in self.statuses or self.prs[number]["checks"].get(FULL) == "SUCCESS"
        tree = git("merge-tree", "--write-tree", "main", body["sha"], cwd=self.origin)
        commit = git("commit-tree", tree, "-p", "main", "-m", f"title {number}", cwd=self.origin)
        git("update-ref", "refs/heads/main", commit, cwd=self.origin)
        self.prs[number]["state"] = "closed"
        self.landed.append(number)


@pytest.fixture
def world(tmp_path, monkeypatch):
    made = World(tmp_path)
    monkeypatch.chdir(made.work)
    monkeypatch.setattr(land_queue.Queue, "report", lambda queue, run: {"failures": made.result(made.runs[run - 1])[0]})
    monkeypatch.setattr(land_queue.rerun_lost, "plan", lambda *args: (None, None))
    return made


def serve(world):
    land_queue.Queue("o/r", "7", world.api, sleep=lambda seconds: None).serve()
    assert git("for-each-ref", "refs/heads/land", cwd=world.origin) == ""


def full_runs(world):
    return [run for run in world.runs if run["workflow"] == "build-manual.yml"]


def test_the_prs_land_one_by_one_after_one_run_for_all_of_them(world):
    for number in (3, 1, 2):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == [3, 1, 2] and len(world.runs) == 1 and world.comments == {}
    assert world.runs[0]["files"] == world.files("main")
    assert [state for _, state in world.statuses] == ["pending"] * 3 + ["success"] * 3
    assert ("POST", "actions/workflows/simple.yml/dispatches", {"ref": "main"}) in world.asked


def test_a_pr_that_conflicts_does_not_land_and_costs_no_run(world):
    world.pr(1, {"shared.txt": "one\n1\nthree\n"})
    world.pr(2, {"shared.txt": "one\n2\nthree\n"})
    world.pr(3, {"3.txt": "new\n"})
    world.pr(4, {"base.txt": "4\n"})
    world.commit("main", {"base.txt": "moved on\n"}, "main")
    serve(world)
    assert world.landed == [1, 3] and len(world.runs) == 1
    assert "it conflicts with #1, which lands first, in `shared.txt`." in world.comments[2]
    assert "it conflicts with main in `base.txt`." in world.comments[4]
    assert world.prs[2]["labels"] == world.prs[4]["labels"] == ["land-failed"]


@pytest.mark.parametrize("change, why", [
    ({"draft": True}, "it is a draft"), ({"approved": False}, "it has no approval"),
    ({"checks": {HOOKS: "FAILURE"}}, "pre-commit is not green"), ({"checks": {DEV: "FAILURE"}}, "no green **Dev only** run"),
    ({"files": {".github/workflows/a.yml": "b\n"}}, "it changes a workflow"), ({"files": {"base.txt": "base\n", "x": "main has it\n"}}, "main already has everything"),
])
def test_a_pr_that_is_not_ready_is_told_why(world, change, why):
    files = change.pop("files", {"1.txt": "new\n"})
    world.pr(1, files, **change)
    world.commit("main", {"x": "main has it\n"}, "main")
    serve(world)
    assert why in world.comments[1] and world.prs[1]["labels"] == ["land-failed"] and world.landed == world.runs == []


def test_a_pr_that_changes_a_fork_is_left_to_the_script_for_it(world):
    world.pr(1, {"1.txt": "new\n"})
    git("update-index", "--add", "--cacheinfo", f"160000,{world.prs[1]['head']},third_party/fork", cwd=world.work)
    git("commit", "-q", "-m", "fork", cwd=world.work)
    git("push", "-q", "-f", "origin", "HEAD:refs/pull/1/head", cwd=world.work)
    world.prs[1]["head"] = git("rev-parse", "HEAD", cwd=world.work)
    serve(world)
    assert "`scripts/land.sh`" in world.comments[1] and world.landed == []


@pytest.mark.parametrize("name", [HOOKS, DEV])
def test_a_pr_whose_checks_still_run_keeps_its_place(world, name):
    world.pr(1, {"1.txt": "new\n"}, checks={name: "PENDING"})
    world.pr(2, {"2.txt": "new\n"})
    serve(world)
    assert world.landed == [2] and world.prs[1]["labels"] == ["land"] and world.comments == {}


def test_a_pr_that_tries_again_loses_the_mark_of_its_last_failure(world):
    world.pr(1, {"1.txt": "new\n"}, labels=("land-failed", "perf", "land"))
    serve(world)
    assert world.landed == [1] and world.prs[1]["labels"] == ["perf", "land"]


def test_a_pr_that_had_its_full_run_lands_without_another(world):
    world.pr(1, {"1.txt": "new\n"}, checks={FULL: "SUCCESS"})
    serve(world)
    assert world.landed == [1] and world.runs == []


def test_tests_that_pass_on_a_rerun_do_not_stop_a_landing(world):
    world.rules["asan", "recovery:a.test"] = lambda files: "flaky"
    world.pr(1, {"1.txt": "new\n"})
    serve(world)
    assert world.landed == [1] and len(world.runs) == 1


def test_only_the_pr_that_breaks_a_test_stays_behind(world):
    world.rules["msan", "sqllogic:a[1].test"] = lambda files: "3.txt" in files and "failed"
    world.rules["dev", "duck:b.test"] = lambda files: "3.txt" in files and "crashed"
    for number in (1, 2, 3, 4):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == [1, 2, 4] and len(full_runs(world)) == 1
    chosen = [run for run in world.runs if run["workflow"] == "check-tests.yml"]
    assert len(chosen) == 5 + 1 and all(json.loads(run["inputs"]["CONFIGS"]) == ["dev", "msan"] for run in chosen)
    assert shlex.split(chosen[0]["inputs"]["TEST_ARGS"]) == ["--test", "duck:b.test", "--test", "sqllogic:a[[]1].test", "--duck", "all"]
    assert "these fail with it, together with #1, #2 and pass without it" in world.comments[3]
    assert "- `dev`: `duck:b.test`\n- `msan`: `sqllogic:a[1].test`" in world.comments[3]
    assert [state for sha, state in world.statuses if sha == world.prs[3]["head"]] == ["pending", "failure"]


def test_of_two_prs_that_only_fail_together_the_later_one_stays_behind(world):
    world.rules["dev", "sqllogic:a.test"] = lambda files: {"1.txt", "3.txt"} <= files.keys() and "failed"
    for number in (1, 2, 3):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == [1, 2] and list(world.comments) == [3]


def test_a_test_that_main_breaks_too_stops_no_landing(world):
    world.rules["tsan", "sqllogic:old.test"] = lambda files: "failed"
    world.rules["tsan", "sqllogic:new.test"] = lambda files: "2.txt" in files and "failed"
    for number in (1, 2):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == [1] and "new.test" in world.comments[2] and "old.test" not in world.comments[2]


def test_after_a_build_that_failed_the_others_get_a_whole_run(world):
    world.rules["asan", None] = lambda files: "2.txt" in files
    for number in (1, 2, 3):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == [1, 3] and "- `asan`: the build" in world.comments[2]
    assert len(full_runs(world)) == 2 and "2.txt" not in full_runs(world)[1]["files"]


def test_an_arm64_build_that_failed_has_no_tests_to_repeat(world):
    world.rules["perf-arm64", None] = lambda files: "2.txt" in files
    for number in (1, 2, 3):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == [1, 3] and len(full_runs(world)) == 1


def test_a_build_that_main_breaks_stops_the_queue_and_refuses_nobody(world):
    world.rules["dev", None] = lambda files: True
    world.pr(1, {"1.txt": "new\n"})
    with pytest.raises(SystemExit, match="none of #1 is the reason"):
        serve(world)
    assert world.landed == [] and world.prs[1]["labels"] == ["land"] and world.statuses[-1][1] == "error"


@pytest.mark.parametrize("unit", ["server:servers:0", "gtest:serenedb-tests:batch:SortTest.A+3"])
def test_what_no_test_repeats_is_found_by_smaller_batches(world, unit):
    world.rules["asan", unit] = lambda files: "3.txt" in files and "crashed"
    for number in (1, 2, 3, 4):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == [1, 2, 4] and unit in world.comments[3] and len(full_runs(world)) == len(world.runs)


def test_a_pr_that_gets_new_commits_meanwhile_does_not_land(world):
    world.pr(1, {"1.txt": "new\n"})
    world.pr(2, {"2.txt": "new\n"})
    world.during = lambda run: "late.txt" in world.files(world.prs[1]["head"]) or world.push(1, {"late.txt": "untested\n"})
    serve(world)
    assert world.landed == [2] and "no green **Dev only** run" in world.comments[1]


def test_taking_the_label_off_is_enough_to_stop_a_landing(world):
    world.pr(1, {"1.txt": "new\n"})
    world.during = lambda run: world.prs[1].update(labels=[])
    serve(world)
    assert world.landed == [] and world.comments == {}


def test_a_run_that_somebody_cancels_stops_the_queue(world):
    world.pr(1, {"1.txt": "new\n"})
    world.during = lambda run: run.update(conclusion="cancelled")
    with pytest.raises(SystemExit, match="is cancelled"):
        serve(world)
    assert world.landed == [] and world.prs[1]["labels"] == ["land"]


def test_ten_prs_at_most_land_together_and_the_rest_right_after(world):
    for number in range(1, 13):
        world.pr(number, {f"{number}.txt": "new\n"})
    serve(world)
    assert world.landed == list(range(1, 13)) and len(world.runs) == 2


def test_the_queue_hands_over_before_its_job_ends(world):
    world.pr(1, {"1.txt": "new\n"})
    clock = iter([0, land_queue.LAST_START + 1])
    land_queue.Queue("o/r", "7", world.api, lambda seconds: None, lambda: next(clock)).serve()
    assert world.asked[-1] == ("POST", "actions/workflows/land-queue.yml/dispatches", {"ref": "main"}) and world.runs == []


def test_the_workflows_take_what_the_queue_sends():
    for workflow, inputs in (("build-manual.yml", ["LOCATION"]), ("check-tests.yml", ["CONFIGS", "TEST_ARGS"]), ("land-queue.yml", []), ("simple.yml", [])):
        text = (WORKFLOWS / workflow).read_text()
        assert "\n  workflow_dispatch:\n" in text and all(f"\n      {name}:\n" in text for name in inputs)
    assert "github.event.label.name == 'land'" in (WORKFLOWS / "land-queue.yml").read_text() and land_queue.LAND == "land"
