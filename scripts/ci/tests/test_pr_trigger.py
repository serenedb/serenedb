import json
import re
import shutil
import subprocess
import textwrap
from pathlib import Path

import pytest

WORKFLOW = (Path(__file__).resolve().parents[3] / ".github" / "workflows" / "pr-build-trigger.yml").read_text()
HARNESS = """
const { calls, answers, env } = JSON.parse(process.argv[1]);
Object.assign(process.env, env);
globalThis.setTimeout = (f) => { calls.push(['wait']); f(); };
const log = (name, answer) => async (ask) => { calls.push([name, ask]); return { data: answer(ask) }; };
const body = '- [x] Dev only\\n---\\n- [x] **Trigger Jobs**';
const github = { rest: {
  pulls: { get: log('get', () => ({ mergeable: answers.length > 1 ? answers.shift() : answers[0],
    head: { ref: 'topic', sha: 'abc', repo: { full_name: 'o/r' } }, base: { ref: 'main', repo: { full_name: 'o/r' } } })) },
  issues: { getComment: log('getComment', () => ({ body })), updateComment: log('updateComment', () => ({})) },
  repos: { createCommitStatus: log('status', () => ({})) },
  actions: { createWorkflowDispatch: log('dispatch', () => ({})),
    listWorkflowRuns: log('runs', () => ({ workflow_runs: [{ id: calls.filter(c => c[0] === 'dispatch').length, html_url: 'url' }] })) },
} };
const core = { setOutput: (name, value) => calls.push(['output', name, value]), setFailed: (text) => calls.push(['failed', text]) };
const context = { repo: { owner: 'o', repo: 'r' }, actor: 'me', serverUrl: 'https://github.com',
  payload: { issue: { number: 7 }, comment: { id: 1, body } } };
const AsyncFunction = (async () => {}).constructor;
new AsyncFunction('github', 'core', 'context', 'require', process.argv[2])(github, core, context, require)
  .then(() => console.log(JSON.stringify(calls)));
"""


def step(name):
    return re.search(rf"^      - name: {re.escape(name)}\n(.*?)(?=^      - name: |\Z)", WORKFLOW, re.M | re.S).group(1)


def run(name, answers=(True,), **env):
    if not shutil.which("node"):
        pytest.skip("node is missing")
    script = textwrap.dedent(step(name).split("script: |\n", 1)[1])
    done = subprocess.run(["node", "-e", HARNESS, json.dumps({"calls": [], "answers": answers, "env": env}), script],
                          capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


@pytest.mark.parametrize("answers, conflicts, asked", [
    ([True], "false", 1), ([False], "true", 1), ([None, None, False], "true", 3), ([None, True], "false", 2), ([None], "false", 11)])
def test_github_is_asked_until_it_knows_about_conflicts(answers, conflicts, asked):
    calls = run("Get PR info", answers)
    assert ["output", "conflicts", conflicts] in calls and ["output", "sha", "abc"] in calls
    assert sum(call[0] == "get" for call in calls) == asked


TRIGGER = {"PR_BRANCH": "topic", "PR_SHA": "abc", "BASE_REF": "main", "IS_FORK": "false", "SCRIPTS_OUTCOME": "success", "BENCH_OUTCOME": "success",
           "BENCH_CONFIG": '{"BENCH": "", "BENCH_SCALE": "", "BENCH_AWS": []}', "BENCH_ONLY": "false", "BENCH_SUMMARY": "", "BENCH_UNTICK": "[]"}


def test_a_pr_with_conflicts_starts_nothing_and_its_comment_says_why():
    calls = run("Parse options and trigger build", **TRIGGER | {"CONFLICTS": "true", "SCRIPTS_OUTCOME": "skipped", "BENCH_OUTCOME": "skipped"})
    assert [call[0] for call in calls] == ["getComment", "updateComment", "failed"]
    body = calls[1][1]["body"]
    assert "- [ ] **Trigger Jobs**" in body and "- [x] Dev only" in body
    assert "not started: the branch has merge conflicts with main: resolve them, then check Trigger Jobs again" in body


def test_a_pr_without_conflicts_starts_its_run():
    calls = run("Parse options and trigger build", **TRIGGER | {"CONFLICTS": "false"})
    [dispatch] = [call[1] for call in calls if call[0] == "dispatch"]
    assert dispatch["workflow_id"] == "build-manual.yml" and dispatch["inputs"]["LOCATION"] == "dev-only"
    assert not any(call[0] == "failed" for call in calls)


def test_nothing_is_checked_out_for_a_pr_with_conflicts():
    for name in ("Checkout the CI scripts of the default branch", "Read the benchmark boxes"):
        assert "steps.pr-info.outputs.conflicts != 'true'" in step(name).split("uses:")[0].split("run:")[0]
    assert "CONFLICTS: ${{ steps.pr-info.outputs.conflicts }}" in step("Parse options and trigger build")
