import os
import subprocess
from pathlib import Path

import pytest

LAND = Path(__file__).resolve().parents[2] / "land.sh"
PENDING = "third_party/re2: gitlink c0ffee is pending: head of open serenedb/re2#24 into v2026.10.20"
WIP_PENDING = "third_party/zstd: gitlink d0d0 is pending: head of serenedb/zstd v2026.11.15-wip"
LAND_RE2 = "api -X PATCH repos/serenedb/re2/git/refs/heads/v2026.10.20 -f sha=c0ffee -F force=false"
TURN_GREEN = "workflow run gitlink-status.yml -R serenedb/serenedb -f SHA=head"
MERGE = "api -X PUT repos/serenedb/serenedb/pulls/7/merge -f merge_method=squash -f sha=head --jq .message"
TOOLS = {
    "git": '[[ "$1" != rev-parse ]] || echo "$PWD"',
    "sleep": "",
    "python3": '[[ -z "$GITLINKS" || (-e landed && -n "$LANDS") ]] || { echo "$GITLINKS"; exit 3; }',
    "gh": r"""echo "$*" >> calls.log
case "$*" in
"api repos/serenedb/serenedb/pulls/7 "*) echo "open false head" ;;
"api repos/serenedb/serenedb/rules/branches/main "*)
  printf 'strict\tfalse\ncheck\tserenedb | build & test\ncheck\tpre-commit\napprovals\t1\n' ;;
"api repos/serenedb/serenedb/compare/main...head "*) echo "base 3" ;;
"api graphql "*)
  printf 'review\t\tAPPROVED\ncheck\tpre-commit\tSUCCESS\nstatus\tserenedb | build & test\tSUCCESS\n'
  [[ -z "$STATUS" ]] || printf 'status\tpre-commit\t%s\n' "$STATUS" ;;
"api repos/serenedb/re2/compare/v2026.10.20...c0ffee "*) echo ahead ;;
"pr view 24 -R serenedb/re2 "*) echo "false APPROVED" ;;
"api repos/serenedb/zstd/git/matching-refs/heads/v2026.11.15-wip "*) echo d0d0 ;;
"api -X PATCH repos/serenedb/re2/git/"* | "api -X POST repos/serenedb/zstd/git/"*) touch landed ;;
"workflow run "*) touch asked ;;
"api repos/serenedb/serenedb/commits/head/status "*)
  if [[ -e asked && -n "$POSTED" ]]; then echo "2 $POSTED run2"; else echo "1 pending run1"; fi ;;
"api -X PUT "*) echo "Pull Request successfully merged" ;;
esac""",
}


@pytest.fixture()
def land(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in TOOLS.items():
        (bin_dir / name).write_text(f"#!/bin/bash\n{body}\n")
        (bin_dir / name).chmod(0o755)

    def run(*args, gitlinks=PENDING, lands="yes", status="PENDING", posted="success"):
        env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", GITLINKS=gitlinks, LANDS=lands,
                   STATUS=status, POSTED=posted)
        done = subprocess.run(["bash", str(LAND), "7", *args], cwd=tmp_path, env=env, capture_output=True,
                              text=True)
        calls = (tmp_path / "calls.log").read_text().splitlines()
        return done, [call for call in calls if call.startswith(("api -X ", "workflow run "))]

    return run


def test_a_dry_run_prints_the_plan_and_changes_nothing(land):
    done, changes = land()
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == [
        PENDING,
        "land serenedb/re2#24: v2026.10.20 -> c0ffee (APPROVED)",
        "turn the pre-commit status of head green",
        "squash-merge #7 at head",
        "dry run: rerun with --yes to land",
    ]
    assert changes == []


def test_the_fork_pr_lands_and_the_status_turns_green_before_the_merge(land):
    done, changes = land("--yes")
    assert done.returncode == 0, done.stderr
    assert changes == [LAND_RE2, TURN_GREEN, MERGE]


def test_an_upstream_update_becomes_the_version_branch_before_the_merge_and_its_wip_branch_goes_after(land):
    done, changes = land("--yes", gitlinks=WIP_PENDING)
    assert done.returncode == 0, done.stderr
    assert changes == [
        "api -X POST repos/serenedb/zstd/git/refs -f ref=refs/heads/v2026.11.15 -f sha=d0d0",
        "api -X PATCH repos/serenedb/zstd -f default_branch=v2026.11.15",
        TURN_GREEN,
        MERGE,
        "api -X DELETE repos/serenedb/zstd/git/refs/heads/v2026.11.15-wip",
    ]


@pytest.mark.parametrize("gitlinks, changed", [("", [MERGE]), (PENDING, [LAND_RE2, MERGE])])
def test_no_status_is_asked_for_when_none_blocks_the_merge(land, gitlinks, changed):
    done, changes = land("--yes", gitlinks=gitlinks, status="")
    assert done.returncode == 0, done.stderr
    assert changes == changed


@pytest.mark.parametrize("github, changed, error", [
    ({"lands": ""}, [LAND_RE2], f"#7: its gitlinks are not on version branches after landing:\n{PENDING}\n"),
    ({"posted": "failure"}, [LAND_RE2, TURN_GREEN],
     "#7: its pre-commit status is failure after landing: see run2\n"),
    ({"posted": ""}, [LAND_RE2, TURN_GREEN],
     "#7: no new pre-commit status within 10 minutes: see the runs of gitlink-status.yml\n"),
])
def test_nothing_merges_before_the_gitlinks_landed_and_the_status_is_green(land, github, changed, error):
    done, changes = land("--yes", **github)
    assert done.returncode == 1
    assert done.stderr == error
    assert changes == changed
