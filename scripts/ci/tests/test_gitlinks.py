import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "scripts" / "coverage"),
                str(ROOT / "tests" / "drivers" / "harness"), str(ROOT / "tests" / "sqllogic"),
                str(ROOT / "tests" / "pg_regress")]

import diff  # noqa: E402
from testlib import cli, gitlinks  # noqa: E402

IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
OLD = "int a() { return 1; }\n"
NEW = "int a() { return 2; }\nint b() { return 3; }\n"


def git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


def commit(repo, name, text):
    (repo / name).write_text(text)
    git("add", name, cwd=repo)
    git(*IDENTITY, "commit", "-q", "-m", name, cwd=repo)
    return git("rev-parse", "HEAD", cwd=repo)


@pytest.fixture()
def fresh(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "protocol.file.allow")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "always")
    remote = tmp_path / "dep.git"
    git("init", "-q", "--bare", "-b", "main", str(remote), cwd=tmp_path)
    git("config", "uploadpack.allowAnySHA1InWant", "true", cwd=remote)
    work = tmp_path / "dep"
    work.mkdir()
    git("init", "-q", cwd=work)
    old = commit(work, "a.cc", OLD)
    new = commit(work, "a.cc", NEW)
    commit(work, "later.cc", "int later() { return 0; }\n")
    git("push", "-q", str(remote), "HEAD:refs/heads/main", cwd=work)
    origin = tmp_path / "super"
    origin.mkdir()
    git("init", "-q", cwd=origin)
    (origin / ".gitmodules").write_text("".join(
        f'[submodule "{name}"]\n\tpath = third_party/{name}\n\turl = file://{remote}\n'
        for name in ("dep", "other")))
    git("add", ".gitmodules", cwd=origin)
    for name in ("dep", "other"):
        git("update-index", "--add", "--cacheinfo", f"160000,{old},third_party/{name}", cwd=origin)
    git(*IDENTITY, "commit", "-q", "-m", "base", cwd=origin)
    git("update-index", "--cacheinfo", f"160000,{new},third_party/dep", cwd=origin)
    git(*IDENTITY, "commit", "-q", "-m", "bump", cwd=origin)
    clone = tmp_path / "fresh"
    git("clone", "-q", f"file://{origin}", str(clone), cwd=tmp_path)
    monkeypatch.setattr(diff, "ROOT", clone)
    monkeypatch.setattr(cli, "ROOT", clone)
    return clone, old


def test_a_fresh_checkout_gets_the_changed_lines_of_a_changed_submodule(fresh):
    clone, old = fresh
    gitlinks.check_out(clone, git("rev-parse", "HEAD~1", cwd=clone))
    dep = clone / "third_party" / "dep"
    assert (dep / "a.cc").read_text() == NEW
    assert not (clone / "third_party" / "other" / ".git").exists()
    assert subprocess.run(["git", "-C", str(dep), "cat-file", "-e", f"{old}^{{commit}}"],
                          capture_output=True).returncode
    assert diff.changed_lines("HEAD~1") == ({"third_party/dep/a.cc": {1, 2}}, [])


def test_the_harness_gets_the_changed_files_of_a_changed_submodule(fresh):
    clone, _ = fresh
    gitlinks.check_out(clone, git("rev-parse", "HEAD~1", cwd=clone))
    assert cli.changed_files("HEAD~1") == ["third_party/dep", "third_party/dep/a.cc"]


def test_a_changed_submodule_that_is_not_checked_out_is_reported_as_not_diffed(fresh):
    assert diff.changed_lines("HEAD~1") == ({}, ["third_party/dep"])
    assert cli.changed_files("HEAD~1") == ["third_party/dep"]
