import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "shrink_checkout.py"
LIB = "third_party/lib"
VERSION = "v2026.10.20"


def git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def commit(repo, name, size=0):
    (repo / name).write_bytes(os.urandom(size) or name.encode())
    git("add", name, cwd=repo)
    git("commit", "-q", "-m", name, cwd=repo)
    return git("rev-parse", "HEAD", cwd=repo)


@pytest.fixture(autouse=True)
def config(tmp_path, monkeypatch):
    path = tmp_path / "gitconfig"
    path.write_text("[user]\n\tname = test\n\temail = test@example.com\n[init]\n\tdefaultBranch = main\n"
                    "[protocol \"file\"]\n\tallow = always\n[uploadpack]\n\tallowAnySHA1InWant = true\n"
                    "\tallowFilter = true\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(path))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


@pytest.fixture()
def fork(tmp_path):
    work = tmp_path / "fork"
    git("init", "-q", str(work), cwd=tmp_path)
    commit(work, "data", 400_000)
    git("switch", "-q", "-c", VERSION, cwd=work)
    for i in range(12):
        commit(work, "data", 40_000)
    git("rm", "-q", "data", cwd=work)
    git("commit", "-q", "-m", "leave out data", cwd=work)
    commit(work, "code")
    git("switch", "-q", "main", cwd=work)
    return work


@pytest.fixture()
def superproject(tmp_path, fork):
    root = tmp_path / "super"
    git("init", "-q", str(root), cwd=tmp_path)
    (root / ".gitmodules").write_text(f'[submodule "{LIB}"]\n\tpath = {LIB}\n\turl = file://{fork}\n\tshallow = true\n')
    pin(root, git("rev-parse", VERSION, cwd=fork))
    return root


def pin(root, sha):
    git("add", ".gitmodules", cwd=root)
    git("update-index", "--add", "--cacheinfo", f"160000,{sha},{LIB}", cwd=root)
    git("commit", "-q", "-m", "pin", cwd=root)


@pytest.fixture()
def checkout(tmp_path, fork, superproject):
    root = tmp_path / "checkout"
    git("clone", "-q", f"file://{superproject}", str(root), cwd=tmp_path)
    git("submodule", "update", "-q", "--init", cwd=root)
    git("switch", "-q", VERSION, cwd=fork)
    assert held(root) == 15
    return root


def held(root):
    return int(git("rev-list", "--count", "--all", "--reflog", "HEAD", cwd=root / LIB))


def shrink(*args):
    return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)], capture_output=True, text=True)


def test_without_yes_it_only_says_what_it_would_do(checkout):
    before = git("for-each-ref", cwd=checkout / LIB)
    result = shrink(checkout)
    assert (result.returncode, result.stderr) == (0, "")
    assert str(checkout) in result.stdout and "1 smaller ones" in result.stdout
    assert "run it again with --yes" in result.stdout
    assert (held(checkout), git("for-each-ref", cwd=checkout / LIB)) == (15, before)


def test_a_submodule_keeps_its_commit_and_files_and_loses_the_history(checkout):
    head = git("rev-parse", "HEAD", cwd=checkout / LIB)
    code = checkout / LIB / "code"
    written = code.stat().st_mtime_ns
    git_dir = checkout / ".git" / "modules" / LIB
    size = sum(p.stat().st_size for p in git_dir.rglob("*.pack"))
    assert shrink("--yes", checkout).returncode == 0
    assert (held(checkout), git("rev-parse", "HEAD", cwd=checkout / LIB)) == (1, head)
    assert sum(p.stat().st_size for p in git_dir.rglob("*.pack")) < size / 100
    assert code.stat().st_mtime_ns == written
    assert git("status", "--porcelain", cwd=checkout) == git("status", "--porcelain", cwd=checkout / LIB) == ""
    git("fsck", "--strict", cwd=checkout / LIB)
    assert "nothing to do" in shrink(checkout).stdout


def test_a_shrunk_submodule_follows_its_next_pin(checkout, fork, superproject):
    assert shrink("--yes", checkout).returncode == 0
    pin(superproject, commit(fork, "more"))
    git("pull", "-q", cwd=checkout)
    git("submodule", "update", "-q", cwd=checkout)
    assert (checkout / LIB / "more").is_file()
    assert held(checkout) == 2
    assert git("config", "remote.origin.fetch", cwd=checkout / LIB) == \
        f"+refs/heads/{VERSION}:refs/remotes/origin/{VERSION}"


def test_uncommitted_changes_survive(checkout):
    (checkout / LIB / "code").write_text("edited")
    (checkout / LIB / "staged").write_text("staged")
    git("add", "staged", cwd=checkout / LIB)
    (checkout / LIB / "untracked").write_text("untracked")
    status = git("status", "--porcelain", cwd=checkout / LIB)
    assert shrink("--yes", checkout).returncode == 0
    assert held(checkout) == 1
    assert git("status", "--porcelain", cwd=checkout / LIB) == status
    assert git("show", ":staged", cwd=checkout / LIB) == "staged"


def branch(lib):
    git("switch", "-q", "-c", "mine", cwd=lib)
    commit(lib, "mine")
    git("switch", "-q", "--detach", "HEAD^", cwd=lib)


def checked_out(lib):
    commit(lib, "mine")


def reflog(lib):
    commit(lib, "mine")
    git("switch", "-q", "--detach", "HEAD^", cwd=lib)


def stash(lib):
    (lib / "code").write_text("mine")
    git("stash", "-q", cwd=lib)


def tag(lib):
    git("tag", "-a", "-m", "mine", "mine", cwd=lib)


def another_remote(lib):
    git("update-ref", "refs/remotes/upstream/main", "HEAD", cwd=lib)


def rebase(lib):
    Path(git("rev-parse", "--absolute-git-dir", cwd=lib), "rebase-merge").mkdir()


def own_worktree(lib):
    git("worktree", "add", "-q", "--detach", str(lib.parents[2] / "of-lib"), cwd=lib)


@pytest.mark.parametrize("work,reason", [
    (branch, "lacks its commit"), (checked_out, "lacks its commit"), (reflog, "which only its reflog has"),
    (stash, "it has a stash"), (tag, "lacks its tag mine"), (another_remote, "it has refs/remotes/upstream/main"),
    (rebase, "in progress"), (own_worktree, "worktrees of its own")])
def test_a_submodule_with_something_only_it_has_stays_as_it_is(checkout, work, reason):
    work(checkout / LIB)
    before = held(checkout), git("for-each-ref", cwd=checkout / LIB)
    result = shrink("--yes", checkout)
    assert result.returncode == 0
    assert f"{LIB} stays as it is" in result.stdout and reason in result.stdout
    assert (held(checkout), git("for-each-ref", cwd=checkout / LIB)) == before


def test_a_pushed_branch_stays_without_its_history(checkout):
    lib = checkout / LIB
    git("switch", "-q", "-c", "pushed", cwd=lib)
    mine = commit(lib, "mine")
    git("push", "-q", "origin", "pushed", cwd=lib)
    git("switch", "-q", "--detach", "HEAD^", cwd=lib)
    assert shrink("--yes", checkout).returncode == 0
    assert git("rev-parse", "pushed", cwd=lib) == mine
    assert git("for-each-ref", "--format=%(refname)", cwd=lib) == "refs/heads/pushed"
    assert held(checkout) == 2


def test_a_partial_clone_is_small_already_and_downloads_nothing(checkout, fork):
    shutil.rmtree(checkout / LIB)
    shutil.rmtree(checkout / ".git" / "modules")
    commit(fork, "more")
    git("submodule", "update", "-q", "--init", "--filter=blob:none", cwd=checkout)
    packs = checkout / ".git" / "modules" / LIB / "objects" / "pack"
    before = sorted(packs.iterdir())
    assert held(checkout) > 1
    assert "nothing to do" in shrink("--yes", checkout).stdout
    assert sorted(packs.iterdir()) == before


def test_an_unreachable_remote_changes_nothing(checkout, fork):
    fork.rename(fork.with_name("moved"))
    result = shrink("--yes", checkout)
    assert result.returncode == 0 and f"{LIB} stays as it is" in result.stdout
    assert held(checkout) == 15


@pytest.fixture()
def without_lib(checkout):
    git("rm", "-q", "--cached", LIB, cwd=checkout)
    (checkout / ".gitmodules").write_text('[submodule "other"]\n\tpath = other\n\turl = file:///other\n')
    git("commit", "-q", "-a", "-m", "drop lib", cwd=checkout)
    return checkout


def test_a_dropped_submodule_goes_with_its_directory(without_lib):
    assert "not a submodule any more" not in shrink(without_lib).stdout
    assert (without_lib / LIB / "code").is_file()
    assert shrink("--yes", without_lib).returncode == 0
    assert not (without_lib / LIB).exists()
    assert not (without_lib / ".git" / "modules" / LIB).exists()
    assert git("status", "--porcelain", cwd=without_lib) == ""


def test_a_dropped_submodule_with_changes_stays(without_lib):
    (without_lib / LIB / "untracked").write_text("mine")
    assert "it has uncommitted changes" in shrink("--yes", without_lib).stdout
    assert (without_lib / LIB / "untracked").is_file() and held(without_lib) == 15


def test_a_submodule_cloned_under_an_older_name_is_not_a_dropped_one(checkout):
    modules = checkout / ".git" / "modules"
    (modules / LIB).rename(modules / "older")
    (checkout / LIB / ".git").write_text("gitdir: ../../.git/modules/older\n")
    git("config", "-f", str(modules / "older" / "config"), "core.worktree", f"../../../{LIB}", cwd=checkout)
    assert shrink("--yes", checkout).returncode == 0
    assert (checkout / LIB / "code").is_file() and held(checkout) == 1


def test_worktrees_have_submodules_of_their_own(checkout, tmp_path):
    linked = tmp_path / "linked"
    git("worktree", "add", "-q", str(linked), cwd=checkout)
    git("submodule", "update", "-q", "--init", cwd=linked)
    git("-C", str(linked / LIB), "fetch", "-q", "--unshallow", cwd=linked)
    assert shrink("--yes", linked).returncode == 0
    assert (held(checkout), held(linked)) == (1, 1)


def test_the_submodules_of_a_deleted_worktree_go(checkout, tmp_path):
    linked, kept = tmp_path / "linked", tmp_path / "kept"
    for path in linked, kept:
        git("worktree", "add", "-q", str(path), cwd=checkout)
        git("submodule", "update", "-q", "--init", cwd=path)
    commit(kept / LIB, "mine")
    shutil.rmtree(linked)
    shutil.rmtree(kept)
    result = shrink("--yes", checkout)
    assert result.returncode == 0
    assert "lacks its commit" in result.stdout
    assert [p.name for p in (checkout / ".git" / "worktrees").iterdir()] == ["kept"]


def test_a_deleted_worktree_keeps_a_commit_no_branch_has(checkout, tmp_path):
    linked = tmp_path / "linked"
    git("worktree", "add", "-q", "--detach", str(linked), cwd=checkout)
    commit(linked, "mine")
    shutil.rmtree(linked)
    assert "no branch has its commit" in shrink("--yes", checkout).stdout
    assert (checkout / ".git" / "worktrees" / "linked").is_dir()


def test_a_path_outside_a_checkout_is_refused(checkout, tmp_path):
    for path in tmp_path, checkout / LIB:
        result = shrink(path)
        assert result.returncode == 1 and "is not in a checkout" in result.stderr
