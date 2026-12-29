import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "shrink_checkout.py"
sys.path[:0] = [str(SCRIPT.parent)]

import shrink_checkout  # noqa: E402

LIB = "third_party/lib"
VERSION = "v2026.10.20"


def git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def commit(repo, name, size=0):
    (repo / name).write_bytes(os.urandom(size) or name.encode())
    git("add", name, cwd=repo)
    git("commit", "-q", "-m", name, cwd=repo)
    return git("rev-parse", "HEAD", cwd=repo)


def use_config(path, monkeypatch):
    path.write_text("[user]\n\tname = test\n\temail = test@example.com\n[init]\n\tdefaultBranch = main\n"
                    "[protocol \"file\"]\n\tallow = always\n[uploadpack]\n\tallowAnySHA1InWant = true\n"
                    "\tallowFilter = true\n[receive]\n\tdenyCurrentBranch = ignore\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(path))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_COMMITTER_DATE", f"@{int(time.time()) - 3600} +0000")
    return path


@pytest.fixture(autouse=True)
def config(tmp_path, monkeypatch):
    return use_config(tmp_path / "gitconfig", monkeypatch)


@pytest.fixture(scope="session")
def fork_once(tmp_path_factory):
    directory = tmp_path_factory.mktemp("fork")
    work = directory / "fork"
    with pytest.MonkeyPatch.context() as monkeypatch:
        use_config(directory / "gitconfig", monkeypatch)
        git("init", "-q", str(work), cwd=directory)
        commit(work, "base")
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
def fork(tmp_path, fork_once):
    return Path(shutil.copytree(fork_once, tmp_path / "fork"))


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


def packed(root):
    return sum(path.stat().st_size for path in (root / ".git" / "modules" / LIB).rglob("*.pack"))


def script(*args):
    return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)], capture_output=True, text=True)


def objects_of(git_dir):
    return set(git(f"--git-dir={git_dir}", f"--work-tree={git_dir}", "cat-file", "--batch-all-objects",
                   "--batch-check=%(objectname)", cwd=git_dir).split())


def objects(root):
    return set().union(*(objects_of(path.parent) for path in (root / ".git").rglob("objects") if path.is_dir()))


def age(root, seconds=60):
    for path in (root / ".git").rglob("*"):
        if path.is_file():
            os.utime(path, (time.time() - seconds,) * 2)


@pytest.fixture()
def shrink(checkout, fork):
    def run(path=checkout):
        before = objects(checkout)
        age(checkout)
        result = script("--yes", path)
        assert result.stderr == ""
        lost = before - objects(checkout)
        assert lost <= {line.split(" ")[0] for line in git("rev-list", "--objects", "--all", cwd=fork).splitlines()}
        return result

    return run


def test_without_yes_it_only_says_what_it_would_do(checkout):
    before = objects(checkout), git("for-each-ref", cwd=checkout / LIB)
    result = script(checkout)
    assert (result.returncode, result.stderr) == (0, "")
    assert str(checkout) in result.stdout and "1 smaller ones" in result.stdout
    assert "run it again with --yes" in result.stdout
    assert (objects(checkout), git("for-each-ref", cwd=checkout / LIB)) == before


def test_a_submodule_keeps_its_commit_and_files_and_loses_the_history(checkout, shrink):
    head = git("rev-parse", "HEAD", cwd=checkout / LIB)
    code = checkout / LIB / "code"
    written = code.stat().st_mtime_ns
    size = packed(checkout)
    assert shrink().returncode == 0
    assert (held(checkout), git("rev-parse", "HEAD", cwd=checkout / LIB)) == (1, head)
    assert packed(checkout) < size / 100
    assert code.stat().st_mtime_ns == written
    assert git("status", "--porcelain", cwd=checkout) == git("status", "--porcelain", cwd=checkout / LIB) == ""
    git("fsck", "--strict", cwd=checkout / LIB)
    assert "nothing to do" in script(checkout).stdout


def test_a_shrunk_submodule_follows_its_next_pin_and_gets_its_history_back(checkout, fork, superproject, shrink):
    assert shrink().returncode == 0
    pin(superproject, commit(fork, "more"))
    git("pull", "-q", cwd=checkout)
    git("submodule", "update", "-q", cwd=checkout)
    assert (checkout / LIB / "more").is_file()
    assert held(checkout) == 2
    git("fetch", "-q", "--unshallow", cwd=checkout / LIB)
    assert held(checkout) == 17


@pytest.mark.parametrize("split", [[], ["--split"]])
def test_the_commit_graph_goes_with_the_commits_it_lists(checkout, fork, shrink, split):
    another_branch(checkout / LIB, fork, "theirs")
    git("fetch", "-q", "--unshallow", cwd=checkout / LIB)
    git("commit-graph", "write", "--reachable", *split, cwd=checkout / LIB)
    assert shrink().returncode == 0
    git("fetch", "-q", "--unshallow", cwd=checkout / LIB)
    git("fsck", cwd=checkout / LIB)


def test_changes_in_a_submodule_and_in_serenedb_survive(checkout, shrink):
    for root in checkout, checkout / LIB:
        (root / "staged").write_text("staged")
        git("add", "staged", cwd=root)
        (root / "staged").write_text("staged, then edited")
        (root / "untracked").write_text("untracked")
    (checkout / LIB / "code").write_text("edited")
    git("stash", "push", "-q", "--", "staged", cwd=checkout)
    git("switch", "-q", "-c", "mine", cwd=checkout)
    commit(checkout, "mine")
    status = [git("status", "--porcelain", cwd=root) for root in (checkout, checkout / LIB)]
    refs = git("for-each-ref", cwd=checkout)
    assert shrink().returncode == 0
    assert held(checkout) == 1
    assert [git("status", "--porcelain", cwd=root) for root in (checkout, checkout / LIB)] == status
    assert git("show", ":staged", cwd=checkout / LIB) == "staged"
    assert (checkout / LIB / "staged").read_text() == "staged, then edited"
    assert git("for-each-ref", cwd=checkout) == refs
    assert "nothing to do" in script(checkout).stdout


def back(lib):
    git("switch", "-q", "--detach", "HEAD^", cwd=lib)


def a_branch(lib, fork):
    git("switch", "-q", "-c", "mine", cwd=lib)
    commit(lib, "mine")
    back(lib)


def the_cloned_branch(lib, fork):
    git("switch", "-q", "main", cwd=lib)
    commit(lib, "mine")
    git("switch", "-q", "--detach", "HEAD@{2}", cwd=lib)


def the_checked_out_commit(lib, fork):
    commit(lib, "mine")


def a_commit_in_the_reflog(lib, fork):
    commit(lib, "mine")
    back(lib)


def a_commit_nothing_points_at(lib, fork):
    a_commit_in_the_reflog(lib, fork)
    git("reflog", "expire", "--expire=now", "--all", cwd=lib)


def a_branch_its_remote_deleted(lib, fork):
    git("switch", "-q", "-c", "mine", cwd=lib)
    commit(lib, "one")
    commit(lib, "two")
    git("push", "-q", "origin", "mine", cwd=lib)
    git("push", "-q", "origin", "--delete", "mine", cwd=lib)
    git("switch", "-q", "--detach", "HEAD^^", cwd=lib)


def an_old_branch_its_remote_deleted(lib, fork):
    a_branch_its_remote_deleted(lib, fork)
    git("reflog", "expire", "--expire=now", "--all", cwd=lib)


def a_commit_amended_before_its_push(lib, fork):
    commit(lib, "mine")
    git("commit", "-q", "--amend", "-m", "mine again", cwd=lib)
    git("push", "-q", "origin", "HEAD:refs/heads/mine", cwd=lib)


def another_branch(lib, fork, name):
    git("switch", "-q", "-c", name, cwd=fork)
    commit(fork, name)
    git("switch", "-q", VERSION, cwd=fork)
    git("fetch", "-q", "origin", f"{name}:refs/remotes/origin/{name}", cwd=lib)


def a_remote_branch_only_it_still_has(lib, fork):
    another_branch(lib, fork, "theirs")
    git("reflog", "expire", "--expire=now", "--all", cwd=lib)
    git("branch", "-q", "-D", "theirs", cwd=fork)
    git("reflog", "expire", "--expire=now", "--all", cwd=fork)
    git("gc", "-q", "--prune=now", cwd=fork)


def a_stash(lib, fork):
    (lib / "code").write_text("mine")
    git("stash", "-q", cwd=lib)


def a_dropped_stash(lib, fork):
    a_stash(lib, fork)
    git("stash", "drop", "-q", cwd=lib)


def a_file_no_longer_staged(lib, fork):
    (lib / "mine").write_text("mine")
    git("add", "mine", cwd=lib)
    git("reset", "-q", cwd=lib)
    (lib / "mine").unlink()


def a_tag(lib, fork):
    git("tag", "-a", "-m", "mine", "mine", cwd=lib)


def refs_of_another_remote(lib, fork):
    git("update-ref", "refs/remotes/upstream/main", "HEAD", cwd=lib)


def a_rebase(lib, fork):
    Path(git("rev-parse", "--absolute-git-dir", cwd=lib), "rebase-merge").mkdir()


def a_running_command(lib, fork):
    Path(git("rev-parse", "--absolute-git-dir", cwd=lib), "index.lock").touch()


def a_worktree(lib, fork):
    git("worktree", "add", "-q", "--detach", str(lib.parents[2] / "of-lib"), cwd=lib)


def borrowed_objects(lib, fork):
    git_dir = Path(git("rev-parse", "--absolute-git-dir", cwd=lib))
    (git_dir / "objects" / "info" / "alternates").write_text(f"{fork}/.git/objects\n")


def a_link_to_objects_elsewhere(lib, fork):
    objects_here = Path(git("rev-parse", "--absolute-git-dir", cwd=lib), "objects")
    objects_here.rename(fork.with_name("elsewhere"))
    objects_here.symlink_to(fork.with_name("elsewhere"))


@pytest.mark.parametrize("work,reason", [
    (a_branch, "no branch, tag or pull request"), (the_cloned_branch, "no branch, tag or pull request"),
    (the_checked_out_commit, "no branch, tag or pull request"), (a_commit_in_the_reflog, "which only its reflog points at"),
    (a_commit_nothing_points_at, "which nothing here points at"),
    (a_commit_amended_before_its_push, "which only its reflog points at"),
    (a_branch_its_remote_deleted, "no branch, tag or pull request"),
    (an_old_branch_its_remote_deleted, "no branch, tag or pull request"),
    (a_remote_branch_only_it_still_has, "lacks its commit"),
    (a_stash, "it has a stash"), (a_dropped_stash, "which nothing here points at"),
    (a_file_no_longer_staged, "it has 1 objects that no commit has"), (a_tag, "lacks its tag mine"),
    (refs_of_another_remote, "it has refs/remotes/upstream/main"), (a_rebase, "in progress"),
    (a_running_command, "in progress"), (a_worktree, "worktrees of its own"), (borrowed_objects, "it shares its objects"),
    (a_link_to_objects_elsewhere, "it shares its objects")])
def test_a_submodule_with_something_only_it_has_stays_as_it_is(checkout, fork, shrink, work, reason):
    work(checkout / LIB, fork)
    before = objects(checkout), git("for-each-ref", cwd=checkout / LIB)
    result = shrink()
    assert result.returncode == 0
    assert f"{LIB} stays as it is" in result.stdout and reason in result.stdout
    assert (objects(checkout), git("for-each-ref", cwd=checkout / LIB)) == before


def test_a_pushed_branch_stays_without_its_history(checkout, shrink):
    lib = checkout / LIB
    git("switch", "-q", "-c", "pushed", cwd=lib)
    mine = commit(lib, "mine")
    git("push", "-q", "origin", "pushed", cwd=lib)
    back(lib)
    git("branch", "empty", cwd=lib)
    assert shrink().returncode == 0
    assert git("rev-parse", "pushed", cwd=lib) == mine
    assert git("for-each-ref", "--format=%(refname:short)", cwd=lib).split() == ["empty", "pushed"]
    assert held(checkout) == 2


def test_a_commit_replaced_by_a_force_push_can_go(checkout, fork):
    lib = checkout / LIB
    replaced = commit(lib, "mine")
    git("push", "-q", "origin", "HEAD:refs/heads/mine", cwd=lib)
    git("commit", "-q", "--amend", "-m", "mine again", cwd=lib)
    git("push", "-q", "-f", "origin", "HEAD:refs/heads/mine", cwd=lib)
    before = objects(checkout)
    age(checkout)
    result = script("--yes", checkout)
    assert (result.returncode, result.stderr) == (0, "")
    assert held(checkout) == 1
    assert replaced in before - objects(checkout) <= objects_of(fork / ".git")


def test_a_commit_a_pull_request_has_can_go(checkout, fork, shrink):
    lib = checkout / LIB
    commit(lib, "mine")
    git("push", "-q", "origin", "HEAD:refs/pull/1/head", cwd=lib)
    back(lib)
    assert shrink().returncode == 0
    assert held(checkout) == 1


def test_it_fetches_only_the_default_branch_from_then_on(checkout, shrink):
    mine = "+refs/pull/*/head:refs/remotes/origin/pr/*"
    git("config", "--add", "remote.origin.fetch", mine, cwd=checkout / LIB)
    assert shrink().returncode == 0
    assert git("config", "--get-all", "remote.origin.fetch", cwd=checkout / LIB).split() == [
        f"+refs/heads/{VERSION}:refs/remotes/origin/{VERSION}", mine]


def test_a_partial_clone_is_small_already_and_downloads_nothing(checkout, fork, shrink):
    shutil.rmtree(checkout / LIB)
    shutil.rmtree(checkout / ".git" / "modules")
    commit(fork, "more")
    git("submodule", "update", "-q", "--init", "--filter=blob:none", cwd=checkout)
    packs = checkout / ".git" / "modules" / LIB / "objects" / "pack"
    before = sorted(packs.iterdir())
    assert held(checkout) > 1
    assert "nothing to do" in script("--yes", checkout).stdout
    assert sorted(packs.iterdir()) == before


def test_an_unreachable_remote_changes_nothing(checkout, fork):
    fork.rename(fork.with_name("moved"))
    result = script("--yes", checkout)
    assert result.returncode == 0 and f"{LIB} stays as it is" in result.stdout
    assert held(checkout) == 15


def test_a_commit_made_while_the_script_looks_is_noticed(checkout, monkeypatch):
    repo = shrink_checkout.Checkout(checkout, checkout / ".git").repositories[0]
    repo.plan()
    assert repo.work
    mine = commit(checkout / LIB, "mine")
    repo.act()
    assert repo.failed and repo.reason == "it changed while the script looked at it"
    assert git("cat-file", "-t", mine, cwd=checkout / LIB) == "commit" and held(checkout) == 16


def test_a_fetch_that_starts_while_it_works_is_noticed(checkout, monkeypatch):
    repo = shrink_checkout.Checkout(checkout, checkout / ".git").repositories[0]
    repo.plan()
    lock = repo.git_dir / "shallow.lock"

    def lock_first(*args, stdin=None, run=repo.git):
        if "--parents" in args:
            lock.write_text("theirs")
        return run(*args, stdin=stdin)

    monkeypatch.setattr(repo, "git", lock_first)
    repo.act()
    assert repo.failed and lock.read_text() == "theirs" and held(checkout) == 15


def interrupted(checkout, monkeypatch, step):
    age(checkout)
    repo = shrink_checkout.Checkout(checkout, checkout / ".git").repositories[0]
    repo.plan()

    def stop(*args, stdin=None, run=repo.git):
        if step in args:
            raise KeyboardInterrupt
        return run(*args, stdin=stdin)

    monkeypatch.setattr(repo, "git", stop)
    with pytest.raises(KeyboardInterrupt):
        repo.act()
    git("fsck", "--connectivity-only", cwd=checkout / LIB)


@pytest.mark.parametrize("step", ["config", "update-ref", "reflog", "gc"])
def test_the_next_run_finishes_an_interrupted_one(checkout, shrink, monkeypatch, step):
    interrupted(checkout, monkeypatch, step)
    size = packed(checkout)
    head = commit(checkout / LIB, "made after the interruption")
    git("push", "-q", "origin", "HEAD:refs/heads/later", cwd=checkout / LIB)
    assert "1 smaller ones" in script(checkout).stdout
    assert shrink().returncode == 0
    assert (held(checkout), git("rev-parse", "HEAD", cwd=checkout / LIB)) == (1, head)
    assert packed(checkout) < size / 100


def test_work_done_after_an_interrupted_run_stays(checkout, shrink, monkeypatch):
    interrupted(checkout, monkeypatch, "gc")
    a_dropped_stash(checkout / LIB, None)
    before = objects(checkout)
    assert "which nothing here points at" in shrink().stdout
    assert objects(checkout) == before


def test_a_commit_on_no_branch_loses_its_history_at_once(checkout, fork, superproject, shrink):
    git("switch", "-q", "-c", "ahead", cwd=fork)
    pin(superproject, commit(fork, "ahead"))
    git("switch", "-q", VERSION, cwd=fork)
    git("pull", "-q", cwd=checkout)
    git("submodule", "update", "-q", cwd=checkout)
    git("gc", "-q", cwd=checkout / LIB)
    size = packed(checkout)
    assert shrink().returncode == 0
    assert held(checkout) == 1 and packed(checkout) < size / 100


@pytest.mark.parametrize("moved", [False, True])
def test_history_that_an_update_cut_off_goes(checkout, fork, superproject, shrink, moved):
    git("fetch", "-q", "--depth", "1", "origin", git("rev-parse", "HEAD", cwd=checkout / LIB), cwd=checkout / LIB)
    if moved:
        pin(superproject, commit(fork, "more"))
        git("pull", "-q", cwd=checkout)
        git("submodule", "update", "-q", "--depth", "1", cwd=checkout)
    size = packed(checkout)
    assert size > 400_000
    assert shrink().returncode == 0
    assert held(checkout) == 1 and packed(checkout) < size / 100


def test_an_object_written_while_it_works_stays(checkout, monkeypatch):
    age(checkout)
    repo = shrink_checkout.Checkout(checkout, checkout / ".git").repositories[0]
    repo.plan()
    written = []

    def write_first(*args, stdin=None, run=repo.git):
        if "gc" in args:
            (checkout / "new").write_text("written meanwhile")
            written.append(git("hash-object", "-w", str(checkout / "new"), cwd=checkout / LIB))
        return run(*args, stdin=stdin)

    monkeypatch.setattr(repo, "git", write_first)
    repo.act()
    assert not repo.failed and held(checkout) == 1
    assert git("cat-file", "-p", written[0], cwd=checkout / LIB) == "written meanwhile"


@pytest.fixture()
def without_lib(checkout):
    git("rm", "-q", "--cached", LIB, cwd=checkout)
    (checkout / ".gitmodules").write_text('[submodule "other"]\n\tpath = other\n\turl = file:///other\n')
    git("commit", "-q", "-a", "-m", "drop lib", cwd=checkout)
    return checkout


def test_a_dropped_submodule_goes_with_its_directory(without_lib, shrink):
    assert "1 smaller ones" in script(without_lib).stdout
    assert (without_lib / LIB / "code").is_file()
    assert shrink().returncode == 0
    assert not (without_lib / LIB).exists()
    assert not (without_lib / ".git" / "modules" / LIB).exists()
    assert git("status", "--porcelain", cwd=without_lib) == ""


def an_untracked_file(lib, config):
    (lib / "mine").write_text("mine")


def an_untracked_file_status_does_not_show(lib, config):
    config.write_text(config.read_text() + "[status]\n\tshowUntrackedFiles = no\n")
    (lib / "mine").write_text("mine")


def an_ignored_file(lib, config):
    git_dir = Path(git("rev-parse", "--absolute-git-dir", cwd=lib))
    (git_dir / "info" / "exclude").write_text("mine\n")
    (lib / "mine").write_text("mine")


def an_edit(lib, config):
    (lib / "code").write_text("mine")


def a_hidden_edit(lib, config):
    git("update-index", "--skip-worktree", "code", cwd=lib)
    (lib / "code").write_text("mine")


def a_hook(lib, config):
    hook = Path(git("rev-parse", "--absolute-git-dir", cwd=lib), "hooks", "pre-commit")
    hook.parent.mkdir(exist_ok=True)
    hook.write_text("mine")


@pytest.mark.parametrize("work,reason", [
    (an_untracked_file, "no commit has, such as mine"), (an_untracked_file_status_does_not_show, "no commit has, such as mine"),
    (an_ignored_file, "no commit has, such as mine"), (an_edit, "no commit has, such as code"),
    (a_hidden_edit, "skip-worktree"), (a_hook, "hooks of its own"),
    (lambda lib, config: a_branch(lib, None), "no branch, tag or pull request"),
    (lambda lib, config: a_stash(lib, None), "it has a stash")])
def test_a_dropped_submodule_with_something_only_it_has_stays(without_lib, config, shrink, work, reason):
    work(without_lib / LIB, config)
    before = objects(without_lib), sorted((p.name, p.read_bytes()) for p in (without_lib / LIB).glob("*") if p.is_file())
    assert reason in shrink().stdout
    assert (objects(without_lib), sorted((p.name, p.read_bytes()) for p in (without_lib / LIB).glob("*")
                                         if p.is_file())) == before


def test_a_dropped_submodule_with_a_sparse_checkout_and_work_stays(without_lib, shrink):
    git("sparse-checkout", "set", "--cone", cwd=without_lib / LIB)
    (without_lib / LIB / "mine").write_text("mine")
    assert "no commit has, such as mine" in shrink().stdout
    assert git("status", "--porcelain", cwd=without_lib / LIB) == "?? mine"


def test_a_dropped_submodule_whose_files_moved_away_from_its_repository_stays(without_lib, shrink):
    git("config", "-f", str(without_lib / ".git" / "modules" / LIB / "config"), "core.worktree", "../nowhere",
        cwd=without_lib)
    assert shrink().returncode == 0
    assert (without_lib / LIB / "code").is_file()
    git("config", "-f", str(without_lib / ".git" / "modules" / LIB / "config"), "core.worktree",
        f"../../../../{LIB}", cwd=without_lib)
    assert held(without_lib) == 1 and git("status", "--porcelain", cwd=without_lib / LIB) == ""


def test_a_submodule_that_became_a_directory_of_serenedb_keeps_its_files(without_lib, shrink):
    link = without_lib / LIB / ".git"
    text = link.read_text()
    link.unlink()
    git("add", LIB, cwd=without_lib)
    git("commit", "-q", "-m", "lib is ours now", cwd=without_lib)
    link.write_text(text)
    assert shrink().returncode == 0
    assert (without_lib / LIB / "code").is_file()
    link.unlink()
    assert git("status", "--porcelain", cwd=without_lib) == ""


def test_a_submodule_cloned_under_an_older_name_is_not_a_dropped_one(checkout, shrink):
    modules = checkout / ".git" / "modules"
    (modules / LIB).rename(modules / "older")
    (checkout / LIB / ".git").write_text("gitdir: ../../.git/modules/older\n")
    git("config", "-f", str(modules / "older" / "config"), "core.worktree", f"../../../{LIB}", cwd=checkout)
    assert shrink().returncode == 0
    assert (checkout / LIB / "code").is_file() and held(checkout) == 1


@pytest.fixture()
def linked(checkout, tmp_path):
    path = tmp_path / "linked"
    git("worktree", "add", "-q", "--detach", str(path), cwd=checkout)
    git("submodule", "update", "-q", "--init", cwd=path)
    git("fetch", "-q", "--unshallow", cwd=path / LIB)
    return path


def test_worktrees_have_submodules_of_their_own(checkout, linked, shrink):
    commit(linked, "mine")
    (linked / "untracked").write_text("mine")
    status = git("status", "--porcelain", "--branch", cwd=linked), git("rev-parse", "HEAD", cwd=linked)
    assert shrink(linked).returncode == 0
    assert (held(checkout), held(linked)) == (1, 1)
    assert (git("status", "--porcelain", "--branch", cwd=linked), git("rev-parse", "HEAD", cwd=linked)) == status


def test_a_submodule_its_worktrees_borrow_from_stays(checkout, shrink, tmp_path):
    path = tmp_path / "linked"
    git("fetch", "-q", "--unshallow", cwd=checkout / LIB)
    commits = held(checkout)
    git("worktree", "add", "-q", "--detach", str(path), cwd=checkout)
    git("submodule", "update", "-q", "--init", "--reference", str(checkout / ".git" / "modules" / LIB), cwd=path)
    result = shrink()
    assert result.returncode == 0 and result.stdout.count("it shares its objects with another repository") == 2
    assert held(checkout) == commits
    git("fsck", "--connectivity-only", cwd=path / LIB)


def test_a_worktree_that_moved_is_not_touched(checkout, linked, shrink):
    mine = commit(linked, "mine")
    (linked / "staged").write_text("staged")
    git("add", "staged", cwd=linked)
    commit(linked / LIB, "mine")
    status = git("status", "--porcelain", "--ignore-submodules=all", cwd=linked)
    moved = linked.with_name("moved")
    linked.rename(moved)
    before = objects(checkout) - objects_of(checkout / ".git" / "modules" / LIB)
    result = shrink()
    assert result.returncode == 0
    assert "a worktree git no longer finds" in result.stdout and "git worktree repair" in result.stdout
    assert f"pruning it loses {LIB}: no branch, tag or pull request" in result.stdout
    assert before <= objects(checkout)
    git("worktree", "repair", str(moved), cwd=checkout)
    assert git("rev-parse", "HEAD", cwd=moved) == mine
    assert git("status", "--porcelain", "--ignore-submodules=all", cwd=moved) == status


def test_a_path_outside_a_checkout_is_refused(checkout, tmp_path):
    for path in tmp_path, checkout / LIB:
        result = script(path)
        assert result.returncode == 1 and "is not in a checkout" in result.stderr
