import subprocess
import sys
from pathlib import Path

import pytest

sys.path[:0] = [str(Path(__file__).resolve().parents[3] / "tests" / "drivers" / "harness")]

import services  # noqa: E402

RESOURCES = "tests/resources"


def git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def commit(repo, *names):
    for name in names:
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(name)
    git("add", "-A", cwd=repo)
    git("commit", "-q", "-m", names[0], cwd=repo)
    return git("rev-parse", "HEAD", cwd=repo)


@pytest.fixture()
def remote(tmp_path, monkeypatch):
    config = tmp_path / "gitconfig"
    config.write_text("[user]\n\tname = test\n\temail = test@example.com\n[init]\n\tdefaultBranch = main\n"
                      "[protocol \"file\"]\n\tallow = always\n[uploadpack]\n\tallowAnySHA1InWant = true\n"
                      "\tallowFilter = true\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.delenv("CI", raising=False)
    repo = tmp_path / "remote"
    git("init", "-q", str(repo), cwd=tmp_path)
    commit(repo, "old")
    git("switch", "-q", "-c", "v2026.12.09", cwd=repo)
    git("rm", "-q", "old", cwd=repo)
    commit(repo, "record.json", "duckdb/a.csv", "iresearch/b/c.txt", "croaring/d.txt")
    git("switch", "-q", "main", cwd=repo)
    return repo


def pin(root, sha):
    git("update-index", "--add", "--cacheinfo", f"160000,{sha},{RESOURCES}", cwd=root)
    git("commit", "-q", "-m", "pin", cwd=root)


@pytest.fixture()
def root(tmp_path, remote):
    top = tmp_path / "root"
    git("init", "-q", str(top), cwd=tmp_path)
    (top / ".gitmodules").write_text(f'[submodule "{RESOURCES}"]\n\tpath = {RESOURCES}\n\turl = file://{remote}\n'
                                     "\tshallow = true\n\tupdate = none\n")
    git("add", ".gitmodules", cwd=top)
    pin(top, git("rev-parse", "v2026.12.09", cwd=remote))
    return top


def files(root):
    top = root / RESOURCES
    return sorted(str(p.relative_to(top)) for p in top.rglob("*") if p.is_file() and p.name != ".git")


def absent(root):
    return [line for line in git("rev-list", "--objects", "--missing=print", "--no-walk", "HEAD",
                                 cwd=root / RESOURCES).splitlines() if line.startswith("?")]


def test_only_the_directory_asked_for_is_downloaded(root):
    services.check_out(root, RESOURCES, "iresearch")
    assert files(root) == ["iresearch/b/c.txt", "record.json"]
    assert len(absent(root)) == 2
    assert git("status", "--porcelain", cwd=root) == ""


def test_the_directories_asked_for_add_up_and_follow_the_pin(root, remote):
    services.check_out(root, RESOURCES, "iresearch")
    services.check_out(root, RESOURCES, "duckdb")
    services.check_out(root, RESOURCES, "duckdb")
    assert files(root) == ["duckdb/a.csv", "iresearch/b/c.txt", "record.json"]
    git("switch", "-q", "v2026.12.09", cwd=remote)
    pin(root, commit(remote, "duckdb/new.csv", "croaring/new.txt"))
    services.check_out(root, RESOURCES, "duckdb")
    assert files(root) == ["duckdb/a.csv", "duckdb/new.csv", "iresearch/b/c.txt", "record.json"]


def test_a_changed_file_is_restored(root):
    services.check_out(root, RESOURCES, "iresearch")
    (root / RESOURCES / "iresearch" / "b" / "c.txt").write_text("changed")
    services.check_out(root, RESOURCES, "iresearch")
    assert (root / RESOURCES / "iresearch" / "b" / "c.txt").read_text() == "iresearch/b/c.txt"


def test_a_full_checkout_stays_full(root):
    git("submodule", "update", "-q", "--init", "--checkout", "--depth=1", RESOURCES, cwd=root)
    everything = files(root)
    services.check_out(root, RESOURCES, "iresearch")
    assert files(root) == everything == ["croaring/d.txt", "duckdb/a.csv", "iresearch/b/c.txt", "record.json"]


def test_a_submodule_without_directories_comes_whole(root):
    services.check_out(root, RESOURCES)
    assert files(root) == ["croaring/d.txt", "duckdb/a.csv", "iresearch/b/c.txt", "record.json"]


def test_a_branch_with_older_code_finds_everything_after_a_ci_job(root, remote, monkeypatch):
    monkeypatch.setenv("CI", "true")
    services.check_out(root, RESOURCES, "iresearch")
    git("switch", "-q", "v2026.12.09", cwd=remote)
    pin(root, commit(remote, "duckdb/new.csv"))
    git("submodule", "update", "-q", "--init", "--checkout", "--depth=1", RESOURCES, cwd=root)
    git("checkout-index", "--all", "--force", "--quiet", cwd=root / RESOURCES)
    assert files(root) == ["croaring/d.txt", "duckdb/a.csv", "duckdb/new.csv", "iresearch/b/c.txt", "record.json"]


def test_ci_completes_a_partial_checkout_it_finds(root, monkeypatch):
    services.check_out(root, RESOURCES, "iresearch")
    monkeypatch.setenv("CI", "true")
    services.check_out(root, RESOURCES, "iresearch")
    assert files(root) == ["croaring/d.txt", "duckdb/a.csv", "iresearch/b/c.txt", "record.json"]
    assert absent(root) == [] and git("status", "--porcelain", cwd=root) == ""


def test_a_linked_worktree_has_a_checkout_of_its_own(root, tmp_path):
    services.check_out(root, RESOURCES, "iresearch")
    git("worktree", "add", "-q", str(tmp_path / "linked"), cwd=root)
    services.check_out(tmp_path / "linked", RESOURCES, "croaring")
    assert files(tmp_path / "linked") == ["croaring/d.txt", "record.json"]
    assert files(root) == ["iresearch/b/c.txt", "record.json"]


@pytest.mark.parametrize("ci", ["", "true"])
def test_a_download_that_misses_the_pinned_commit_is_tried_again(root, remote, tmp_path, monkeypatch, ci):
    monkeypatch.setenv("CI", ci)
    late = tmp_path / "late"
    git("clone", "-q", "--branch", "v2026.12.09", str(remote), str(late), cwd=tmp_path)
    pin(root, commit(late, "iresearch/new.txt"))
    monkeypatch.setattr(services.time, "sleep",
                        lambda _: git("fetch", "-q", str(late), "HEAD:refs/heads/late", cwd=remote))
    services.check_out(root, RESOURCES, "iresearch")
    assert {"iresearch/b/c.txt", "iresearch/new.txt"} <= set(files(root))


def test_a_download_that_never_works_is_an_error(root, remote, monkeypatch):
    remote.rename(remote.with_name("gone"))
    waits = []
    monkeypatch.setattr(services.time, "sleep", waits.append)
    with pytest.raises(subprocess.CalledProcessError):
        services.check_out(root, RESOURCES, "iresearch")
    assert waits == [1, 2, 4]
