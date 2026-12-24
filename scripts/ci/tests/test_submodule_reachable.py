import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "check_submodule_pointers.py"
sys.path[:0] = [str(SCRIPT.parent)]

import check_submodule_pointers as pointers  # noqa: E402

IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com"]


def git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


def commit(repo, name):
    (repo / name).write_text(name)
    git("add", name, cwd=repo)
    git(*IDENTITY, "commit", "-q", "-m", name, cwd=repo)
    return git("rev-parse", "HEAD", cwd=repo)


@pytest.fixture()
def remote(tmp_path):
    bare = tmp_path / "remote.git"
    git("init", "-q", "--bare", str(bare), cwd=tmp_path)
    git("config", "uploadpack.allowAnySHA1InWant", "true", cwd=bare)
    git("config", "uploadpack.allowFilter", "true", cwd=bare)
    work = tmp_path / "work"
    work.mkdir()
    git("init", "-q", cwd=work)
    served = commit(work, "served")
    git("push", "-q", str(bare), "HEAD:refs/heads/v2026.10.24", cwd=work)
    unserved = commit(work, "unserved")
    return f"file://{bare}", served, unserved


def superproject(tmp_path, url, gitlinks, entries=None):
    root = tmp_path / "super"
    root.mkdir()
    git("init", "-q", cwd=root)
    (root / ".gitmodules").write_text("".join(
        f'[submodule "{entry}"]\n\tpath = {entry}\n\turl = {url}\n' for entry in entries or gitlinks))
    git("add", ".gitmodules", cwd=root)
    for path, sha in gitlinks.items():
        git("update-index", "--add", "--cacheinfo", f"160000,{sha},{path}", cwd=root)
    git(*IDENTITY, "commit", "-q", "-m", "gitlinks", cwd=root)
    return root


def reachable(root):
    return subprocess.run([sys.executable, str(SCRIPT), "--reachable", "--rev", "HEAD", "--base", "HEAD"],
                          cwd=root, capture_output=True, text=True)


@pytest.fixture()
def fetches(tmp_path, monkeypatch):
    real = shutil.which("git")
    work = tmp_path / "fetch"
    git("init", "-q", str(work), cwd=tmp_path)
    log = tmp_path / "fetches.log"
    log.touch()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()

    def install(body):
        wrapper = bin_dir / "git"
        wrapper.write_text(f'#!/bin/bash\nif [[ " $* " == *" fetch "* ]]; then\n  echo fetch >> "{log}"\n'
                           f'  n=$(wc -l < "{log}")\n  {body}\nfi\nexec "{real}" "$@"\n')
        wrapper.chmod(0o755)
        monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
        monkeypatch.setattr(pointers.time, "sleep", lambda _: None)
        return str(work), lambda: len(log.read_text().splitlines())

    return install


@pytest.mark.parametrize("hang", ["sleep 120", 'export GIT_CONFIG_GLOBAL="{stalling}"'], ids=["at once", "downloading"])
def test_a_fetch_that_hangs_is_stopped_and_tried_again(tmp_path, remote, fetches, monkeypatch, hang):
    url, served, _ = remote
    stalling = tmp_path / "stalling"
    stalling.write_text('[uploadpack]\n\tpackObjectsHook = "sleep 120;"\n')
    work, count = fetches(f"if [[ $n == 1 ]]; then {hang.format(stalling=stalling)}; fi")
    monkeypatch.setattr(pointers, "FETCH_SECONDS", 5)
    started = time.monotonic()
    assert pointers.fetch(work, url, served) is None
    assert count() > 1 and time.monotonic() - started < 100


def test_a_remote_that_keeps_failing_is_reported_with_gits_error(remote, fetches, monkeypatch):
    url, served, _ = remote
    work, count = fetches('echo "fatal: unable to access: Failed to connect" >&2; exit 128')
    monkeypatch.setattr(pointers, "submodule_url", lambda path, rev: url)
    error = pointers.unreachable(work, "dep", served, None)
    assert error == f"dep: cannot fetch {served} from {url}: fatal: unable to access: Failed to connect"
    assert count() == pointers.FETCH_ATTEMPTS


def test_a_commit_the_remote_does_not_have_is_not_tried_again(remote, fetches):
    url, _, unserved = remote
    work, count = fetches(":")
    assert pointers.NOT_SERVED in pointers.fetch(work, url, unserved)
    assert count() == 1


def test_a_gitlink_its_remote_serves_passes(tmp_path, remote):
    url, served, _ = remote
    result = reachable(superproject(tmp_path, url, {"dep": served}))
    assert result.returncode == 0, result.stderr


def test_a_gitlink_its_remote_does_not_serve_fails(tmp_path, remote):
    url, _, unserved = remote
    result = reachable(superproject(tmp_path, url, {"dep": unserved}))
    assert result.returncode == 1
    assert f"dep points at {unserved}, which {url} does not serve" in result.stderr


def test_a_gitlink_without_a_gitmodules_entry_fails(tmp_path, remote):
    url, served, _ = remote
    result = reachable(superproject(tmp_path, url, {"dep": served}, entries=["other"]))
    assert result.returncode == 1
    assert "dep is a gitlink without a .gitmodules entry" in result.stderr


def test_every_gitlink_is_fetched_and_only_the_unserved_one_is_reported(tmp_path, remote):
    url, served, unserved = remote
    links = {f"served{n}": served for n in range(8)} | {"bad": unserved}
    result = reachable(superproject(tmp_path, url, links))
    assert result.returncode == 1
    assert result.stderr.splitlines() == [f"bad points at {unserved}, which {url} does not serve"]


def test_the_urls_come_from_the_commit_not_the_work_tree(tmp_path, remote):
    url, served, _ = remote
    root = superproject(tmp_path, url, {"dep": served})
    (root / ".gitmodules").write_text('[submodule "dep"]\n\tpath = dep\n\turl = file:///nonexistent\n')
    result = reachable(root)
    assert result.returncode == 0, result.stderr
