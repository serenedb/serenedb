#!/usr/bin/env python3
"""Give existing serenedb checkouts the submodules of a new clone.

Git keeps the repositories of all submodules once per checkout and once more
for each of its worktrees. In every checkout given (the current one by
default) and all its worktrees:
  - a submodule keeps the commit it is on and the ones its local branches
    point at, without the history before them;
  - a submodule that .gitmodules no longer has goes, with its directory;
  - the submodules of a deleted worktree go.
The files of the submodules that stay are not touched, so nothing rebuilds.

Nothing goes that exists only here. A submodule stays as it is, listed with
the reason, when its remote lacks one of its commits or tags, when it has a
stash, refs of another remote, worktrees of its own or an operation in
progress, and, where it would go, when it has uncommitted changes. That
includes commits only a reflog still has: to give those up, run
git -C <submodule> reflog expire --expire=now --all

Without --yes it only prints what it would do.
"""
import argparse
import concurrent.futures
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import check_submodule_pointers as pointers

IN_PROGRESS = ("rebase-merge", "rebase-apply", "sequencer", "MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD",
               "BISECT_LOG")
REMOTE_REFS = "refs/remotes/origin/"
MIB = 1 << 20
LISTED = 5 * MIB
WORKERS = min(8, os.cpu_count() or 1)


class GitFailed(Exception):
    pass


class Repository:
    def __init__(self, git_dir, name):
        self.git_dir = git_dir
        self.name = name
        self.files = self.checked_out_in()
        self.goes = False
        self.size = 0
        self.left = 0
        self.reason = None
        self.work = False
        self.failed = False
        self.keep = []
        self.drop = []
        self.default = None

    def git(self, *args, stdin=None):
        env = {**os.environ, "GIT_DIR": str(self.git_dir), "GIT_WORK_TREE": str(self.git_dir)}
        proc = subprocess.run(["git", *args], env=env, input=stdin, capture_output=True, text=True, errors="replace")
        if proc.returncode != 0:
            raise GitFailed((proc.stderr.strip() or f"git {args[0]} exited with {proc.returncode}").splitlines()[-1])
        return proc.stdout.strip()

    def succeeds(self, *args):
        try:
            self.git(*args)
        except GitFailed:
            return False
        return True

    def checked_out_in(self):
        proc = subprocess.run(["git", "config", "-f", str(self.git_dir / "config"), "core.worktree"],
                              capture_output=True, text=True)
        files = Path(os.path.normpath(self.git_dir / proc.stdout.strip()))
        link = files / ".git"
        if proc.returncode != 0 or not link.is_file():
            return None
        target = link.read_text().strip().removeprefix("gitdir: ")
        return files if (files / target).resolve() == self.git_dir.resolve() else None

    def plan(self):
        self.size = disk_usage(self.git_dir) + (disk_usage(self.files) if self.goes and self.files else 0)
        try:
            self.reason = self.only_here()
        except GitFailed as e:
            self.reason = str(e)
        self.work = self.work and not self.reason

    def only_here(self):
        if self.goes:
            for name, git_dir in repositories(self.git_dir / "modules"):
                nested = Repository(git_dir, name)
                nested.goes = True
                nested.plan()
                if nested.reason:
                    return f"in its submodule {name}, {nested.reason}"
        if any((self.git_dir / name).exists() for name in IN_PROGRESS):
            return "a rebase, merge or the like is in progress"
        if (self.git_dir / "worktrees").is_dir() and any((self.git_dir / "worktrees").iterdir()):
            return "it has worktrees of its own"
        refs = dict(line.split(" ") for line in
                    self.git("for-each-ref", "--format=%(refname) %(objectname)").splitlines())
        if "refs/stash" in refs:
            return "it has a stash"
        for ref in refs:
            if not ref.startswith(("refs/heads/", "refs/tags/", REMOTE_REFS)):
                return f"it has {ref}"
        if not self.succeeds("rev-parse", "-q", "--verify", "HEAD^{commit}"):
            return "it has no commit checked out"
        if self.goes and self.uncommitted():
            return "it has uncommitted changes"

        cloned = self.cloned_branch(refs)
        branches = {ref: sha for ref, sha in refs.items() if ref.startswith("refs/heads/") and ref != cloned}
        self.keep = sorted({self.git("rev-parse", "HEAD"), *branches.values()})
        self.drop = [ref for ref in refs if ref not in branches]
        if not self.goes and (self.succeeds("config", "remote.origin.promisor") or int(
                self.git("rev-list", "--count", "--all", "--reflog", "HEAD")) <= len(self.keep)):
            return None

        self.work = True
        if not self.goes:
            self.left = int(self.git("rev-list", "--disk-usage", "--objects", "--no-walk", *self.keep))
        url = self.git("config", "remote.origin.url")
        served = {}
        for line in self.git("ls-remote", "--symref", url, "HEAD", "refs/tags/*").splitlines():
            value, ref = line.split("\t")
            if value.startswith("ref: "):
                self.default = value.removeprefix("ref: refs/heads/")
            else:
                served[ref] = value
        for ref, sha in refs.items():
            if ref.startswith("refs/tags/") and served.get(ref) != sha:
                return f"{url} lacks its tag {ref.removeprefix('refs/tags/')}"
        return self.lacking(url, {sha for ref, sha in refs.items() if ref.startswith(REMOTE_REFS)})

    def uncommitted(self):
        if self.files:
            return bool(subprocess.run(["git", "status", "--porcelain"], cwd=self.files, check=True,
                                       capture_output=True, text=True).stdout.strip())
        return (self.git_dir / "index").exists() and bool(self.git("diff-index", "--cached", "HEAD"))

    def cloned_branch(self, refs):
        if not self.succeeds("symbolic-ref", "-q", f"{REMOTE_REFS}HEAD"):
            return None
        default = self.git("symbolic-ref", f"{REMOTE_REFS}HEAD")
        branch = f"refs/heads/{default.removeprefix(REMOTE_REFS)}"
        checked_out = (self.git_dir / "HEAD").read_text().strip() == f"ref: {branch}"
        return branch if refs.get(branch) == refs.get(default) and not checked_out else None

    def lacking(self, url, fetched):
        commits = self.git("rev-list", "--no-walk", "--reflog", "HEAD", "--branches").split()
        asked = sorted({*self.git("merge-base", "--independent", *commits, *fetched).split()} - fetched)
        if not asked:
            return None
        with tempfile.TemporaryDirectory() as work:
            subprocess.run(["git", "init", "-q", "--bare", work], check=True)
            error = pointers.fetch(work, url, *asked)
        if error is None:
            return None
        sha = next((s for s in asked if s in error), None)
        if pointers.NOT_SERVED not in error or sha is None:
            return f"cannot ask {url}: {error.splitlines()[-1]}"
        commit = self.git("log", "-1", "--format=%h (%s)", sha)
        if self.git("for-each-ref", "--count=1", "--contains", sha) or \
                self.succeeds("merge-base", "--is-ancestor", sha, "HEAD"):
            return f"{url} lacks its commit {commit}"
        return f"{url} lacks {commit}, which only its reflog has"

    def act(self):
        try:
            self.remove() if self.goes else self.shrink()
        except (GitFailed, OSError) as e:
            self.reason = str(e)
            self.failed = True

    def shrink(self):
        self.git("fetch", "-q", "--no-tags", "--no-recurse-submodules", "--no-auto-maintenance", "--depth", "1",
                 "origin", *self.keep)
        if self.default:
            self.git("config", "--replace-all", "remote.origin.fetch",
                     f"+refs/heads/{self.default}:{REMOTE_REFS}{self.default}")
        self.git("update-ref", "--stdin", stdin="".join(f"option no-deref\ndelete {ref}\n" for ref in self.drop))
        self.git("reflog", "expire", "--expire=now", "--expire-unreachable=now", "--all")
        self.git("gc", "-q", "--prune=now")
        self.left = disk_usage(self.git_dir)

    def remove(self):
        if self.files:
            shutil.rmtree(self.files)
        shutil.rmtree(self.git_dir)


class Checkout:
    def __init__(self, path, admin, deleted=False):
        self.path = path
        self.admin = admin
        self.deleted = deleted
        self.reason = None
        self.failed = False
        self.repositories = [Repository(git_dir, name) for name, git_dir in repositories(admin / "modules")]
        known = None if deleted else submodules(path)
        for repo in self.repositories:
            repo.goes = deleted or known is not None and not known & {
                repo.name, repo.files and os.path.relpath(repo.files, path)}

    def plan_deleted(self, common):
        self.reason = next((f"in {r.name}, {r.reason}" for r in self.repositories if r.reason), None)
        head = (self.admin / "HEAD").read_text().strip()
        if not self.reason and not head.startswith("ref: ") and not subprocess.run(
                ["git", f"--git-dir={common}", "for-each-ref", "--count=1", "--contains", head],
                capture_output=True, text=True).stdout.strip():
            self.reason = f"no branch has its commit {head[:12]}"

    def delete(self):
        try:
            shutil.rmtree(self.admin)
        except OSError as e:
            self.reason = str(e)
            self.failed = True


def repositories(modules):
    found = []
    if modules.is_dir():
        for path in sorted(p for p in modules.iterdir() if p.is_dir()):
            if (path / "HEAD").is_file() and (path / "objects").is_dir():
                found.append((path.name, path))
            else:
                found += [(f"{path.name}/{name}", git_dir) for name, git_dir in repositories(path)]
    return found


def disk_usage(path):
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_blocks * 512
            except FileNotFoundError:
                pass
    return total


def submodules(path):
    proc = subprocess.run(["git", "config", "-f", str(path / ".gitmodules"), "--get-regexp",
                           r"^submodule\..*\.path$"], capture_output=True, text=True)
    if proc.returncode != 0:
        return None
    return {part for line in proc.stdout.splitlines()
            for part in re.fullmatch(r"submodule\.(.*)\.path (.*)", line).groups()}


def checkouts(paths):
    commons = []
    for path in paths:
        proc = subprocess.run(["git", "-C", path, "rev-parse", "--path-format=absolute", "--git-common-dir"],
                              capture_output=True, text=True)
        common = Path(proc.stdout.strip())
        if proc.returncode != 0 or common.name != ".git":
            sys.exit(f"{path} is not in a checkout of serenedb")
        if common not in commons:
            commons.append(common)
    for common in commons:
        yield common, Checkout(common.parent, common)
        for admin in sorted((common / "worktrees").glob("*")):
            link = Path(os.path.normpath(admin / (admin / "gitdir").read_text().strip()))
            if link.exists() or not (admin / "locked").exists():
                yield common, Checkout(link.parent, admin, not link.exists())


def mib(size):
    return f"{size / MIB:7.0f} MiB"


def report(checkout, yes):
    if checkout.deleted:
        size = sum(repo.size for repo in checkout.repositories)
        print(f"{checkout.path}, a deleted worktree")
        print(f"{mib(size)}  " + (f"stay: {checkout.reason}" if checkout.reason else "went" if yes else "go"))
        return 0 if checkout.reason else size
    print(checkout.path)
    counted = small = 0
    small_size = 0
    for repo in sorted(checkout.repositories, key=lambda r: -r.size):
        if repo.reason:
            print(f"{mib(repo.size)}  {repo.name} {'FAILED' if repo.failed else 'stays as it is'}: {repo.reason}")
        elif repo.work:
            counted += repo.size - repo.left
            if repo.size < LISTED:
                small += 1
                small_size += repo.size
            elif repo.goes:
                print(f"{mib(repo.size)}  {repo.name}, not a submodule any more, {'went' if yes else 'goes'}")
            else:
                print(f"{mib(repo.size)}  {repo.name}, {'' if yes else 'about '}{mib(repo.left).strip()} left")
    if small:
        print(f"{mib(small_size)}  {small} smaller ones")
    if not counted:
        print("             nothing to do")
    return counted


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("checkouts", nargs="*", default=["."], metavar="CHECKOUT",
                        help="a checkout or one of its worktrees; the current one by default")
    parser.add_argument("--yes", action="store_true", help="do it instead of printing it")
    args = parser.parse_args()
    for name in subprocess.run(["git", "rev-parse", "--local-env-vars"], capture_output=True, text=True,
                               check=True).stdout.split():
        os.environ.pop(name, None)
    os.environ["GIT_TERMINAL_PROMPT"] = "0"

    found = list(checkouts(args.checkouts))
    everything = [repo for _, checkout in found for repo in checkout.repositories]
    with concurrent.futures.ThreadPoolExecutor(WORKERS) as pool:
        list(pool.map(Repository.plan, everything))
        for common, checkout in found:
            if checkout.deleted:
                checkout.plan_deleted(common)
        if args.yes:
            list(pool.map(Repository.act, (repo for _, checkout in found if not checkout.deleted
                                           for repo in checkout.repositories if repo.work)))
            for _, checkout in found:
                if checkout.deleted and not checkout.reason:
                    checkout.delete()
    total = sum(report(checkout, args.yes) for _, checkout in found) / (1 << 30)
    print(f"{total:.1f} GiB freed" if args.yes else
          f"about {total:.1f} GiB to free: run it again with --yes" if total else "nothing to free")
    return int(any(thing.failed for thing in [*everything, *(checkout for _, checkout in found)]))


if __name__ == "__main__":
    sys.exit(main())
