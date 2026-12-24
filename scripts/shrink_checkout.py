#!/usr/bin/env python3
"""Give existing serenedb checkouts the submodules of a new clone.

Git keeps the repositories of all submodules once per checkout and once more
for each of its worktrees. In every checkout given (the current one by
default) and all its worktrees:
  - a submodule keeps the commit it is on and the ones its local branches
    point at, without the history before them, which its remote has and
    git fetch --unshallow brings back;
  - a submodule that .gitmodules no longer has goes, with its directory.
The files of the submodules that stay are not touched, so nothing rebuilds,
and neither is anything of serenedb itself: no branch, stash, change or
worktree. For a worktree that git no longer finds it prints what to run.

Nothing goes that exists only here. A submodule stays as it is, listed with
the reason, when it has
  - a commit made here, on one of its branches or below the commit it is on,
    that no branch, tag or pull request of its remote has;
  - a tag, or any other commit, that its remote lacks, also when only a reflog
    points at it, or nothing at all, as at a dropped stash. A commit replaced
    by a force push can go, since the remote still has it;
  - staged versions of files that no commit has, once they are not staged any
    more;
  - a stash, refs of another remote, worktrees of its own, objects it shares
    with another repository, or a rebase, merge or the like in progress;
  - where it would go: changes, untracked files, files that git ignores, or
    hooks.
To give up commits that only a reflog has, and what nothing points at, run
  git -C <submodule> reflog expire --expire=now --all
  git -C <submodule> gc --prune=now

Leave the checkouts alone while it runs. When it is interrupted, the next run
finishes what it left. Don't run it on a checkout that another clone, not given
here too, borrows objects from (git clone --shared or --reference).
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
import time
from pathlib import Path

import check_submodule_pointers as pointers

IN_PROGRESS = ("rebase-merge", "rebase-apply", "sequencer", "MERGE_HEAD", "MERGE_AUTOSTASH", "CHERRY_PICK_HEAD",
               "REVERT_HEAD", "BISECT_LOG", "index.lock", "HEAD.lock", "shallow.lock")
NOT_MADE_HERE = re.compile(r"(clone|fetch|checkout|branch: Created from|reset)\b|.*: (Fast-forward|storing head)$",
                           re.IGNORECASE)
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
        self.lends = False
        self.goes = False
        self.size = 0
        self.left = 0
        self.reason = None
        self.work = False
        self.failed = False
        self.keep = []
        self.drop = []
        self.default = None
        self.planned = None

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
        if not self.succeeds("config", "core.worktree"):
            return None
        files = Path(os.path.normpath(self.git_dir / self.git("config", "core.worktree")))
        link = files / ".git"
        if not link.is_file():
            return None
        target = link.read_text().strip().removeprefix("gitdir: ")
        return files if (files / target).resolve() == self.git_dir.resolve() else None

    def borrows(self):
        alternates = self.git_dir / "objects" / "info" / "alternates"
        lines = alternates.read_text().splitlines() if alternates.exists() else []
        return {(self.git_dir / "objects" / line).resolve() for line in lines if line and line[0] != "#"}

    def plan(self):
        self.size = disk_usage(self.git_dir) + (disk_usage(self.files) if self.goes and self.files else 0)
        try:
            self.planned = self.state()
            self.reason = self.only_here()
        except (GitFailed, OSError) as e:
            self.reason = str(e)
        self.work = self.work and not self.reason

    def state(self):
        index = self.git_dir / "index"
        return (self.git("for-each-ref", "--format=%(refname) %(objectname)"), self.git("count-objects", "-v"),
                self.succeeds("rev-parse", "-q", "--verify", "HEAD") and self.git("rev-parse", "HEAD"),
                index.stat().st_mtime_ns if index.exists() else 0,
                [name for name in IN_PROGRESS if (self.git_dir / name).exists()])

    def only_here(self):
        if self.goes:
            for name, git_dir in repositories(self.git_dir / "modules"):
                nested = Repository(git_dir, name)
                nested.goes = True
                nested.plan()
                if nested.reason:
                    return f"in its submodule {name}, {nested.reason}"
        if any((self.git_dir / name).exists() for name in IN_PROGRESS):
            return "a rebase, merge or another git command is in progress"
        if (self.git_dir / "worktrees").is_dir() and any((self.git_dir / "worktrees").iterdir()):
            return "it has worktrees of its own"
        packs = self.git_dir / "objects" / "pack"
        if self.lends or self.borrows() or packs.resolve() != packs:
            return "it shares its objects with another repository"
        refs = dict(line.split(" ") for line in
                    self.git("for-each-ref", "--format=%(refname) %(objectname)").splitlines())
        if "refs/stash" in refs:
            return "it has a stash"
        for ref in refs:
            if not ref.startswith(("refs/heads/", "refs/tags/", REMOTE_REFS)):
                return f"it has {ref}"
        if not self.succeeds("rev-parse", "-q", "--verify", "HEAD^{commit}"):
            return "it has no commit checked out"
        if self.goes and (changed := self.changed()):
            return changed

        head = self.git("rev-parse", "HEAD")
        cloned = self.cloned_branch(refs)
        branches = {ref: sha for ref, sha in refs.items() if ref.startswith("refs/heads/") and ref != cloned}
        self.keep = sorted({head, *branches.values()})
        self.drop = [f"{ref} {sha}" if ref != f"{REMOTE_REFS}HEAD" else ref for ref, sha in refs.items()
                     if ref not in branches]
        if not self.goes and (self.succeeds("config", "remote.origin.promisor") or not self.spare()):
            return None

        self.work = True
        if not self.goes:
            self.left = int(self.git("rev-list", "--disk-usage", "--objects", "--no-walk", *self.keep))
        url = self.git("config", "remote.origin.url")
        served = {}
        for line in self.git("ls-remote", "--symref", url).splitlines():
            value, ref = line.split("\t")
            if value.startswith("ref: "):
                self.default = value.removeprefix("ref: refs/heads/")
            else:
                served[ref] = value
        for ref, sha in refs.items():
            if ref.startswith("refs/tags/") and served.get(ref) != sha:
                return f"{url} lacks its tag {ref.removeprefix('refs/tags/')}"
        tips = set(served.values())
        unreachable, forgotten = self.unreachable()
        return self.unpushed(url, refs, set(branches.values()), tips, head) or forgotten or \
            self.lacking(url, unreachable, tips)

    def spare(self):
        counted = dict(line.split(": ") for line in self.git("count-objects", "-v").splitlines())
        needed = self.git("rev-list", "--objects", "--no-walk", "--indexed-objects", *self.keep).splitlines()
        return int(counted["count"]) + int(counted["in-pack"]) > len(needed)

    def changed(self):
        if any(not hook.name.endswith(".sample") for hook in (self.git_dir / "hooks").glob("*")):
            return "it has hooks of its own"
        if not self.files:
            staged = (self.git_dir / "index").exists() and self.git("diff-index", "--cached", "HEAD")
            return "it has staged changes" if staged else None
        if any(line[0] == "S" or line[0].islower() for line in self.git_in_files("ls-files", "-v")):
            return "it has files marked skip-worktree or assume-unchanged"
        changes = self.git_in_files("status", "--porcelain", "--untracked-files=all", "--ignored",
                                    "--ignore-submodules=none")
        return f"it has changes or files no commit has, such as {changes[0][3:]}" if changes else None

    def git_in_files(self, *args):
        proc = subprocess.run(["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-c",
                               "core.untrackedCache=false", *args],
                              cwd=self.files, capture_output=True, text=True, errors="replace")
        if proc.returncode != 0:
            raise GitFailed(f"git {args[0]} fails in {self.files}")
        return proc.stdout.splitlines()

    def cloned_branch(self, refs):
        if not self.succeeds("symbolic-ref", "-q", f"{REMOTE_REFS}HEAD"):
            return None
        default = self.git("symbolic-ref", f"{REMOTE_REFS}HEAD")
        branch = f"refs/heads/{default.removeprefix(REMOTE_REFS)}"
        checked_out = self.succeeds("symbolic-ref", "-q", "HEAD") and self.git("symbolic-ref", "HEAD") == branch
        return branch if refs.get(branch) == refs.get(default) and not checked_out else None

    def unpushed(self, url, refs, branches, served, head):
        made = set()
        for ref in ("HEAD", *refs):
            if self.succeeds("reflog", "exists", ref):
                for line in self.git("log", "--walk-reflogs", "--format=%H %gs", ref, "--").splitlines():
                    sha, _, message = line.partition(" ")
                    if not NOT_MADE_HERE.match(message):
                        made.add(sha)
        made = (made.intersection(self.git("rev-list", *self.keep).splitlines()) | branches) - served
        found = self.git("cat-file", "--batch-check=%(objectname) %(objecttype)",
                         stdin="".join(f"{sha}\n" for sha in sorted(served))).splitlines()
        known = {line.split()[0] for line in found if line.endswith(" commit")} | ({head} - made)
        for sha in sorted(made):
            if self.git("rev-list", "--count", sha, "--not", *known) != "0":
                return f"no branch, tag or pull request of {url} has its commit {self.describe(sha)}"
        return None

    def unreachable(self):
        commits, others = set(), set()
        for line in self.git("fsck", "--connectivity-only", "--unreachable", "--cache", "--no-progress").splitlines():
            if line.startswith("unreachable "):
                _, kind, sha = line.split(" ")
                (commits if kind == "commit" else others).add(sha)
        if commits:
            listed = "".join(f"{sha}\n" for sha in commits)
            others -= {line.split(" ")[0] for line in
                       self.git("rev-list", "--objects", "--stdin", stdin=listed).splitlines()}
            for line in self.git("rev-list", "--no-walk", "--parents", "--stdin", stdin=listed).splitlines():
                commits.difference_update(line.split(" ")[1:])
        return commits, others and f"it has {len(others)} objects that no commit has, such as {min(others)}"

    def lacking(self, url, unreachable, served):
        commits = {*self.git("rev-list", "--no-walk", "--all", "--reflog", "HEAD").split(), *unreachable} - served
        if not commits:
            return None
        asked = self.git("merge-base", "--independent", *commits).split()
        with tempfile.TemporaryDirectory() as work:
            subprocess.run(["git", "init", "-q", "--bare", work], check=True)
            error = pointers.fetch(work, url, *asked)
        if error is None:
            return None
        sha = next((s for s in asked if s in error), None)
        if pointers.NOT_SERVED not in error or sha is None:
            return f"cannot ask {url}: {error.splitlines()[-1]}"
        return f"{url} lacks its commit {self.describe(sha)}"

    def describe(self, sha):
        commit = self.git("log", "-1", "--format=%h (%s)", sha)
        if self.git("for-each-ref", "--count=1", "--contains", sha) or \
                self.succeeds("merge-base", "--is-ancestor", sha, "HEAD"):
            return commit
        reflogs = self.git("rev-list", "--no-walk", "--reflog", "HEAD").split()
        return f"{commit}, which {'only its reflog' if sha in reflogs else 'nothing here'} points at"

    def act(self):
        since = f"@{int(time.time()) - 1} +0000"
        try:
            if self.state() != self.planned:
                raise GitFailed("it changed while the script looked at it")
            self.remove() if self.goes else self.shrink(since)
        except (GitFailed, OSError) as e:
            self.reason = str(e)
            self.failed = True

    def shrink(self, since):
        self.cut()
        if self.default:
            self.git("config", "--replace-all", "remote.origin.fetch",
                     f"+refs/heads/{self.default}:{REMOTE_REFS}{self.default}", r"^\+?refs/heads/")
        self.git("update-ref", "--stdin", stdin="".join(f"option no-deref\ndelete {ref}\n" for ref in self.drop))
        self.git("reflog", "expire", f"--expire={since}", f"--expire-unreachable={since}", "--all")
        info = self.git_dir / "objects" / "info"
        (info / "commit-graph").unlink(missing_ok=True)
        shutil.rmtree(info / "commit-graphs", ignore_errors=True)
        self.git("-c", "gc.rerereResolved=never", "-c", "gc.rerereUnresolved=never", "gc", "-q", f"--prune={since}")
        self.left = disk_usage(self.git_dir)

    def cut(self):
        shallow, lock = self.git_dir / "shallow", self.git_dir / "shallow.lock"
        ends = set(shallow.read_text().split()) if shallow.exists() else set()
        for line in self.git("rev-list", "--no-walk", "--parents", *self.keep).splitlines():
            sha, *parents = line.split(" ")
            if parents:
                ends.add(sha)
        with open(lock, "x") as f:
            f.writelines(f"{sha}\n" for sha in sorted(ends))
        lock.replace(shallow)

    def remove(self):
        if changed := self.changed():
            raise GitFailed(changed)
        if self.files:
            shutil.rmtree(self.files)
        shutil.rmtree(self.git_dir)


class Checkout:
    def __init__(self, path, admin, found=True):
        self.path = path
        self.admin = admin
        self.found = found
        self.repositories = [Repository(git_dir, name) for name, git_dir in repositories(admin / "modules")]
        known = submodules(path) if found else None
        for repo in self.repositories:
            repo.goes = not found or known is not None and self.dropped(repo, known)

    def dropped(self, repo, known):
        where = os.path.relpath(repo.files, self.path) if repo.files else repo.name
        if known & {repo.name, where} or where.startswith("..") or \
                not repo.files and (self.path / where / ".git").exists():
            return False
        proc = subprocess.run(["git", "--literal-pathspecs", "ls-files", "--", where], cwd=self.path,
                              capture_output=True, text=True)
        return proc.returncode == 0 and not proc.stdout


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
        yield Checkout(common.parent, common)
        for admin in sorted((common / "worktrees").glob("*")):
            link = Path(os.path.normpath(admin / (admin / "gitdir").read_text().strip()))
            if link.exists() or not (admin / "locked").exists():
                yield Checkout(link.parent, admin, link.exists())


def mib(size):
    return f"{size / MIB:7.0f} MiB"


def report(checkout, yes):
    print(checkout.path)
    if not checkout.found:
        size = sum(repo.size for repo in checkout.repositories)
        print(f"{mib(size)}  in a worktree git no longer finds here. If you moved it, run git worktree repair "
              "<where it is>; if you deleted it, git worktree prune")
        for repo in checkout.repositories:
            if repo.reason:
                print(f"             pruning it loses {repo.name}: {repo.reason}")
        return 0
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
    everything = [repo for checkout in found for repo in checkout.repositories]
    lent = set().union(*(repo.borrows() for repo in everything))
    for repo in everything:
        repo.lends = (repo.git_dir / "objects").resolve() in lent
    with concurrent.futures.ThreadPoolExecutor(WORKERS) as pool:
        list(pool.map(Repository.plan, everything))
        if args.yes:
            list(pool.map(Repository.act, (repo for checkout in found if checkout.found
                                           for repo in checkout.repositories if repo.work)))
    total = sum(report(checkout, args.yes) for checkout in found) / (1 << 30)
    print(f"{total:.1f} GiB freed" if args.yes else
          f"about {total:.1f} GiB to free: run it again with --yes" if total else "nothing to free")
    return int(any(repo.failed for repo in everything))


if __name__ == "__main__":
    sys.exit(main())
