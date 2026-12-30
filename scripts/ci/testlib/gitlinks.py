import re
import subprocess
import sys

HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


def hunks(diff):
    path = None
    for line in diff:
        if line.startswith("diff --git "):
            path = None
        elif path is None and line.startswith("+++ b/"):
            path = line[6:].rstrip("\t\n")
        elif path and (match := HUNK.match(line)):
            yield path, int(match[1]), int(match[2] or 1)


def git(repo, *args, check=False):
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True,
                          errors="surrogateescape", check=check)


def changed(root, merge_base):
    raw = git(root, "diff", "--raw", "--no-abbrev", "--no-renames", merge_base, "HEAD", "--",
              "third_party", check=True).stdout
    found = []
    for line in raw.splitlines():
        meta, _, path = line.partition("\t")
        fields = meta.split()
        if len(fields) >= 4 and fields[0] == ":160000" and fields[1] == "160000":
            found.append((path, fields[2], fields[3]))
    return found


def check_out(root, merge_base):
    paths = [path for path, _, _ in changed(root, merge_base)]
    if not paths:
        return
    res = git(root, "submodule", "update", "--init", "--force", "--depth=1", "--", *paths)
    if res.returncode:
        print(f"cannot check out {' '.join(paths)}: {res.stderr.strip()}", file=sys.stderr)


def diff(root, path, old, new, *args):
    sub = root / path
    if not (sub / ".git").exists():
        print(f"cannot diff {path}: it is not checked out", file=sys.stderr)
        return None
    for sha in (old, new):
        if git(sub, "cat-file", "-e", f"{sha}^{{commit}}").returncode:
            git(sub, "fetch", "-q", "--no-tags", "--depth=1", "origin", sha)
    res = git(sub, "diff", *args, old, new)
    if res.returncode:
        print(f"cannot diff {path} {old[:12]}..{new[:12]}: {res.stderr.strip()}", file=sys.stderr)
        return None
    return res.stdout
