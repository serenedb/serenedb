import hashlib
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def source_commit(submodule):
    path = os.path.join(ROOT, submodule)
    if os.path.exists(os.path.join(path, ".git")):
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=path, check=True, capture_output=True,
                              text=True).stdout.strip()
    return subprocess.run(["git", "ls-files", "--stage", submodule], cwd=ROOT, check=True, capture_output=True,
                          text=True).stdout.split()[1]


def source(submodule, patches):
    parts = [source_commit(submodule)]
    for patch in patches:
        with open(os.path.join(ROOT, patch), "rb") as f:
            parts.append(f"{patch} {hashlib.sha256(f.read()).hexdigest()}")
    return " with ".join(parts)


def check(stamp, submodule, regenerate, patches=()):
    generated = "nothing"
    if os.path.exists(stamp):
        with open(stamp) as f:
            generated = f.read().strip()
    current = source(submodule, patches)
    if generated == current:
        return 0
    print(f"{os.path.relpath(stamp, ROOT)} names {generated}, {submodule} is at {current}: rerun {regenerate}",
          file=sys.stderr)
    return 1


def write(stamp, submodule, patches=()):
    with open(stamp, "w") as f:
        f.write(source(submodule, patches) + "\n")
