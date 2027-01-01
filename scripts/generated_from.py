#!/usr/bin/env python3
"""What the committed generated files were made from.

A file that is too expensive for the build to generate lives in a directory
third_party/<name>-cmake. Its generator records there, in stamps/, a hash of
itself, of the scripts it imports, of the other files it reads and of every file
it writes, and the commit of each submodule it reads. check() compares all of
that with the tree, so a generated file edited by hand, a changed generator and
a moved submodule are found without running the generator.

Where people follow a README.md instead of running a generator, this script
records the directory when they are done:

    scripts/generated_from.py third_party/jemalloc-cmake
"""

import argparse
import glob
import hashlib
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STAMPS = "stamps"
WRITTEN_BY_HAND = ("CMakeLists.txt", "README.md")


def from_root(path):
    return os.path.join(ROOT, path)


def path_from_root(path):
    return os.path.relpath(os.path.abspath(path), ROOT).replace(os.sep, "/")


def submodule_commit(path):
    if os.path.exists(os.path.join(from_root(path), ".git")):
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=from_root(path), check=True, capture_output=True,
                              text=True).stdout.strip()
    return subprocess.run(["git", "ls-files", "--stage", path], cwd=ROOT, check=True, capture_output=True,
                          text=True).stdout.split()[1]


def content_id(path):
    if os.path.isdir(from_root(path)):
        return submodule_commit(path)
    if not os.path.exists(from_root(path)):
        return None
    with open(from_root(path), "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def generated_files(directory):
    return [path_from_root(os.path.join(parent, name))
            for parent, _, names in os.walk(from_root(directory)) if os.path.basename(parent) != STAMPS
            for name in names if name not in WRITTEN_BY_HAND]


def imported_scripts():
    files = (getattr(module, "__file__", None) for module in list(sys.modules.values()))
    paths = (path_from_root(path) for path in files if path)
    return [path for path in paths if path.startswith("scripts/") and path != path_from_root(__file__)]


class Stamp:
    def __init__(self, directory, generator, sources=(), outputs=None):
        name = os.path.splitext(os.path.basename(generator))[0]
        self.path = os.path.join(from_root(directory), STAMPS, name + ".sha256")
        self.directory = directory
        self.generator = path_from_root(generator)
        self.sources = sources
        self.outputs = outputs

    def write(self):
        outputs = generated_files(self.directory) if self.outputs is None else self.outputs
        paths = {path_from_root(from_root(path)) for path in (*imported_scripts(), *self.sources, *outputs)}
        paths.discard(self.generator)
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with open(self.path, "w", encoding="utf-8") as f:
            f.writelines(f"{content_id(path)}  {path}\n" for path in (self.generator, *sorted(paths)))


def check():
    problems = []
    recorded = set()
    for stamp in sorted(glob.glob(from_root(f"third_party/*-cmake/{STAMPS}/*"))):
        with open(stamp, encoding="utf-8") as f:
            entries = [line.split("  ", 1) for line in f.read().splitlines()]
        generator = entries[0][1]
        recorded.update(path for _, path in entries)
        problems += [f"{path} is not what {path_from_root(stamp)} records: run {generator} again"
                     if generator.endswith(".py") else
                     f"{path} is not what {path_from_root(stamp)} records: follow {generator} again"
                     for known, path in entries if content_id(path) != known]
    for directory in sorted(glob.glob(from_root("third_party/*-cmake"))):
        problems += [f"{path} is in no record of {path_from_root(directory)}/{STAMPS}: its generator has to write one "
                     "with scripts/generated_from.py"
                     for path in sorted(generated_files(directory)) if path not in recorded]
    return problems


def main():
    parser = argparse.ArgumentParser(description="Records a directory whose README.md says how to generate it")
    parser.add_argument("directory", help="third_party/<name>-cmake, generated from the submodule third_party/<name>")
    directory = path_from_root(parser.parse_args().directory)
    Stamp(directory, from_root(f"{directory}/README.md"), sources=[directory.removesuffix("-cmake")]).write()


if __name__ == "__main__":
    main()
