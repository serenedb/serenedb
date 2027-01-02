#!/usr/bin/env python3
import argparse
import json
import os
import re
import shlex
import subprocess
import sys
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from testlib import gitlinks

ROOT = Path(__file__).resolve().parents[2]
PARTS = ("server", "iresearch")
FINDING = re.compile(r"^(\S+:\d+:\d+: )(?:fatal )?error: (.+)$", re.MULTILINE)
EDITOR_ONLY = "-readability-identifier-naming,-bugprone-use-after-move"
MINUTES_PER_FILE = 10


def changed_lines(base):
    merge_base = gitlinks.git(ROOT, "merge-base", base, "HEAD", check=True).stdout.strip()
    diff = gitlinks.git(ROOT, "diff", "-U0", "-M", "--no-color", "--no-ext-diff", "--dst-prefix=b/", merge_base, "--",
                        *(f"{part}/*.{kind}pp" for part in PARTS for kind in "ch"), check=True).stdout
    lines = defaultdict(list)
    for path, start, count in gitlinks.hunks(diff.splitlines()):
        if count:
            lines[path].append([start, start + count - 1])
    return lines


def generate(build):
    if not (build / "build.ninja").exists():
        subprocess.run(["cmake", "--preset", "clangd", "-B", build, "-DCMAKE_DISABLE_PRECOMPILE_HEADERS=ON"], cwd=ROOT,
                       check=True)
    subprocess.run(["ninja", "-C", build, "--quiet", "cmake_object_order_depends_target_serenedb"], check=True)


def compile_flags(build, paths):
    own = {}
    usual = {part: Counter() for part in PARTS}
    for unit in json.loads((build / "compile_commands.json").read_text()):
        path = os.path.relpath(unit["file"], ROOT)
        part = path.partition("/")[0]
        if part in usual:
            own[path] = unit["command"].partition(" -o ")[0]
            usual[part][own[path]] += 1
    return {path: shlex.split(own.get(path) or usual[path.partition("/")[0]].most_common(1)[0][0])[1:] for path in paths}


def main():
    parser = argparse.ArgumentParser(description="Run the checks of .clang-tidy on the C++ lines of server/ and "
                                                 "iresearch/ that a branch changes.")
    parser.add_argument("--base", default="origin/main", help="the branch the change goes into")
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build_tidy",
                        help="a build without precompiled headers; one that does not exist is configured and only its "
                             "generated files are made")
    parser.add_argument("--jobs", type=int, default=os.cpu_count())
    parser.add_argument("--findings", type=Path, help="also write the first 100 findings here, one a line")
    args = parser.parse_args()
    build = args.build_dir.resolve()
    lines = changed_lines(args.base)
    flags = {}
    if lines:
        generate(build)
        flags = compile_flags(build, lines)

    def check(path):
        command = ["clang-tidy", "-quiet", f"-checks={EDITOR_ONLY}",
                   f"-line-filter={json.dumps([{'name': path, 'lines': lines[path]}])}", ROOT / path, "--",
                   *flags[path], "-w"]
        try:
            result = subprocess.run(command, cwd=build, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                    timeout=MINUTES_PER_FILE * 60)
        except subprocess.TimeoutExpired:
            return "", [f"{path}: clang-tidy was stopped after {MINUTES_PER_FILE} minutes"]
        output = result.stdout.replace(f"{ROOT}/", "").replace(",-warnings-as-errors]", "]")
        found = [where + what for where, what in FINDING.findall(output)]
        if result.returncode and not found:
            found = [f"{path}: clang-tidy exited with {result.returncode}"]
        return output, found

    findings = []
    with ThreadPoolExecutor(args.jobs) as pool:
        for output, found in pool.map(check, lines):
            print(output, end="", flush=True)
            findings += found
    print(f"{len(lines)} changed files checked, findings: {len(findings)}")
    if args.findings:
        args.findings.write_text("".join(f"{finding[:300]}\n" for finding in findings[:100]))
    return int(bool(findings))


if __name__ == "__main__":
    sys.exit(main())
