#!/usr/bin/env python3
import argparse
import functools
import os
import re
import subprocess
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CALL = re.compile(r"\bsdb_precompile_headers\(\s*(\S+)\s+(PRIVATE|REUSE_FROM)\s+([^)]*)\)")
OBJECT = re.compile(r"(?:(.*)/)?CMakeFiles/([^/]+)\.dir/.*: #deps \d+, .*\(VALID\)$")
OURS = re.compile(r"(server|iresearch|tests)/.*\.hpp$")
INCLUDE = re.compile(r'^\s*#\s*include\s*[<"]([^>"]+)[>"]', re.MULTILINE)
COMMON = 0.20
RARE = 0.10
STEP = 0.01
WORTH = 0.05


@functools.cache
def included(path):
    return INCLUDE.findall(path.read_text(errors="replace")) if path.is_file() else []


class Part:
    def __init__(self, root, path, listed):
        self.root = root
        self.path = path
        self.listed = listed
        self.files = 0
        self.users = Counter()
        self.brought = {}

    def add(self, headers):
        self.files += 1
        self.users.update(headers)

    def share(self, header):
        return self.users[header] / self.files

    def brings(self, header):
        if header not in self.brought:
            found = set()
            queue = [header]
            while queue:
                current = queue.pop()
                if current in self.users and current not in found:
                    found.add(current)
                    queue += included(self.root / current)
            self.brought[header] = found
        return self.brought[header]

    def covered(self, headers):
        return sum(self.users[h] for h in headers) / max(self.users.total(), 1)

    def covers(self, listed):
        return self.covered(set().union(*map(self.brings, listed)))


def read_includes(build, root):
    targets = defaultdict(list)
    ours = {}
    headers = None
    with subprocess.Popen(["ninja", "-t", "deps"], cwd=build, stdout=subprocess.PIPE, text=True) as ninja:
        for line in ninja.stdout:
            if line.startswith(" "):
                if headers is None:
                    continue
                if line not in ours:
                    path = os.path.relpath(os.path.join(build, line.strip()), root)
                    ours[line] = path if OURS.match(path) else None
                if ours[line]:
                    headers.add(ours[line])
                continue
            headers = None
            if found := OBJECT.match(line.rstrip()):
                if "/cmake_pch.hxx" in line:
                    raise SystemExit(f"{build} has precompiled headers, so every file there seems to include all of "
                                     "them: take a build without, such as one with -DSDB_COVERAGE=On")
                headers = set()
                targets[found[1] or ".", found[2]].append(headers)
    if ninja.returncode:
        raise SystemExit(f"ninja -t deps failed in {build}")
    return targets


def read_parts(targets, root):
    parts = {}
    lists = {}
    for directory in sorted({directory for directory, _ in targets}):
        cmake = root / directory / "CMakeLists.txt"
        if not cmake.is_file():
            continue
        for target, kind, rest in CALL.findall(cmake.read_text()):
            lists[target] = rest.strip() if kind == "REUSE_FROM" else target
            if kind == "PRIVATE":
                parts[target] = Part(root, str(cmake.relative_to(root)), re.findall(r"<([^>]+)>", rest))
    for (_, target), files in targets.items():
        if part := parts.get(lists.get(target)):
            for headers in files:
                part.add(headers)
    parts = [part for part in parts.values() if part.files]
    if not parts:
        raise SystemExit("no file of this build uses a list of sdb_precompile_headers")
    return parts


def improve(part):
    listed = [h for h in part.listed if part.share(h) >= RARE]
    held = set().union(*map(part.brings, listed))
    common = [h for h in part.users if part.share(h) >= COMMON]
    while common:
        gain, header = max((part.covered(part.brings(h) - held), h) for h in common)
        if gain < STEP:
            break
        listed = [h for h in listed if h not in part.brings(header)] + [header]
        held |= part.brings(header)
    return listed


def advice(part):
    lines = []
    rare = [h for h in part.listed if part.share(h) < RARE]
    better = improve(part)
    now, then = part.covers(part.listed), part.covers(better)
    if then - now >= WORTH:
        added = [h for h in better if h not in part.listed]
        removed = [h for h in part.listed if h not in better and h not in rare]
        change = f"add {', '.join(added)}" + (f" and remove {', '.join(removed)}" if removed else "")
        lines.append(f"{part.path}: {change}: the list would cover {then:.0%} of what its files include "
                     f"instead of {now:.0%}")
    lines += [f"{part.path}: remove {h}: only {part.share(h):.0%} of its files include it" for h in rare]
    return lines


def main():
    ap = argparse.ArgumentParser(description="Compare the lists of precompiled headers with what the files of a "
                                             "finished build include, and say what to add and remove.")
    ap.add_argument("build_dir", help="a build without precompiled headers, such as one with -DSDB_COVERAGE=On")
    ap.add_argument("--warnings", help="also write a line here for every change a list needs")
    args = ap.parse_args()
    warnings = []
    for part in read_parts(read_includes(Path(args.build_dir).resolve(), ROOT), ROOT):
        print(f"{part.path}: {part.files:,} files, the list covers {part.covers(part.listed):.0%} of what they include")
        for header in part.listed:
            print(f"  {part.share(header):4.0%} of them include {header}")
        warnings += advice(part)
    print("\n".join(["", *warnings] if warnings else ["", "no list needs a change"]))
    if args.warnings:
        Path(args.warnings).write_text("".join(f"⚠ {w}\n" for w in warnings))


if __name__ == "__main__":
    main()
