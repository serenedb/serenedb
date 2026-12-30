#!/usr/bin/env python3
import argparse
import json
import os
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from testlib import gitlinks

ROOT = Path(__file__).resolve().parents[2]
CHECKS = "-*,performance-inefficient-vector-operation,performance-use-std-move"


def translation_units(build, diff):
    changed = defaultdict(list)
    for path, start, count in gitlinks.hunks(diff):
        if count and path.startswith(("server/", "iresearch/")) and path.endswith((".cpp", ".hpp")):
            changed[path].append([start, start + count - 1])
    units = defaultdict(list)
    if not changed:
        return units

    commands = json.loads((build / "compile_commands.json").read_text())
    sources = {}
    for entry in commands:
        if entry["file"].endswith(".cpp"):
            directory = Path(entry["directory"])
            target = os.path.relpath(directory / entry["output"], build)
            sources[target] = os.path.abspath(directory / entry["file"])
    direct = set(sources.values())
    for path in list(changed):
        source = str(ROOT / path)
        if source in direct:
            units[source].append({"name": path, "lines": changed.pop(path)})
    if not changed:
        return units

    pending = {f"    {p}\n": path for path in changed for p in (ROOT / path, os.path.relpath(ROOT / path, build))}
    with subprocess.Popen(["ninja", "-t", "deps"], cwd=build, stdout=subprocess.PIPE, text=True) as ninja:
        source = None
        for line in ninja.stdout:
            if not line.startswith(" "):
                source = sources.get(line.partition(":")[0]) if line.endswith(" (VALID)\n") else None
            elif source and (path := pending.get(line)) and path in changed:
                units[source].append({"name": path, "lines": changed.pop(path)})
    if ninja.returncode:
        raise SystemExit(f"ninja -t deps failed in {build}")
    if changed:
        print("No translation unit in this build for", *changed)
    return units


def main():
    parser = argparse.ArgumentParser(description="Check changed C++ lines from a zero-context git diff on stdin.")
    parser.add_argument("build_dir", type=Path)
    build = parser.parse_args().build_dir.resolve()
    units = translation_units(build, sys.stdin)
    if not units:
        return 0
    print("Running clang-tidy on", *units, sep="\n", flush=True)

    def check(item):
        source, lines = item
        return subprocess.run(["clang-tidy", "-quiet", f"-p={build}", f"-checks={CHECKS}", "-header-filter=.*",
                               f"-line-filter={json.dumps(lines)}", source], stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True)

    with ThreadPoolExecutor() as pool:
        failed = False
        for result in pool.map(check, units.items()):
            print(result.stdout, end="")
            if result.returncode:
                print(f"clang-tidy exited with {result.returncode} for {result.args[-1]}")
                failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
