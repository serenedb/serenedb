#!/usr/bin/env python3
"""The READMEs of iresearch/, server/ and of the directories right under them explain every directory below, and none that is gone."""
import re
import subprocess
import sys
from pathlib import Path

ROOTS = ("iresearch", "server")
ROW = re.compile(r"^\| (`.*?`) \|", re.M)
NAME = re.compile(r"`([^`]+)`")
CODE = re.compile(r"^```.*?^```", re.M | re.S)


def directories(files):
    return {str(parent) for file in files for parent in Path(file).parents if parent != Path(".")}


def problems(root, files):
    found = directories(files)
    for directory in sorted(d for d in found if d.count("/") < 2):
        readme = Path(root, directory, "README.md")
        if not readme.is_file():
            yield f"{directory} has no README.md that says what belongs there"
            continue
        text = CODE.sub("", readme.read_text())
        below = {d.removeprefix(f"{directory}/") for d in found if d.startswith(f"{directory}/")}
        if directory in ROOTS:
            below = {name for name in below if "/" not in name}
        said = set(NAME.findall(text))
        for name in sorted(below):
            parts = name.split("/")
            if not any("/".join(parts[start:]) in said for start in range(len(parts))):
                yield f"{directory}/README.md doesn't say what is in {name}"
        for row in ROW.findall(text):
            for name in NAME.findall(row):
                if not any(d == name or d.endswith(f"/{name}") for d in below):
                    yield f"{directory}/README.md explains {name}, which doesn't exist"


def main():
    listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *ROOTS], check=True,
                            capture_output=True, text=True).stdout.split("\0")
    found = list(problems(".", [file for file in listed if file and Path(file).exists()]))
    print(*found, sep="\n", end="\n" if found else "")
    return bool(found)


if __name__ == "__main__":
    sys.exit(main())
