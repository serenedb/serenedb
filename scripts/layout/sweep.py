#!/usr/bin/env python3
"""The layout sweep: moves every file of iresearch/, server/ and their gtests to its place in moves.txt.

    scripts/layout/sweep.py check          every file has one place, no two files the same one, and every
                                           directory is explained in readme/
    scripts/layout/sweep.py tree [DIR]     the directories after the move, and where their files come from
    scripts/layout/sweep.py where PATH...  the new path of a file, or of every file under a directory
    scripts/layout/sweep.py apart          sources without a header beside them that include one of the same name
    scripts/layout/sweep.py upward         the includes that point from iresearch/ to server/ after the move
    scripts/layout/sweep.py move           moves every file, for a commit of its own
    scripts/layout/sweep.py rewrite REV    after that commit, points every include at the new places and adds
                                           the READMEs; REV is the commit before it

moves.txt holds one rule per line: a pattern and a target. The last rule that matches a file decides.
A pattern sees C++ files without their extension. `*` matches inside a path component, `**` across them,
`{a,b}` one of the names; the `*` and `**` of the target take what the pattern's matched, in order, and `@2`
takes the second one. A target that ends with `/` keeps the file's name. Headers become .hpp, and the name of
a test ends with _test. What stands before a pattern says that its files leave the tree:

    !  nothing needs them, and the target is the reason
    =  the target has what they passed on, or takes their list
    ~  the build generates them, at the target
"""

import argparse
import collections
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MAP = Path(__file__).with_name("moves.txt")
README = Path(__file__).with_name("readme")
POSTGRES = "third_party/postgres-cmake/"
ROOTS = ("iresearch/", "server/", "tests/iresearch/", "tests/server/", POSTGRES)
CPP = re.compile(r"\.(?:gen\.inc|h|hpp|tpp|cpp|c|inc)$")
INCLUDE = re.compile(r'^(\s*#\s*include\s*)(?:"([^"\n]+)"|<([^>\n]+)>)', re.M)
SEARCH = ("", "server/", "tests/", "tests/iresearch/", "tests/server/", POSTGRES, POSTGRES + "server/")
GENERATED = re.compile(r"^third_party/\w+-cmake/")
SQL_NAMES = re.compile(r"^server/(?:function/(?:aggregate|scalar|table)|catalog/(?:information_schema|pg_catalog|sdb))/")


class Rule:
    def __init__(self, line, number):
        self.number = number
        self.kind = line[0] if line[0] in "!=~" else ""
        self.pattern, _, target = line.lstrip("!=~ ").partition(" ")
        self.target = target.strip()
        self.used = 0
        if not self.target:
            sys.exit(f"moves.txt:{number}: a rule needs a pattern and a target")
        tokens = re.split(r"(\*\*|\*|\{[^}]*\})", self.pattern)
        self.regex = re.compile("".join(map(self.token, tokens)) + r"\Z")

    @staticmethod
    def token(text):
        if text == "**":
            return "(.*)"
        if text == "*":
            return "([^/]*)"
        if text.startswith("{"):
            names = (re.escape(name).replace(r"\*", "[^/]*") for name in text[1:-1].split(","))
            return f"({'|'.join(names)})"
        return re.escape(text)

    def apply(self, path):
        match = self.regex.match(path)
        if not match:
            return None
        if self.target.endswith("/"):
            return self.target + path.rsplit("/", 1)[-1]
        captures = iter(match.groups())
        return re.sub(r"\*\*|\*|@(\d)", lambda m: match.group(int(m[1])) if m[1] else next(captures), self.target)


class Plan:
    def __init__(self, revision="HEAD", moved=False):
        self.moved = moved
        lines = enumerate(MAP.read_text().splitlines(), 1)
        self.rules = [Rule(line.strip(), n) for n, line in lines if line.strip() and not line.startswith("#")]
        self.moves = {}
        self.decided = {}
        self.dropped = set()
        self.gone = set()
        self.merged = set()
        self.unplaced = []
        self.users = []
        for path in git("ls-tree", "-r", "-z", "--name-only", revision).split("\0"):
            if path.endswith("CMakeLists.txt"):
                continue
            if path.startswith(ROOTS):
                self.place(path)
            elif CPP.search(path):
                self.users.append(path)

    def place(self, path):
        extension = CPP.search(path)
        stem = path[: extension.start()] if extension else path
        for rule in reversed(self.rules):
            target = rule.apply(stem)
            if target is not None:
                break
        else:
            self.unplaced.append(path)
            return
        rule.used += 1
        self.decided[path] = rule.pattern
        if rule.kind == "!":
            self.dropped.add(path)
            return
        if rule.kind:
            self.gone.add(path)
        if rule.kind == "=":
            self.merged.add(path)
        if path.startswith("tests/"):
            target = re.sub(r"_tests$", "_test", target)
        suffix = extension.group() if extension else ""
        self.moves[path] = target + (".hpp" if suffix == ".h" else suffix)

    def sources(self):
        yield from (path for path in self.moves if CPP.search(path) and path not in self.gone)

    def targets(self):
        yield from (target for path, target in self.moves.items() if path not in self.gone)

    def file(self, path):
        return ROOT / (self.moves.get(path, path) if self.moved else path)

    def resolve(self, source, name):
        for prefix in SEARCH:
            if prefix + name in self.moves or prefix + name in self.dropped:
                return prefix + name
        beside = os.path.normpath(os.path.join(os.path.dirname(source), name))
        return beside if beside in self.moves or beside in self.dropped else None

    def includes(self):
        for source in self.sources():
            for match in INCLUDE.finditer(read(self.file(source))):
                header = self.resolve(source, match[2] or match[3])
                if header:
                    yield source, header

    def problems(self):
        yield from (f"no rule: {path}" for path in self.unplaced)
        owners = collections.defaultdict(list)
        stems = collections.defaultdict(set)
        for path, target in self.moves.items():
            if path not in self.gone:
                owners[target].append(path)
                if CPP.search(path):
                    stems[CPP.sub("", path)].add(CPP.sub("", target))
        for target, paths in sorted(owners.items()):
            if len(paths) > 1:
                yield f"two files for {target}: {', '.join(paths)}"
            if re.search(r"duck(?!lake)", target) and not target.startswith("resources/licenses/"):
                yield f"named after DuckDB: {target}"
            if target in self.moves and self.moves[target] != target and re.search(r"[*{]", self.decided[paths[0]]):
                yield f"git loses the history of {target}: {paths[0]} takes its path, and no rule names that file"
            if "*" in self.decided[paths[0]].rsplit("/", 1)[-1] and self.repeats(target):
                yield f"repeats its directory, and no rule names that file: {target} <- {paths[0]}"
        yield from (f"split up: {s} -> {', '.join(sorted(t))}" for s, t in sorted(stems.items()) if len(t) > 1)
        known = {CPP.sub("", target) for target in owners}
        lost = (path for path in sorted(self.merged) if CPP.sub("", self.moves[path]) not in known)
        yield from (f"nothing to merge into: {path} -> {self.moves[path]}" for path in lost)
        built = sorted(self.moves[path] for path in self.gone - self.merged if self.moves[path] in owners)
        yield from (f"generated over a file: {target}" for target in built)
        yield from (f"moves.txt:{r.number}: decides nothing: {r.pattern}" for r in self.rules if not r.used)
        for source, header in self.includes():
            if header in self.dropped:
                yield f"dropped but included: {header} <- {source}"
        yield from self.unexplained()

    @staticmethod
    def repeats(target):
        root, *directories, name = target.split("/")
        if root not in ("iresearch", "server") or SQL_NAMES.match(target):
            return False
        return any(name.startswith((f"{d}_", f"{d.removesuffix('s')}_")) for d in directories)

    def directories(self):
        found = set()
        for target in self.targets():
            parts = target.split("/")[:-1]
            if parts and parts[0] in ("iresearch", "server"):
                found.update("/".join(parts[:end]) for end in range(1, len(parts) + 1))
        return sorted(found)

    def unexplained(self):
        directories = self.directories()
        for directory in directories:
            if directory.count("/") > 1:
                continue
            file = README / f"{directory}.md"
            if not file.exists():
                yield f"no README: {directory}"
                continue
            text = file.read_text()
            for below in directories:
                name = below.removeprefix(directory + "/")
                if name == below or ("/" not in directory and "/" in name):
                    continue
                parts = name.split("/")
                if not any(f"`{'/'.join(parts[start:])}`" in text for start in range(len(parts))):
                    yield f"not explained in the README of {directory}: {name}"
        for file in sorted(README.rglob("*.md")):
            name = str(file.relative_to(README).with_suffix(""))
            if name not in directories:
                yield f"README of a directory that doesn't exist: {name}"

    def apart(self):
        headers = {CPP.sub("", target) for target in self.targets() if target.endswith((".hpp", ".tpp"))}
        for source, header in self.includes():
            target, stem = self.moves[source], CPP.sub("", self.moves.get(header, ""))
            alone = target.endswith(".cpp") and CPP.sub("", target) not in headers
            if alone and os.path.basename(CPP.sub("", target)) == os.path.basename(stem):
                yield f"{target}  {self.moves[header]}"

    def upward(self):
        found = collections.defaultdict(set)
        for source, header in self.includes():
            if self.moves[source].startswith("iresearch/") and self.moves.get(header, "").startswith("server/"):
                found[self.moves[header]].add(self.moves[source])
        return found

    def tree(self, wanted):
        origins = collections.defaultdict(collections.Counter)
        for path, target in self.moves.items():
            if target.startswith(wanted) and path not in self.gone:
                origins[os.path.dirname(target)][os.path.dirname(path)] += 1
        for directory, origin in sorted(origins.items()):
            sources = ", ".join(f"{d} {n}" for d, n in origin.most_common(4))
            print(f"{origin.total():5d}  {directory}  <-  {sources}")

    def move(self):
        lists = [(self.moves[path], json.loads(read(ROOT / path))) for path in self.merged if path.endswith(".json")]
        moving = [(s, t) for s, t in self.moves.items() if s != t and s not in self.gone]
        with tempfile.TemporaryDirectory(dir=ROOT, prefix=".layout-") as aside:
            for number, (source, _) in enumerate(moving):
                os.rename(ROOT / source, Path(aside) / str(number))
            for path in self.dropped | self.gone:
                os.remove(ROOT / path)
            for number, (_, target) in enumerate(moving):
                (ROOT / target).parent.mkdir(parents=True, exist_ok=True)
                os.rename(Path(aside) / str(number), ROOT / target)
        for target, entries in lists:
            entries += json.loads(read(ROOT / target))
            entries.sort(key=lambda entry: entry["name"])
            write(ROOT / target, json.dumps(entries, indent=4, ensure_ascii=False) + "\n")
        git("add", "-A", "--", *{path.split("/")[0] for pair in moving for path in pair})

    def rewrite(self):
        for source in (*self.sources(), *self.users):
            path = self.file(source)
            text = read(path)
            changed = INCLUDE.sub(lambda match, s=source: self.include(s, match), text)
            if changed != text:
                write(path, changed)
        for file in README.rglob("*.md"):
            target = ROOT / file.relative_to(README).with_suffix("") / "README.md"
            before = read(target).rstrip("\n") + "\n\n" if target.exists() else ""
            write(target, before + read(file))

    def include(self, source, match):
        header = self.resolve(source, match[2] or match[3])
        return f'{match[1]}"{GENERATED.sub("", self.moves[header])}"' if header in self.moves else match[0]


def read(path):
    with open(path, errors="surrogateescape", newline="") as file:
        return file.read()


def write(path, text):
    with open(path, "w", errors="surrogateescape", newline="") as file:
        file.write(text)


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout


def main():
    commands = ("check", "tree", "where", "apart", "upward", "move", "rewrite")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=commands)
    parser.add_argument("arguments", nargs="*")
    args = parser.parse_args()
    if args.command == "rewrite":
        if len(args.arguments) != 1:
            parser.error("rewrite needs the commit before the move")
        Plan(args.arguments[0], moved=True).rewrite()
        return
    plan = Plan()
    if args.command == "tree":
        plan.tree(tuple(args.arguments) or "")
    elif args.command == "where":
        for path, target in plan.moves.items():
            if any(path == p or path.startswith(p.rstrip("/") + "/") for p in args.arguments):
                print(f"{path} -> {target}{' (leaves the tree)' if path in plan.gone else ''}")
    elif args.command == "apart":
        print(*plan.apart(), sep="\n")
    elif args.command == "upward":
        found = plan.upward()
        for header in sorted(found, key=lambda h: (-len(found[h]), h)):
            print(f"{len(found[header]):4d}  {header}  <-  {', '.join(sorted(found[header])[:4])}")
        print(f"{sum(map(len, found.values()))} includes of {len(found)} server headers")
    else:
        problems = list(plan.problems())
        print(*problems, f"{len(plan.moves)} files, {len(plan.rules)} rules, {len(problems)} problems", sep="\n")
        if problems:
            sys.exit(1)
        if args.command == "move":
            plan.move()


if __name__ == "__main__":
    main()
