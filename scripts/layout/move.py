#!/usr/bin/env python3
"""Moves files, points everything at their new places, and brings branches over such moves.

    scripts/layout/move.py check MAP...    says what is wrong with a map
    scripts/layout/move.py tree MAP...     the directories after the move, and where their files come from
    scripts/layout/move.py apply MAP...    moves the files and points every include, CMake list and other mention of
                                           them at their new places, all for one commit
    scripts/layout/move.py where PATH...   where a file from before a move is now, or every file of a directory
    scripts/layout/move.py merge [MAIN]    brings a branch over the moves main has made since

To move files, write a map into scripts/layout/moves/, run apply, and commit its result alone. Changes by hand go into
the next commit of the same PR, which can be squashed.

To bring a branch over, commit everything and run on the branch:

    git fetch origin
    git show origin/main:scripts/layout/move.py | python3 - merge

It moves the branch's changes along with each move, so only changes to the same code conflict. Merge main afterwards, as
always.

A map holds one rule per line: a pattern and a target. The last rule that matches a file decides, and a file that no rule
matches stays. A pattern sees C++ files without their extension, unless it names one. `*` matches inside a path component,
`**` across them, `{a,b}` one of the names; the `*` and `**` of the target take what the pattern's matched, in order, and
`@2` takes the second one. A target that ends with `/` keeps the file's name. Headers become .hpp, and the name of a test
ends with _test. Several maps of one commit work one after another, in the order of their names. What stands before a
pattern says that its files don't just move:

    !  they go, and the target is the reason
    =  the target has what they passed on, or takes their list
    ~  the build generates them, at the target; those it already generates have a rule too, for their includes
    +  they only include others, and who included them includes those
    ?  each of them needs a rule of its own, further down, and the target is the reason
"""

import argparse
import collections
import functools
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(subprocess.run(["git", "rev-parse", "--show-toplevel"], check=True, capture_output=True, text=True).stdout.strip())
MAPS = "scripts/layout/moves/"
POSTGRES = "third_party/postgres-cmake/"
CPP = re.compile(r"\.(?:gen\.inc|h|hpp|tpp|cpp|c|inc)$")
GRAMMAR = re.compile(r"\.(?:l|y)$")
LIST = re.compile(r"(?:^|/)CMakeLists\.txt$")
INCLUDE = re.compile(r'^(\s*#\s*include\s*)(?:"([^"\n]+)"|<([^>\n]+)>)', re.M)
LISTED = re.compile(r"(?<![\w./$<>{}-])[\w./-]+\.(?:cpp|c)(?![\w./-])")
PIECES = re.compile(r"""(["'])[\w.*-]+\1(?:\s*[,/]\s*(["'])[\w.*-]+\2)+""")
HOLDS = re.compile(r"sources$|^add_(?:library|executable)")
COMMAND = re.compile(r"^([ \t]*)(\w+)\s*\(((?:[^()]|\([^()]*\))*)\)[ \t]*\n", re.M)
HISTORY = ("scripts/layout/", "scripts/move_duckdb.py", "scripts/merge_reformat.py", "scripts/ci/tests/test_merge_reformat.py")
SEARCH = ("", "server/", "tests/", "tests/iresearch/", "tests/server/", POSTGRES, POSTGRES + "server/")
GENERATED = re.compile(r"^third_party/\w+-cmake/")
SQL_NAMES = re.compile(r"^server/(?:function/(?:aggregate|scalar|table)|catalog/(?:information_schema|pg_catalog|sdb))/")


class Rule:
    def __init__(self, line, place):
        self.place = place
        self.kind = line[0] if line[0] in "!=~+?" else ""
        self.pattern, _, target = line.lstrip("!=~+? ").partition(" ")
        self.target = target.strip()
        self.used = 0
        if not self.target:
            sys.exit(f"{place}: a rule needs a pattern and a target")
        tokens = re.split(r"(\*\*|\*|\{[^}]*\})", self.pattern)
        self.start = tokens[0]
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
        match = path.startswith(self.start) and self.regex.match(path)
        if not match:
            return None
        if self.target.endswith("/"):
            return self.target + path.rsplit("/", 1)[-1]
        captures = iter(match.groups())
        return re.sub(r"\*\*|\*|@(\d)", lambda m: match.group(int(m[1])) if m[1] else next(captures), self.target)


class Plan:
    """What some maps, by name, do to the files of a revision."""

    def __init__(self, maps, revision="HEAD"):
        self.revision = revision
        self.maps = [[Rule(line.strip(), f"{os.path.basename(name)}:{n}") for n, line in enumerate(maps[name].splitlines(), 1)
                      if line.strip() and not line.startswith("#")] for name in sorted(maps)]
        self.blobs = {}
        self.moves = {}
        self.decided = {}
        self.dropped = set()
        self.gone = set()
        self.merged = set()
        self.spread = set()
        self.unplaced = []
        for entry in git("ls-tree", "-r", "-z", revision).split("\0")[:-1]:
            info, path = entry.split("\t", 1)
            mode, _, blob = info.split()
            if mode.startswith("100") and not path.startswith(HISTORY):
                self.blobs[path] = blob
                self.place(path)
        self.kept = {path: self.moves.get(path, path) for path in self.blobs if path not in self.gone | self.dropped}
        self.directories = self.moved_directories()
        roots = {path.split("/", 1)[0] for path in (*self.moves, *self.dropped, *(r.start for rules in self.maps for r in rules if r.kind == "~")) if "/" in path}
        mention = rf"(?<![\w./-])(?:{'|'.join(map(re.escape, sorted(roots)))})/[\w./-]*\w" if roots else r"(?!)"
        self.mention = re.compile(mention)
        self.include_or_mention = re.compile(f"{INCLUDE.pattern}|{mention}", re.M)

    def place(self, path):
        target = path
        for rules in self.maps:
            extension = CPP.search(target)
            stem = target[: extension.start()] if extension else target
            for rule in reversed(rules):
                place = rule.apply(target if CPP.search(rule.pattern) else stem)
                if place is not None:
                    break
            else:
                continue
            rule.used += 1
            self.decided[path] = rule.pattern
            if rule.kind == "?":
                self.unplaced.append(path)
                return
            if rule.kind == "!":
                self.dropped.add(path)
                self.moves.pop(path, None)
                return
            if rule.kind:
                self.gone.add(path)
            if rule.kind == "=":
                self.merged.add(path)
            if rule.kind == "+":
                self.spread.add(path)
            if path.startswith("tests/"):
                place = re.sub(r"_tests$", "_test", place)
            suffix = extension.group() if extension else ""
            target = self.moves[path] = place + (".hpp" if suffix == ".h" else suffix)

    def moved_directories(self):
        """The directories that are gone after the move, with their new place where one took all of their files and nothing else."""
        places = collections.defaultdict(set)
        before, after = (collections.Counter(d for path in paths for d in parents(path)) for paths in (self.kept, self.kept.values()))
        for path, target in self.kept.items():
            new = os.path.dirname(target)
            for old in parents(path):
                places[old].add(new)
                new = os.path.dirname(new) if new and os.path.basename(old) == os.path.basename(new) else None
        whole = {old: new for old, (new, *others) in places.items() if not others and before[old] == after[new]}
        return {old: whole.get(old) for old in places if old not in after}

    def text(self, path):
        return git("cat-file", "blob", self.blobs[path])

    def code(self, path):
        return bool(CPP.search(path) or GRAMMAR.search(path) and path in self.moves)

    def resolve(self, source, name):
        for prefix in SEARCH:
            if prefix + name in self.blobs:
                return prefix + name
        beside = self.beside(source, name)
        return beside if beside in self.blobs else None

    def problems(self):
        yield from (f"needs a rule of its own: {path}" for path in self.unplaced)
        owners = collections.defaultdict(list)
        stems = collections.defaultdict(set)
        for path, target in self.kept.items():
            owners[target].append(path)
            if path in self.moves and CPP.search(path) and not CPP.search(self.decided[path]):
                stems[CPP.sub("", path)].add(CPP.sub("", target))
        for target, paths in sorted(owners.items()):
            if len(paths) > 1:
                yield f"two files for {target}: {', '.join(paths)}"
            moved = [path for path in paths if self.moves.get(path, path) != path]
            if moved and re.search(r"duck(?!lake)", target) and not target.startswith("resources/licenses/"):
                yield f"named after DuckDB: {target}"
            if moved and "*" in self.decided[moved[0]].rsplit("/", 1)[-1] and self.repeats(target) and not self.repeats(moved[0]):
                yield f"repeats its directory, and no rule names that file: {target} <- {moved[0]}"
        yield from (f"split up: {s} -> {', '.join(sorted(t))}" for s, t in sorted(stems.items()) if len(t) > 1)
        known = {CPP.sub("", target) for target in owners}
        lost = (path for path in sorted(self.merged) if CPP.sub("", self.moves[path]) not in known)
        yield from (f"nothing to merge into: {path} -> {self.moves[path]}" for path in lost)
        built = sorted(self.moves[path] for path in self.gone - self.merged - self.spread if self.moves[path] in owners)
        yield from (f"generated over a file: {target}" for target in built)
        idle = (rule for rules in self.maps for rule in rules if not rule.used and rule.kind not in ("~", "?"))
        yield from (f"{rule.place} decides nothing: {rule.pattern}" for rule in idle)
        names = sorted({f"-e{os.path.basename(path)}" for path in self.dropped if CPP.search(path)})
        found = git("grep", "-l", "-z", "-F", *names, self.revision, ok=(0, 1)).split("\0")[:-1] if names else ()
        for source in (path.partition(":")[2] for path in found):
            for match in INCLUDE.finditer(self.text(source)) if source in self.kept and CPP.search(source) else ():
                header = self.resolve(source, match[2] or match[3])
                if header in self.dropped:
                    yield f"dropped but included: {header} <- {source}"

    @staticmethod
    def repeats(target):
        root, *directories, name = target.split("/")
        if root not in ("iresearch", "server") or not CPP.search(name) or SQL_NAMES.match(target):
            return False
        return any(name.startswith((f"{d}_", f"{d.removesuffix('s')}_")) for d in directories)

    def tree(self):
        origins = collections.defaultdict(collections.Counter)
        for path, target in self.kept.items():
            if path in self.moves:
                origins[os.path.dirname(target)][os.path.dirname(path)] += 1
        for directory, origin in sorted(origins.items()):
            sources = ", ".join(f"{d} {n}" for d, n in origin.most_common(4))
            print(f"{origin.total():5d}  {directory}  <-  {sources}")

    def apply(self):
        for path in self.dropped | self.gone:
            os.remove(ROOT / path)
        relocate((source, target) for source, target in self.kept.items() if source != target)
        written, stale = [], []
        for source, target in self.kept.items():
            text = read(ROOT / target)
            changed = self.rewritten(source, text)
            if changed != text:
                write(ROOT / target, changed)
                written.append(target)
            stale += (f"{target}:{changed.count(chr(10), 0, at) + 1}: {name}" for at, name in self.stale(changed))
        lists, unlisted, lost = self.lists()
        for target, text in (lists | {target: self.list(target) for target in self.merged_lists()}).items():
            if not (ROOT / target).exists() or read(ROOT / target) != text:
                write(ROOT / target, text)
                written.append(target)
        git("add", "-u")
        git("add", "--pathspec-from-file=-", "--pathspec-file-nul", data="\0".join(self.kept.values()), GIT_LITERAL_PATHSPECS="1")
        tidy(written)
        git("add", "-u")
        say("These places are gone. Point them somewhere by hand:", stale)
        say("No CMake list is near these. List them by hand:", unlisted)
        say("These commands named a source that another list has now:", lost)

    def merged_lists(self):
        return {self.moves[path] for path in self.merged if path.endswith(".json")}

    def list(self, target):
        sources = [path for path, new in self.moves.items() if new == target]
        entries = sorted((entry for path in sources for entry in json.loads(self.text(path))), key=lambda entry: entry["name"])
        return json.dumps(entries, indent=4, ensure_ascii=False) + "\n"

    def lists(self):
        """Every CMake list with the sources at their new places, the sources no list is near to, and the commands
        that lost a source to another list, with what they said about it."""
        lists = {target: self.rewritten(path, self.text(path)) for path, target in self.kept.items() if LIST.search(path)}
        elsewhere, lost = set(), []
        for path, target in self.kept.items():
            if not LIST.search(path):
                continue

            def place(command, name, old=path, new=target):
                source = self.beside(old, name)
                if source in self.dropped or source in self.gone:
                    return ""
                if source not in self.kept or self.kept[source] == source and old == new:
                    return name
                if home(self.kept[source], lists) == new:
                    return os.path.relpath(self.kept[source], os.path.dirname(new) or ".")
                elsewhere.add(self.kept[source])
                if not HOLDS.search(command):
                    lost.append(f"{new}: {command}({name} ...)")
                return ""

            lists[target] = relisted(lists[target], place)
        return lists, [source for source in sorted(elsewhere) if not enlist(lists, source)], lost

    def sources(self):
        """The new places of all sources in CMake lists."""
        listed = {self.beside(path, name) for path in self.blobs if LIST.search(path) for name in LISTED.findall(self.text(path))}
        return {self.kept[source] for source in listed if source in self.kept}

    def without(self, path, sources):
        """A CMake list without some sources, given by their new places."""
        return relisted(self.text(path), lambda _, name: "" if self.kept.get(self.beside(path, name)) in sources else name)

    @staticmethod
    def beside(path, name):
        return os.path.normpath(os.path.join(os.path.dirname(path), name))

    def rewritten(self, source, text):
        return (self.include_or_mention if self.code(source) else self.mention).sub(lambda match: self.renamed(source, match), text)

    def renamed(self, source, match):
        if match.re is self.include_or_mention and match[1] is not None:
            return self.include(source, match)
        name = match[0]
        for path in (name, *(name + suffix for suffix in (".cpp", ".hpp", ".h"))):
            if path in self.moves:
                target = self.moves[path]
                return target if path == name else CPP.sub("", target)
        directory, _, last = name.rpartition("/")
        beside = f"{self.directories[directory]}/{last}" if self.directories.get(directory) else name
        return self.built(name) or self.directories.get(name) or beside

    def stale(self, text):
        """The places in a text that are gone, also those put together from strings."""
        for match in self.mention.finditer(text):
            if match[0] in self.directories or os.path.dirname(match[0]) in self.directories:
                yield match.start(), match[0]
        for match in PIECES.finditer(text):
            parts = re.findall(r"""["']([\w.*-]+)["']""", match[0])
            for start in range(len(parts) - 1):
                paths = ["/".join(parts[start:end]) for end in range(start + 2, len(parts) + 1)]
                if any(path in self.directories or self.moves.get(path, path) != path for path in paths):
                    yield match.start(), paths[-1]
                    break

    def include(self, source, match):
        name = match[2] or match[3]
        header = self.resolve(source, name)
        if header in self.spread:
            own = "\n".join(self.include(header, m).strip() for m in INCLUDE.finditer(self.text(header)))
            return re.match(r"\s*", match[0])[0] + own
        stays = header and header != name and self.moves.get(source, source) != source
        target = self.moves.get(header) or self.built(name) or (header if stays else None)
        return f'{match[1]}"{GENERATED.sub("", target)}"' if target else match[0]

    def built(self, name):
        extension = CPP.search(name)
        stem = place = name[: extension.start()] if extension else ""
        for rules in self.maps if stem else ():
            found = (rule.apply(place + extension.group() if CPP.search(rule.pattern) else place) for rule in reversed(rules) if rule.kind == "~")
            place = next(filter(None, found), place)
        return place + extension.group() if place != stem else None


def parents(path):
    while path := os.path.dirname(path):
        yield path


def relocate(moving):
    moving = list(moving)
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".layout-") as aside:
        for number, (source, _) in enumerate(moving):
            os.rename(ROOT / source, Path(aside) / str(number))
        for number, (_, target) in enumerate(moving):
            (ROOT / target).parent.mkdir(parents=True, exist_ok=True)
            os.rename(Path(aside) / str(number), ROOT / target)
    for directory in {os.path.dirname(source) for source, _ in moving}:
        while directory and not any((ROOT / directory).iterdir() if (ROOT / directory).is_dir() else (True,)):
            os.rmdir(ROOT / directory)
            directory = os.path.dirname(directory)


def home(source, lists):
    """The nearest CMake list above a source, but never the root's."""
    directory = os.path.dirname(source)
    while directory and f"{directory}/CMakeLists.txt" not in lists:
        directory = os.path.dirname(directory)
    return f"{directory}/CMakeLists.txt" if directory else None


def relisted(text, place):
    """A CMake list after `place` said where its sources are: sorted entries stay sorted, and a command without any goes."""

    def command(match):
        lines = match[3].split("\n")
        rows = [n for n, line in enumerate(lines) if LISTED.fullmatch(line.strip())]
        changed = [LISTED.sub(lambda name: place(match[2], name[0]), line) for line in lines]
        if changed == lines:
            return match[0]
        left = [changed[n] for n in rows if changed[n].strip()]
        if all(lines[a].strip() <= lines[b].strip() for a, b in zip(rows, rows[1:])):
            left.sort(key=str.strip)
        for n in rows:
            changed[n] = left.pop(0) if left else None
        body = "\n".join(line if n in rows else re.sub(r"(?<=\S)  +| +$", " ", line) for n, line in enumerate(changed) if line is not None)
        return f"{match[1]}{match[2]}({body.rstrip(' ')})\n" if LISTED.search(body) or match[2].startswith("add_") else ""

    changed = COMMAND.sub(command, text)
    return text if changed == text else re.sub(r"\n{3,}", "\n\n", changed).lstrip("\n")


def enlist(lists, source):
    """Adds a source to the command with the most single sources in the nearest CMake list."""
    path = home(source, lists)
    text = lists.get(path, "")
    name = os.path.relpath(source, os.path.dirname(path or "") or ".")
    if name in LISTED.findall(text):
        return True
    commands = [match for match in COMMAND.finditer(text) if HOLDS.search(match[2]) and "unity" not in match[2] and LISTED.search(match[3])]
    if not commands:
        return False
    command = max(commands, key=lambda match: len(LISTED.findall(match[3])))
    lines = command[3].split("\n")
    rows = [n for n, line in enumerate(lines) if LISTED.fullmatch(line.strip())]
    if rows:
        indent = re.match(r"\s*", lines[rows[0]])[0]
        lines.insert(next((n for n in rows if lines[n].strip() > name), rows[-1] + 1), indent + name)
        body = "\n".join(lines)
    else:
        body = f"{command[3].rstrip()} {name}"
    lists[path] = f"{text[: command.start(3)]}{body}{text[command.end(3) :]}"
    return True


def read(path):
    with open(path, errors="surrogateescape", newline="") as file:
        return file.read()


def write(path, text):
    with open(path, "w", errors="surrogateescape", newline="") as file:
        file.write(text)


def git(*args, data=None, ok=(0,), **env):
    done = subprocess.run(["git", *args], cwd=ROOT, input=data and data.encode(errors="surrogateescape"), capture_output=True,
                          env={**os.environ, **env})
    if done.returncode not in ok:
        sys.exit(f"git {' '.join(args[:3])}: {done.stderr.decode(errors='replace')}")
    return done.stdout.decode(errors="surrogateescape")


def tidy(paths):
    for hook, wanted in (("clang-format", CPP), ("gersemi", LIST)):
        files = [path for path in paths if wanted.search(path)]
        if files and subprocess.run(["pre-commit", "run", hook, "--files", *files], cwd=ROOT, capture_output=True).returncode not in (0, 1):
            sys.exit(f"pre-commit cannot run {hook}")


def say(what, lines, most=60):
    if lines:
        print(what, *lines[:most], *([f"and {len(lines) - most} more"] if len(lines) > most else []), sep="\n  ")


def has(commit):
    return subprocess.run(["git", "merge-base", "--is-ancestor", commit, "HEAD"], cwd=ROOT).returncode == 0


def clean():
    if git("status", "--porcelain", "--untracked-files=no", "--ignore-submodules"):
        sys.exit("commit your changes first")


def moves_of(main):
    return git("log", "--reverse", "--topo-order", "--diff-filter=A", "--format=%H", main, "--", MAPS).split()


@functools.cache
def rules_of(commit):
    maps = git("diff", "--name-only", "--diff-filter=A", f"{commit}^", commit, "--", MAPS).split()
    return {path: git("show", f"{commit}:{path}") for path in maps}


def merge(main):
    clean()
    commits = moves_of(main)
    if not commits:
        sys.exit(f"{main} has made no moves: git fetch")
    waiting = [commit for commit in commits if not has(commit)]
    for commit in waiting:
        before = git("rev-parse", f"{commit}^").strip()
        if not has(before) and subprocess.run(["git", "merge", "-q", "--no-edit", before], cwd=ROOT).returncode:
            sys.exit("This is a conflict with main from before a move: resolve it, commit, and run this again.")
        carry(commit, before)
    print(f"the branch is over {len(waiting)} moves; now merge {main}" if waiting else "this branch has every move already")


def carry(commit, before):
    here, there = Plan(rules_of(commit)), Plan(rules_of(commit), before)
    new, old = here.sources() - there.sources(), there.sources() - here.sources()
    ours, base, lost = {}, {}, []
    fields = git("diff", "--raw", "-z", "--no-renames", "--abbrev=40", before, "HEAD").split("\0")
    for info, path in zip(fields[::2], fields[1::2]):
        old_mode, mode, old_blob, blob, kind = info[1:].split()
        plan = there if kind == "D" else here
        target = plan.moves.get(path, path)
        if path in plan.unplaced:
            lost.append(f"{path}: the map wants a rule for each file here, so its place is yours to choose")
        if kind == "M" and LIST.search(path) and there.without(path, new | old) == here.without(path, new | old):
            continue
        if path in plan.dropped:
            lost.append(f"{path}: it is gone, and so is what the branch changes in it")
        elif target in plan.merged_lists():
            base[target], ours[target] = ("100644", there.list(target)), ("100644", here.list(target))
        elif path in plan.merged or path in plan.spread:
            lost.append(f"{path}: it is part of {target} now, without what the branch changes in it")
        elif path not in plan.gone:
            for side, plan, mode, blob in ((base, there, old_mode, old_blob), (ours, here, mode, blob)):
                if mode.startswith("100"):
                    side[target] = mode, plan.lists()[0][target] if LIST.search(path) else plan.rewritten(path, git("cat-file", "blob", blob))
                elif mode.strip("0"):
                    side[target] = mode, blob
    theirs = {}
    for entry in git("ls-tree", "-r", "-z", commit).split("\0")[:-1]:
        info, path = entry.split("\t", 1)
        theirs[path] = info.split()[0], info.split()[2]
    lists = {path: git("cat-file", "blob", blob) for path, (_, blob) in theirs.items() if LIST.search(path)}
    listed = lists | {path: text for path, (_, text) in ours.items() if LIST.search(path)}
    for path in {home(source, listed) for source in old} - {None}:
        listed[path] = relisted(listed[path], lambda _, name: "" if Plan.beside(path, name) in old else name)
    lost += [f"{source}: add it to a CMake list" for source in sorted(new) if not enlist(listed, source)]
    for path, text in listed.items():
        if path in ours:
            ours[path] = "100644", text
        elif path not in base and text != lists[path]:
            base[path], ours[path] = ("100644", lists[path]), ("100644", text)
    known = set(there.kept.values()) | {path for path in theirs if path.startswith(HISTORY) and not path.startswith(MAPS)}
    ground = {path: entry for path, entry in theirs.items() if path in known or not entry[0].startswith("100")}
    base, ours = formatted(base, ours)
    first = commit_of(ground | base, "-m", "the move")
    second = commit_of({path: entry for path, entry in (ground | ours).items() if path in ours or path not in base}, "-p", first, "-m", "the branch")
    third = git("commit-tree", f"{commit}^{{tree}}", "-p", first, "-m", "main").strip()
    tree, *conflicts = git("merge-tree", "--write-tree", "-z", "--no-messages", second, third, ok=(0, 1)).split("\0")
    conflicts = [entry for entry in conflicts if entry]
    say("Look at these:", lost)
    message = f"Merge the moves of {git('log', '-1', '--format=%h %s', commit).strip()}"
    if not conflicts:
        git("merge", "-q", "--ff-only", git("commit-tree", tree, "-p", "HEAD", "-p", commit, "-m", message).strip())
        return
    git("read-tree", "-m", "-u", "HEAD", tree)
    paths = sorted({entry.split("\t", 1)[1] for entry in conflicts})
    git("update-index", "-z", "--index-info", data="".join(f"0 {'0' * 40}\t{path}\0" for path in paths) + "".join(f"{e}\0" for e in conflicts))
    for name, text in (("MERGE_HEAD", f"{git('rev-parse', commit)}"), ("MERGE_MSG", f"{message}\n")):
        write(ROOT / git("rev-parse", "--git-path", name).strip(), text)
    say("The branch and the PR of the move change the same code here:", paths, len(paths))
    sys.exit("Resolve it, commit, and run this again.")


def formatted(*sides):
    """The sides of a merge with their code and lists formatted, as blobs."""
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".layout-") as directory:
        files = {}
        for number, side in enumerate(sides):
            for path, (mode, text) in side.items():
                if mode.startswith("100"):
                    file = Path(directory) / str(number) / path
                    file.parent.mkdir(parents=True, exist_ok=True)
                    write(file, text)
                    files[number, path] = file
        tidy([str(file.relative_to(ROOT)) for (_, path), file in files.items() if CPP.search(path) or LIST.search(path)])
        order = list(files)
        blobs = git("hash-object", "-w", "--no-filters", "--stdin-paths", data="".join(f"{files[key]}\n" for key in order)).split()
    blobs = dict(zip(order, blobs))
    return [{path: (mode, blobs.get((number, path), text)) for path, (mode, text) in side.items()} for number, side in enumerate(sides)]


def commit_of(entries, *args):
    with tempfile.TemporaryDirectory() as directory:
        env = {"GIT_INDEX_FILE": f"{directory}/index"}
        git("update-index", "-z", "--index-info", data="".join(f"{mode} {blob}\t{path}\0" for path, (mode, blob) in entries.items()), **env)
        return git("commit-tree", git("write-tree", **env).strip(), *args).strip()


def where(paths):
    places = {}
    for commit in moves_of("HEAD"):
        plan = Plan(rules_of(commit), git("rev-parse", f"{commit}^").strip())
        for file in plan.blobs.keys() - set(places.values()):
            if any(file == path.rstrip("/") or file.startswith(f"{path.rstrip('/')}/") for path in paths):
                places[file] = file
        for file, place in places.items():
            places[file] = "gone" if place in plan.dropped else plan.moves.get(place, place)
    print(*(f"{file} -> {place}" for file, place in sorted(places.items())), sep="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("check", "tree", "apply", "where", "merge"))
    parser.add_argument("arguments", nargs="*")
    args = parser.parse_args()
    if args.command == "merge":
        merge(*args.arguments or ("origin/main",))
        return
    if not args.arguments:
        parser.error(f"{args.command} what?")
    if args.command == "where":
        where(args.arguments)
        return
    plan = Plan({name: read(name) for name in args.arguments})
    if args.command == "tree":
        plan.tree()
        return
    problems = list(plan.problems())
    moved = sum(path != target for path, target in plan.kept.items())
    print(*problems, f"{moved} files move, {len(plan.dropped | plan.gone)} go, {len(problems)} problems", sep="\n")
    if problems:
        sys.exit(1)
    if args.command == "apply":
        clean()
        plan.apply()
        git("add", *args.arguments)


if __name__ == "__main__":
    main()
