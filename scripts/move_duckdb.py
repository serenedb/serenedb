#!/usr/bin/env python3
"""Move the DuckDB family's sources from their submodules into the tree.

DuckDB's src/<dir> and src/include/duckdb/<dir> become iresearch/<dir>, each
extension becomes iresearch/<name> with its include/ folded into it, DuckDB's
bundled libraries become third_party/<lib>, and every #include that reaches a
moved file is rewritten to the file's new path. Includes are resolved the way
the compiler resolves them, from a compile_commands.json of the tree before the
move. The submodules are removed afterwards.

Usage:
  python3 scripts/move_duckdb.py --compile-commands build_clangd/compile_commands.json
  python3 scripts/move_duckdb.py --compile-commands ... --dry-run
"""

import argparse
import collections
import json
import os
import re
import shlex
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

SUBMODULES = ("duckdb", "duckdb_azure", "duckdb_httpfs", "duckdb_iceberg",
              "duckdb_inet", "duckdb_postgres", "duckdb_spatial",
              "database-connector")
IN_TREE = ("duckdb_clickhouse", "duckdb_versions")
EXTENSIONS = ("core_functions", "parquet", "json", "arrow", "avro", "markdown",
              "icu", "tpch", "tpcds", "autocomplete")
BUNDLED = ("concurrentqueue", "fastpforlib", "fsst", "hyperloglog",
           "jaro_winkler", "mbedtls", "parquet", "pcg", "pdqsort", "ska_sort",
           "skiplist", "tdigest", "utf8proc", "vergesort")
FORKS = {"duckdb_httpfs": "httpfs", "duckdb_azure": "azure",
         "duckdb_iceberg": "iceberg", "duckdb_postgres": "postgres",
         "duckdb_inet": "inet", "duckdb_spatial": "spatial",
         "database-connector": "database_connector",
         "duckdb_clickhouse": "clickhouse"}
FOLDED = {"database-connector": "dbconnector"}
GENERATORS = ("python_helpers.py", "generate_enum_util.py",
              "generate_functions.py", "generate_metrics.py",
              "generate_settings.py", "generate_serialization.py",
              "generate_util.py", "generate_html_template.py",
              "generate_csv_header.py", "settings_scripts", "parser")
ICEBERG_GENERATORS = ("generate_cpp_code.py", "parse_openapi_spec.py")
MERGED_BY_HAND = ("third_party/duckdb/src/formats/CMakeLists.txt",)
RENAMES = {"iresearch/parser/parser.hpp": "iresearch/parser/query_parser.hpp"}
DANGLING = {
    ("third_party/duckdb/src/include/duckdb/function/table/list.hpp", "duckdb/function/table/files.hpp"),
    ("third_party/duckdb_spatial/src/spatial/spatial_extension.cpp", "index/rtree/rtree.hpp"),
    ("third_party/duckdb_spatial/src/spatial/spatial_extension.cpp", "spatial/index/rtree/rtree_module.hpp"),
    ("third_party/duckdb_spatial/src/spatial/operators/spatial_operator_extension.cpp",
     "spatial/index/rtree/rtree_index_create_logical.hpp"),
    ("tests/bench/micro/literal_lookup.cpp", "duckdb/common/trivial_map.hpp"),
}
CHECKED_BY_DUCKDB = ("all", "extra", "thread-safety")
DISABLED_BY_DUCKDB = ("deprecated", "sign-compare", "unused")
UNCHECKED = ("iresearch/icu", "iresearch/tpch/dbgen", "iresearch/tpcds/dsdgen")
OURS = ("server", "iresearch", "tests", "examples", "etc", "scripts")
CODE = re.compile(r"\.(c|cc|cpp|cxx|h|hh|hpp|hxx|ipp|tpp|inc|y|l)$|\.(cpp|hpp|h)\.in$")
INCLUDE = re.compile(r'^([ \t]*#[ \t]*include[ \t]*)([<"])([^>"\n]+)([>"])', re.M)
PRECOMMIT_EXCLUDE = re.compile(r"^exclude: (.*)$", re.M)


def run(*args, cwd=ROOT, capture=True):
    result = subprocess.run(args, cwd=cwd, check=True, text=True,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout if capture else ""


def fold(parts, owner):
    out = []
    i = 0
    while i < len(parts):
        if parts[i] == "include" and i + 1 < len(parts):
            parent = out[-1] if out else owner
            i += 1
            if i + 1 < len(parts) and parts[i] == parent:
                i += 1
            continue
        out.append(parts[i])
        i += 1
    return out


def duckdb_target(rel):
    p = rel.split("/")
    if rel == "LICENSE":
        return "iresearch/LICENSE.duckdb"
    if p[0] == "src":
        if len(p) == 2:
            return None
        if p[1] == "include":
            if len(p) == 3:
                return "iresearch/" + p[2]
            return "iresearch/" + "/".join(p[3:]) if p[2] == "duckdb" else None
        return "iresearch/" + "/".join(p[1:])
    if p[0] == "extension" and len(p) > 2 and p[1] in EXTENSIONS:
        if p[-1].endswith("_config.py"):
            return None
        return f"iresearch/{p[1]}/" + "/".join(fold(p[2:], p[1]))
    if p[0] == "third_party" and len(p) > 2 and p[1] in BUNDLED:
        return "third_party/" + "/".join(p[1:])
    if p[:2] == ["tools", "shell"] and len(p) > 2 and p[2] not in ("rc", "tests"):
        return "iresearch/shell/" + "/".join(fold(p[2:], "shell"))
    if p[0] == "scripts" and len(p) > 1 and p[1] in GENERATORS:
        return "scripts/codegen/" + "/".join(p[1:])
    return None


def fork_target(sub, rel):
    name = FORKS[sub]
    p = rel.split("/")
    if rel == "LICENSE":
        return f"iresearch/{name}/LICENSE"
    if sub == "duckdb_postgres" and p[:2] == ["cmake", "libpq"]:
        return "third_party/libpq-cmake/" + "/".join(p[2:])
    if sub == "duckdb_iceberg" and p[0] == "scripts" and len(p) == 2:
        if p[1] in ICEBERG_GENERATORS:
            return "scripts/codegen/iceberg/" + p[1]
        if p[1] == "api.yaml":
            return "iresearch/iceberg/rest_catalog/api.yaml"
    if p[0] != "src" or len(p) < 2:
        return None
    p = p[1:]
    if p[-1].endswith("_config.py"):
        return None
    if sub == "duckdb_spatial":
        if p[:2] == ["third_party", "shapelib"]:
            return "third_party/shapelib/" + "/".join(p[2:])
        if p[:3] == ["spatial", "index", "rtree"]:
            return None
        if p[0] == "spatial":
            p = p[1:]
    if sub == "duckdb_inet" and p[:2] == ["duckdb", "inet"]:
        p = p[2:]
    return f"iresearch/{name}/" + "/".join(fold(p, FOLDED.get(sub, name)))


def versions_target(rel):
    p = rel.split("/")
    if p[:2] == ["include", "duckdb_versions"]:
        p = p[2:]
    return "iresearch/storage/versions/" + "/".join(p)


def target(sub, rel):
    if f"third_party/{sub}/{rel}" in MERGED_BY_HAND:
        return None
    if sub == "duckdb":
        return duckdb_target(rel)
    if sub == "duckdb_versions":
        return versions_target(rel)
    return fork_target(sub, rel)


def tracked(sub):
    if sub in IN_TREE:
        prefix = f"third_party/{sub}/"
        out = run("git", "ls-files", "-z", "-s", "--", prefix)
        cut = len(prefix)
    else:
        out = run("git", "-C", f"third_party/{sub}", "ls-files", "-z", "-s")
        cut = 0
    for entry in filter(None, out.split("\0")):
        meta, path = entry.split("\t", 1)
        mode = meta.split()[0]
        if mode != "160000":
            yield path[cut:], mode


def check_checkouts():
    index = {}
    for line in run("git", "ls-files", "-s", "--", *(f"third_party/{s}" for s in SUBMODULES)).splitlines():
        meta, path = line.split("\t", 1)
        index[path] = meta.split()[1]
    for sub in SUBMODULES:
        path = f"third_party/{sub}"
        if not os.path.exists(os.path.join(ROOT, path, ".git")):
            sys.exit(f"{path} is not checked out")
        head = run("git", "-C", path, "rev-parse", "HEAD").strip()
        if head != index.get(path):
            sys.exit(f"{path} is at {head}, the gitlink at {index.get(path)}")
        if run("git", "-C", path, "status", "--porcelain", "--untracked-files=no"):
            sys.exit(f"{path} has local changes")


def build_map():
    moves = {}
    modes = {}
    for sub in SUBMODULES + IN_TREE:
        for rel, mode in tracked(sub):
            dest = target(sub, rel)
            if dest is None:
                continue
            old = f"third_party/{sub}/{rel}"
            if dest in moves.values():
                other = next(k for k, v in moves.items() if v == dest)
                sys.exit(f"{old} and {other} both move to {dest}")
            moves[old] = dest
            modes[old] = mode
    moves.update(RENAMES)
    ours = set(run("git", "ls-files", "-z").split("\0")) - set(moves)
    clashes = sorted(d for d in moves.values() if d in ours)
    if clashes:
        sys.exit("moved files land on existing ones: " + " ".join(clashes))
    lower = collections.defaultdict(set)
    for path in list(ours) + list(moves.values()):
        lower[path.lower()].add(path)
    folded = sorted(p for p in lower.values() if len(p) > 1)
    if folded:
        sys.exit("paths differing only in case: " + str(folded))
    return moves, modes


def parse_flags(entry, build):
    args = entry.get("arguments") or shlex.split(entry["command"])
    base = entry["directory"]
    quote, normal, system = [], [], []
    i = 0
    while i < len(args):
        arg = args[i]
        for flag, out in (("-iquote", quote), ("-isystem", system), ("-I", normal)):
            if arg == flag and i + 1 < len(args):
                out.append(os.path.normpath(os.path.join(base, args[i + 1])))
                i += 1
                break
            if arg.startswith(flag) and len(arg) > len(flag):
                out.append(os.path.normpath(os.path.join(base, arg[len(flag):])))
                break
        i += 1
    source = os.path.normpath(os.path.join(base, entry["file"]))
    if source.startswith(build + os.sep):
        source = os.path.join(ROOT, os.path.relpath(source, build))
    return os.path.relpath(source, ROOT), (tuple(quote), tuple(normal), tuple(system))


def component(path):
    p = path.split("/")
    if p[0] != "third_party":
        return p[0]
    if len(p) > 2 and p[1] == "duckdb":
        if p[2] in ("extension", "third_party", "tools") and len(p) > 3:
            return "/".join(p[:4])
        return "third_party/duckdb/" + p[2]
    return "/".join(p[:2])


class Resolver:
    def __init__(self, compile_commands):
        build = os.path.dirname(os.path.abspath(compile_commands))
        self.by_file = collections.defaultdict(set)
        self.by_dir = collections.defaultdict(set)
        self.by_component = collections.defaultdict(set)
        with open(compile_commands) as f:
            for entry in json.load(f):
                source, flags = parse_flags(entry, build)
                directory = os.path.dirname(source)
                if directory.startswith(".."):
                    continue
                self.by_file[source].add(flags)
                self.by_dir[directory].add(flags)
                self.by_component[component(directory)].add(flags)
        self.cache = {}

    def contexts(self, path):
        if path in self.by_file:
            return sorted(self.by_file[path])
        directory = os.path.dirname(path)
        comp = component(path)
        while directory and component(directory) == comp:
            if directory in self.by_dir:
                return sorted(self.by_dir[directory])
            directory = os.path.dirname(directory)
        found = self.by_component.get(comp)
        if found:
            return sorted(found)
        return sorted(self.by_component["third_party/duckdb/src"])

    def find(self, spelling, angled, own_dir, flags):
        key = (spelling, angled, own_dir, flags)
        if key not in self.cache:
            quote, normal, system = flags
            dirs = list(normal) + list(system)
            if not angled:
                dirs = [os.path.join(ROOT, own_dir)] + list(quote) + dirs
            self.cache[key] = next(
                (os.path.relpath(os.path.normpath(os.path.join(d, spelling)), ROOT)
                 for d in dirs if os.path.isfile(os.path.join(d, spelling))), None)
        return self.cache[key]

    def resolve(self, path, spelling, angled):
        own_dir = os.path.dirname(path)
        found = {self.find(spelling, angled, own_dir, flags) for flags in self.contexts(path)}
        found.discard(None)
        return found


def rewrite(text, path, resolver, moves, family_old, final, problems):
    new_dir = os.path.dirname(moves.get(path, path))

    def replace(m):
        head, left, spelling, right = m.groups()
        if (path, spelling) in DANGLING:
            return m.group(0)
        found = resolver.resolve(path, spelling, left == "<")
        moved = {moves[f] for f in found if f in moves}
        if len(found) > 1 and moved:
            problems.append(f"{path}: {spelling} resolves to {' and '.join(sorted(found))}")
            return m.group(0)
        if moved:
            new = moved.pop()
            if not new.startswith("third_party/"):
                return f"{head}{left}{new}{right}"
            found = {new}
        elif any(f.startswith(family_old) for f in found):
            problems.append(f"{path}: {spelling} reaches {found.pop()}, which does not move")
        elif not found and (spelling.startswith("duckdb/") or spelling in ("duckdb.hpp", "duckdb.h")):
            problems.append(f"{path}: {spelling} is not found")
        shadow = os.path.normpath(os.path.join(new_dir, spelling))
        if left == '"' and found and shadow in final and shadow not in found:
            return f"{head}<{spelling}>"
        return m.group(0)
    return INCLUDE.sub(replace, text)


def covering(moved, final):
    tree = collections.defaultdict(lambda: [0, 0])
    for path in final:
        parts = path.split("/")
        for i in range(1, len(parts)):
            tree["/".join(parts[:i])][0 if path in moved else 1] += 1
    out = set()
    for path in moved:
        parts = path.split("/")
        for i in range(2, len(parts)):
            prefix = "/".join(parts[:i])
            if tree[prefix][1] == 0:
                out.add(prefix + "/")
                break
        else:
            out.add(path)
    groups = collections.defaultdict(lambda: ([], []))
    for prefix in sorted(out):
        parent, _, name = prefix.rstrip("/").rpartition("/")
        groups[parent][prefix.endswith("/")].append(name)
    return sorted(groups.items())


def update_precommit(groups):
    path = os.path.join(ROOT, ".pre-commit-config.yaml")
    with open(path) as f:
        text = f.read()
    m = PRECOMMIT_EXCLUDE.search(text)
    block = ["exclude: |", "  (?x)", f"  {m.group(1)}"]
    for parent, kinds in groups:
        for names, end in zip(kinds, ("$", "/")):
            if names:
                block[-1] += "|"
                block.append(f"  ^{re.escape(parent)}/(")
                block.extend(f"    {re.escape(name)}|" for name in names)
                block[-1] = block[-1].rstrip("|")
                block.append(f"  ){end}")
    with open(path, "w") as f:
        f.write(text[:m.start()] + "\n".join(block) + text[m.end():])


def update_warnings(groups):
    path = os.path.join(ROOT, "cmake", "third_party_warnings.txt")
    with open(path) as f:
        lines = f.read().splitlines()
    patterns = []
    for parent, (files, dirs) in groups:
        names = files + [f"{d}/*" for d in dirs]
        patterns.append(f"src:*/{parent}/{{{','.join(names)}}}" if len(names) > 1 else f"src:*/{parent}/{names[0]}")
    unchecked = [f"src:*/{d}/*" for d in UNCHECKED]
    lines += [f"[{group}]" for group in DISABLED_BY_DUCKDB if f"[{group}]" not in lines]
    out = []
    for line in lines:
        out.append(line)
        if line.startswith("["):
            out.extend(unchecked if line[1:-1] in CHECKED_BY_DUCKDB else patterns)
    with open(path, "w") as f:
        f.write("\n".join(out) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--compile-commands", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--map", help="write the moves, one 'old new' line each, to this file")
    args = parser.parse_args()
    os.chdir(ROOT)
    check_checkouts()
    moves, modes = build_map()
    if args.map:
        with open(args.map, "w") as f:
            f.writelines(f"{old} {new}\n" for old, new in sorted(moves.items()))
    resolver = Resolver(os.path.abspath(args.compile_commands))
    family_old = tuple(f"third_party/{s}/" for s in SUBMODULES + IN_TREE)
    ours = [p for p in run("git", "ls-files", "-z", "--", *OURS).split("\0")
            if p and CODE.search(p) and p not in moves]
    final = (set(run("git", "ls-files", "-z").split("\0")) - set(moves)) | set(moves.values())
    problems = []
    contents = {}
    for old in list(moves) + ours:
        if not CODE.search(old):
            continue
        with open(os.path.join(ROOT, old), encoding="utf-8", errors="surrogateescape") as f:
            text = f.read()
        new = rewrite(text, old, resolver, moves, family_old, final, problems)
        if new != text or old in moves:
            contents[old] = new
    for p in problems:
        print(p, file=sys.stderr)
    changed_ours = sorted(p for p in contents if p not in moves)
    print(f"{len(moves)} files move, {len(changed_ours)} of ours get new includes, {len(problems)} problems")
    if problems:
        sys.exit(1)
    if args.dry_run:
        return
    for old, new in RENAMES.items():
        run("git", "mv", old, new)
    for sub in IN_TREE:
        for rel, _ in list(tracked(sub)):
            old = f"third_party/{sub}/{rel}"
            if old in moves:
                os.makedirs(os.path.dirname(os.path.join(ROOT, moves[old])), exist_ok=True)
                run("git", "mv", old, moves[old])
    written = []
    for old, new in moves.items():
        src = os.path.join(ROOT, old)
        dst = os.path.join(ROOT, new)
        if old in contents:
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(dst, "w", encoding="utf-8", errors="surrogateescape") as f:
                f.write(contents[old])
        elif os.path.exists(src):
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copyfile(src, dst)
        if modes.get(old) == "100755":
            os.chmod(dst, 0o755)
        written.append(new)
    for path in changed_ours:
        with open(os.path.join(ROOT, path), "w", encoding="utf-8", errors="surrogateescape") as f:
            f.write(contents[path])
    run("git", "rm", "-q", "--cached", "--", *(f"third_party/{s}" for s in SUBMODULES))
    sections = run("git", "config", "-f", ".gitmodules", "--name-only", "--get-regexp", r"^submodule\..*\.path$")
    for sub in SUBMODULES:
        if f"submodule.third_party/{sub}.path" in sections.split():
            run("git", "config", "-f", ".gitmodules", "--remove-section", f"submodule.third_party/{sub}")
        shutil.rmtree(os.path.join(ROOT, "third_party", sub))
    for sub in IN_TREE:
        run("git", "rm", "-r", "-q", "--ignore-unmatch", "--", f"third_party/{sub}")
        leftover = os.path.join(ROOT, "third_party", sub)
        if os.path.isdir(leftover):
            shutil.rmtree(leftover)
    final = set(run("git", "ls-files", "-z").split("\0")) | set(written)
    ours = set(moves.values()) - set(RENAMES.values())
    unformatted = {p for p in ours if not p.startswith("third_party/")}
    update_precommit(covering(unformatted, final))
    code = {p for p in final if CODE.search(p)}
    update_warnings(covering({p for p in ours & code if p.startswith("iresearch/")}, code))
    for i in range(0, len(written), 2000):
        run("git", "add", "-f", "--", *written[i:i + 2000])
    run("git", "add", "--", ".gitmodules", ".pre-commit-config.yaml",
        "cmake/third_party_warnings.txt", *changed_ours)


if __name__ == "__main__":
    main()
