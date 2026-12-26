#!/usr/bin/env python3
"""Merge the commit that put all C++ code under the same rules into a branch made before it.

In 3,500 files that commit formats the code from DuckDB as ours, gives every
file a license block and every header the extension .hpp, and drops DUCKDB_API.
A plain merge conflicts in most files the branch has changed. This script first
makes the same changes to the branch's files and to the versions they started
from, so only changes to the same code conflict. Run it on the branch, with
everything committed:

  git fetch origin
  git show origin/main:scripts/merge_reformat.py | python3 -

A branch that conflicts with main from before that commit gets that merge
first: resolve it, commit, and run the script again.

With --all it changes the whole tree in place, which is how that commit is made.
"""
import argparse
import hashlib
import os
import re
import subprocess
import sys
import tempfile
import time

SCRIPT = "scripts/merge_reformat.py"
CONFIG = ".pre-commit-config.yaml"
SOURCES = ("iresearch/", "server/", "tests/", "examples/")
FORMATTED = ("iresearch/", "scripts/codegen/")
INCLUDE_ROOTS = ("", "server/", "tests/", "tests/server/", "tests/bench/search-benchmark-game/")
FIXERS = ("trailing-whitespace", "end-of-file-fixer", "mixed-line-ending", "gersemi", "fix-enum-trailing-comma",
          "fix-lambda-empty-parens", "fix-template-typename", "clang-format", "check-namespace-format")
TEMPLATES = {"list_ingest.tpp": "list_ingest_impl.hpp", "merged_terms.tpp": "merged_terms_impl.hpp",
             "query_builder_impl.tpp": "query_builder_plans.hpp", "string_scan.tpp": "string_scan_impl.hpp",
             "version_chain.tpp": "version_chain_impl.hpp"}
MACROS = "iresearch/common/winapi.hpp"
BORDER = "/" * 80
CPP = re.compile(r"\.(cpp|cc|c|hpp|hh|h|ipp|tpp)$")
HEADER = re.compile(r"\.(hpp|hh|h|ipp|tpp)$")
NAMES_FILES = re.compile(CPP.pattern + r"|\.cmake$|(^|/)CMakeLists\.txt$")
GENERATED = re.compile(r"/generated/|iresearch/parser/lucene_")
FILE_NAME = re.compile(r"(?<![\w./-])[\w./-]+\.(?:cpp|hpp|h|tpp)(?![\w-])")
BLOCK = re.compile(re.escape(BORDER) + r"\n/// DISCLAIMER\n(?:///[^\n]*\n)+?" + re.escape(BORDER) + r"\n")
BANNER = re.compile(r"\s*//=+-+=+//\n((?:[ \t]*//(?!=)[^\n]*\n|\s*\n)*)//=+-+=+//\n")
BANNER_NAME = re.compile(r"DuckDB( - \w+)?|[\w./-]+\.(cpp|hpp|h)")
PRAGMA_ONCE = re.compile(r"^[ \t]*#pragma once[ \t]*\n", re.M)
COMMENT = re.compile(r"(?<![\"':])(//[/!<]*)([^\n]*\t[^\n]*)")


def run(*args, cwd=None, data=None, ok=(0,)):
    result = subprocess.run(args, cwd=cwd, input=data, capture_output=True, text=True, encoding="utf-8",
                            errors="surrogateescape")
    if result.returncode not in ok:
        sys.exit(f"{' '.join(args[:4])} failed:\n{result.stdout[-2000:]}{result.stderr[-2000:]}")
    return result.stdout


def is_ancestor(ancestor, commit):
    return subprocess.run(["git", "merge-base", "--is-ancestor", ancestor, commit]).returncode == 0


def read(path):
    with open(path, encoding="utf-8", errors="surrogateescape", newline="") as f:
        return f.read()


def write(path, text):
    with open(path, "w", encoding="utf-8", errors="surrogateescape", newline="") as f:
        f.write(text)


def renamed(path):
    if not path.startswith(SOURCES) or path.startswith("tests/drivers/"):
        return path
    directory, name = os.path.split(path)
    if directory == "iresearch/icu" and CPP.search(name):
        name = name.replace("-", "_")
    if name in TEMPLATES:
        name = TEMPLATES[name]
    elif name.endswith((".h", ".tpp")):
        name = name.rsplit(".", 1)[0] + ".hpp"
    return os.path.join(directory, name)


def with_new_names(text, path, moved):
    directory = os.path.dirname(path)

    def replace(match):
        name = match.group(0)
        for candidate in (os.path.join(directory, name), *(root + name for root in INCLUDE_ROOTS)):
            old = os.path.normpath(candidate)
            if old in moved:
                return name[:len(name) - len(os.path.basename(old))] + os.path.basename(renamed(old))
        return name
    return FILE_NAME.sub(replace, text)


def without_macros(text):
    text = re.sub(r'^[ \t]*#[ \t]*include "%s"\n' % re.escape(MACROS), "", text, flags=re.M)
    text = re.sub(r"\bDUCKDB_API\b\s*", "", text)
    text = re.sub(r"\bduckdb_(fast_float|fmt|re2|snappy)\b", r"\1", text)
    return re.sub(r"\bduckdb_(?:brotli|lz4|zstd)::", "", text)


def without_tabs(match):
    text = re.sub(r"^ ?\t", " ", match.group(2))
    return match.group(1) + text.replace("\t", "  ")


def licensed(text, block, header):
    if not block or "/// DISCLAIMER" in text:
        return text
    about = ""
    banner = BANNER.match(text)
    if banner:
        lines = [line.strip().lstrip("/! ").strip() for line in banner.group(1).split("\n")]
        if any(BANNER_NAME.fullmatch(line) for line in lines):
            lines = [line.removeprefix("Description: ") for line in lines
                     if line and not BANNER_NAME.fullmatch(line)]
            about = "".join(f"// {line}\n" for line in lines) + ("\n" if lines else "")
            text = text[banner.end():]
    if header:
        text = PRAGMA_ONCE.sub("", text, count=1)
        block += "\n#pragma once\n"
    return block + "\n" + about + text.lstrip("\n")


def block_of(text):
    match = BLOCK.search(text)
    return match.group(0) if match else None


def converted(text, path, moved, block=None):
    text = with_new_names(text, path, moved)
    if path.startswith(SOURCES) and CPP.search(path) and not GENERATED.search(path):
        text = without_macros(text)
        if path.startswith("iresearch/"):
            text = COMMENT.sub(without_tabs, text)
        text = licensed(text, block, bool(HEADER.search(path)))
    return text


def run_hooks(root, config, wanted, paths):
    ids = re.findall(r"- id: ([\w-]+)", read(config))
    skip = ",".join(hook for hook in ids if hook not in wanted)
    for _ in range(120):
        result = subprocess.run(["pre-commit", "run", "--config", config, "--color", "never", "--files", *paths],
                                cwd=root, env={**os.environ, "SKIP": skip}, capture_output=True, text=True)
        if "database is locked" not in result.stdout + result.stderr:
            break
        time.sleep(1)
    if result.returncode not in (0, 1):
        sys.exit(f"pre-commit failed:\n{result.stdout[-2000:]}{result.stderr[-2000:]}")


def digests(root, paths):
    result = {}
    for path in paths:
        with open(os.path.join(root, path), "rb") as f:
            result[path] = hashlib.sha256(f.read()).digest()
    return result


def reformat(root, config, paths):
    paths = [path for path in paths
             if path.startswith(FORMATTED) or path.startswith(SOURCES) and NAMES_FILES.search(path)]
    if not paths:
        return
    run_hooks(root, config, ("check-llm-symbols",), paths)
    for _ in range(8):
        before = digests(root, paths)
        run_hooks(root, config, FIXERS, paths)
        after = digests(root, paths)
        paths = [path for path in paths if after[path] != before[path]]
        if not paths:
            return
    sys.exit(f"the formatters do not settle on {' '.join(paths[:5])}")


def reformat_all():
    files = [path for path in run("git", "ls-files", "-z").split("\0") if path.startswith((*SOURCES, *FORMATTED, "third_party/"))]
    if os.path.exists(MACROS):
        os.remove(MACROS)
        files.remove(MACROS)
    files = [path for path in files if os.path.isfile(path) and not os.path.islink(path)]
    moved = {path for path in files if renamed(path) != path}
    for path in files:
        if NAMES_FILES.search(path):
            old = read(path)
            new = converted(old, path, moved)
            if new != old:
                write(path, new)
    for path in moved:
        os.rename(path, renamed(path))
    reformat(os.getcwd(), CONFIG, [renamed(path) for path in files])


def changed_files(before, head):
    fields = run("git", "diff", "--raw", "-z", "--no-renames", "--abbrev=40", before, head).split("\0")
    for info, path in zip(fields[::2], fields[1::2]):
        old_mode, new_mode, old, new, _ = info[1:].split()
        yield path, (old_mode, old), (new_mode, new)


def version(tree, config, files, moved):
    run("git", "reset", "-q", "--hard", cwd=tree)
    old_names = {renamed(path): path for path, (mode, _) in files if mode.startswith("100")}
    names = "".join(path + "\0" for path in old_names)
    blocks = {path: block_of(read(os.path.join(tree, path))) for path in old_names
              if CPP.search(path) and os.path.isfile(os.path.join(tree, path))}
    index = "".join(f"{mode} {blob}\t{renamed(path)}\0" for path, (mode, blob) in files)
    run("git", "update-index", "-z", "--index-info", cwd=tree, data=index)
    run("git", "checkout-index", "-q", "-f", "-u", "-z", "--stdin", cwd=tree, data=names)
    for path, old_name in old_names.items():
        if NAMES_FILES.search(path):
            file = os.path.join(tree, path)
            write(file, converted(read(file), old_name, moved, blocks.get(path)))
    reformat(tree, config, list(old_names))
    if old_names:
        run("git", "add", "--pathspec-from-file=-", "--pathspec-file-nul", cwd=tree, data=names)
    return run("git", "write-tree", cwd=tree).strip()


def commit_tree(tree, *parents):
    who = ("-c", "user.name=merge_reformat", "-c", "user.email=merge_reformat@localhost")
    return run("git", *who, "commit-tree", tree, "-m", SCRIPT, *(arg for p in parents for arg in ("-p", p))).strip()


def three_way_merge(commit, before):
    changed = list(changed_files(before, "HEAD"))
    tracked = {path for revision in (before, "HEAD")
               for path in run("git", "ls-tree", "-r", "-z", "--name-only", revision).split("\0")}
    moved = {path for path in tracked if renamed(path) != path}
    with tempfile.TemporaryDirectory(prefix="merge-reformat-") as directory:
        tree = os.path.join(directory, "tree")
        config = os.path.join(directory, "config.yaml")
        run("git", "worktree", "add", "-q", "--detach", tree, commit)
        try:
            write(config, run("git", "show", f"{commit}:{CONFIG}"))
            base = commit_tree(version(tree, config, [(path, old) for path, old, _ in changed], moved))
            ours = commit_tree(version(tree, config, [(path, new) for path, _, new in changed], moved), base)
        finally:
            run("git", "worktree", "remove", "--force", tree)
    theirs = commit_tree(f"{commit}^{{tree}}", base)
    merged, *rest = run("git", "merge-tree", "--write-tree", "-z", ours, theirs, ok=(0, 1)).split("\0")
    return merged, rest[:rest.index("")] if "" in rest else rest


def merge(main_branch):
    if run("git", "status", "--porcelain", "--untracked-files=no", "--ignore-submodules"):
        sys.exit("commit your changes first")
    commit = run("git", "log", "--diff-filter=A", "--format=%H", main_branch, "--", SCRIPT).split()
    if not commit:
        sys.exit(f"{main_branch} has no {SCRIPT}: git fetch")
    commit = commit[-1]
    if is_ancestor(commit, "HEAD"):
        print("this branch has the reformat already")
        return 0
    before = run("git", "rev-parse", commit + "^").strip()
    if not is_ancestor(before, "HEAD"):
        result = subprocess.run(["git", "merge", "--no-edit", "-q", before])
        if result.returncode != 0:
            print(f"The branch conflicts with {main_branch} from before the reformat: "
                  "resolve that, commit, and run this again", file=sys.stderr)
            return 1
    merged, conflicts = three_way_merge(commit, before)
    run("git", "merge", "-q", "--no-commit", "--no-ff", "-s", "ours", commit)
    run("git", "read-tree", "-u", "--reset", merged)
    if conflicts:
        paths = sorted({entry.split("\t", 1)[1] for entry in conflicts})
        index = "".join(f"0 {'0' * 40}\t{path}\0" for path in paths) + "".join(entry + "\0" for entry in conflicts)
        run("git", "update-index", "-z", "--index-info", data=index)
        print("Resolve the conflicts and commit:", *paths, sep="\n  ", file=sys.stderr)
        return 1
    run("git", "commit", "-q", "--no-verify", "-m", f"Merge the reformat of the C++ code ({commit[:10]})")
    print(f"merged {commit[:10]}")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--all", action="store_true", help="change the whole tree in place")
    parser.add_argument("--main", default="origin/main", help="the branch that has the reformat")
    args = parser.parse_args()
    os.chdir(run("git", "rev-parse", "--show-toplevel").strip())
    if args.all:
        reformat_all()
        return 0
    return merge(args.main)


if __name__ == "__main__":
    sys.exit(main())
