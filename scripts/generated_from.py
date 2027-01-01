#!/usr/bin/env python3
"""What the committed generated files were made from.

A file that is too expensive for the build to generate lives in a directory
third_party/<name>-cmake, and GENERATED says which generator makes it.
third_party/generated_from.txt holds for each generator the commit or hash of
the upstream it reads, one hash of its scripts and one of all its files. A
generator writes its own entry when it has run:

    generated_from.record(__file__)

check() compares the entries with the tree without running a generator: it finds
an upstream that moved, a script that changed and a file edited afterwards.

Where people follow a README.md instead of running a generator, they write its
entry when they are done:

    scripts/generated_from.py third_party/jemalloc-cmake/README.md
"""

import argparse
import collections
import glob
import hashlib
import os
import subprocess

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RECORD = "third_party/generated_from.txt"
WRITTEN_BY_HAND = ("CMakeLists.txt", "README.md")

Generated = collections.namedtuple("Generated", "files helpers upstream", defaults=((), None))
ICU = "third_party/icu-cmake/iresearch/utils/icu"
ICU_HELPERS = ("scripts/icu/generator.py", "scripts/icu/icu_data.py", "scripts/icu/unicode_inputs.py")
GENERATED = {
    "scripts/generate_coordinate_systems.py": Generated(["third_party/proj-cmake"]),
    "scripts/generate_pg_catalog.py":
        Generated(["third_party/postgres-cmake"], ["scripts/pg_catalog"], "third_party/postgres"),
    "scripts/generate_tpch_text_checkpoints.py":
        Generated(["third_party/dbgen-cmake"], upstream="third_party/dbgen/include/dbgen/dists_dss.h"),
    "scripts/generate_unicode_tables.py":
        Generated([f"{ICU}/segment", f"{ICU}/utf8_case_tables.hpp", f"{ICU}/utf8_character_tables.hpp",
                   f"{ICU}/utf8_grapheme_tables.hpp"]),
    "scripts/icu/generate_collation_data.py": Generated([f"{ICU}/collation"], ICU_HELPERS),
    "scripts/icu/generate_collation_tests.py":
        Generated(["tests/sqllogic/any/duck/collate/collation_tailorings.test_slow"],
                  [*ICU_HELPERS, "scripts/icu/generate_collation_data.py"], f"{ICU}/collation/data.cpp"),
    "scripts/icu/generate_property_data.py": Generated([f"{ICU}/property_data.cpp"], ICU_HELPERS),
    "scripts/icu/generate_text_data.py":
        Generated([f"{ICU}/data.cpp", f"{ICU}/text_tables.hpp"], ICU_HELPERS, f"{ICU}/collation/data.cpp"),
    "scripts/icu/update_tz_data.py":
        Generated([f"{ICU}/datetime"], ["scripts/icu/generate_tz_data.py", "scripts/icu/generator.py"]),
    "scripts/update_openssl.py": Generated(["third_party/openssl-cmake"], upstream="third_party/openssl"),
    "third_party/jemalloc-cmake/README.md": Generated(["third_party/jemalloc-cmake"], upstream="third_party/jemalloc"),
}


def files_of(paths):
    found = set()
    for path in paths:
        full = os.path.join(ROOT, path)
        found.update([path] if not os.path.isdir(full) else
                     (os.path.relpath(name, ROOT).replace(os.sep, "/")
                      for name in glob.glob(f"{full}/**", recursive=True) if os.path.isfile(name)))
    return sorted(path for path in found
                  if os.path.basename(path) not in WRITTEN_BY_HAND and "__pycache__" not in path)


def hash_of(paths):
    digest = hashlib.sha256()
    for path in paths:
        full = os.path.join(ROOT, path)
        content = None
        if os.path.exists(full):
            with open(full, "rb") as f:
                content = hashlib.sha256(f.read()).hexdigest()
        digest.update(f"{path} {content}\n".encode())
    return digest.hexdigest()[:16]


def upstream_of(path):
    full = os.path.join(ROOT, path)
    if os.path.isfile(full):
        return hash_of([path])
    if os.path.exists(os.path.join(full, ".git")):
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=full, check=True, capture_output=True,
                              text=True).stdout.strip()
    return subprocess.run(["git", "ls-files", "--stage", path], cwd=ROOT, check=True, capture_output=True,
                          text=True).stdout.split()[1]


def entry_of(generator):
    files, helpers, upstream = GENERATED[generator]
    entry = {"upstream": upstream_of(upstream)} if upstream else {}
    return {**entry, "scripts": hash_of([generator, *files_of(helpers)]), "files": hash_of(files_of(files))}


def read():
    entries = {}
    if os.path.exists(os.path.join(ROOT, RECORD)):
        with open(os.path.join(ROOT, RECORD), encoding="utf-8") as f:
            for line in f:
                if line.startswith(" "):
                    entry.update([line.split()])
                elif line.strip():
                    entry = entries[line.strip()] = {}
    return entries


def record(generator):
    generator = os.path.relpath(os.path.abspath(generator), ROOT).replace(os.sep, "/")
    entries = {**read(), generator: entry_of(generator)}
    with open(os.path.join(ROOT, RECORD), "w", encoding="utf-8") as f:
        f.write("\n".join(f"{name}\n" + "".join(f"  {key:8} {value}\n" for key, value in entry.items())
                          for name, entry in sorted(entries.items()) if name in GENERATED))


def check():
    problems = []
    recorded = read()
    for generator, generated in GENERATED.items():
        known = recorded.get(generator, {})
        changed = [key for key, value in entry_of(generator).items() if known.get(key) != value]
        if changed:
            problems.append(f"{generator}: {' and '.join(changed)} changed since it made {' '.join(generated.files)}: "
                            f"{'run' if generator.endswith('.py') else 'follow'} it again")
    made = {path for generated in GENERATED.values() for path in files_of(generated.files)}
    committed = files_of(os.path.relpath(path, ROOT) for path in glob.glob(f"{ROOT}/third_party/*-cmake"))
    problems += [f"{path}: GENERATED in scripts/generated_from.py has no generator for it"
                 for path in committed if path not in made]
    return problems


def main():
    parser = argparse.ArgumentParser(description="Writes the entry of a README.md that says how to generate files")
    parser.add_argument("readme", choices=[name for name in GENERATED if name.endswith(".md")])
    record(os.path.join(ROOT, parser.parse_args().readme))


if __name__ == "__main__":
    main()
