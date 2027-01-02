import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts")]

import precompiled_headers  # noqa: E402

SERVER = "server/CMakeFiles/sereneserver.dir"
TESTS = "tests/server/CMakeFiles/serenedb-tests.dir"
PARTS = [f"server/part_{i}.hpp" for i in range(120)]


@pytest.fixture
def check(tmp_path, monkeypatch):
    def write(path, text):
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_text(text)

    def run(objects, headers=None, ninja="exec cat deps.txt"):
        for header, includes in (headers or {}).items():
            write(header, "#pragma once\n\n" + "".join(f'#include "{i}"\n' for i in includes))
        write("build/deps.txt", "".join(
            f"{name}: #deps {len(paths)}, deps mtime 1 ({'STALE' if 'stale' in name else 'VALID'})\n"
            + "".join(f"    {path}\n" for path in paths) + "\n" for name, paths in objects.items()))
        write("bin/ninja", f"#!/bin/sh\n{ninja}\n")
        (tmp_path / "bin" / "ninja").chmod(0o755)
        precompiled_headers.main()
        return (tmp_path / "warnings.txt").read_text()

    write("server/CMakeLists.txt", "add_library(sereneserver OBJECT)\nsdb_precompile_headers(\n    sereneserver\n"
                                   "    PRIVATE\n        <server/listed.hpp>\n)\n")
    write("tests/server/CMakeLists.txt", "sdb_precompile_headers(serenedb-tests REUSE_FROM sereneserver)\n")
    monkeypatch.setattr(precompiled_headers, "ROOT", tmp_path)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
    monkeypatch.setattr(sys, "argv", ["precompiled_headers.py", str(tmp_path / "build"),
                                      "--warnings", str(tmp_path / "warnings.txt")])
    return run


def objects(count, paths, directory=SERVER, name="file"):
    return {f"{directory}/{name}_{i}.cpp.o": [f"../{p}" for p in paths] for i in range(count)}


def test_a_list_that_brings_what_the_files_include_stays(check, capsys):
    files = objects(10, ["server/listed.hpp", "server/inner.hpp"])
    assert check(files, {"server/listed.hpp": ["server/inner.hpp"], "server/inner.hpp": []}) == ""
    assert capsys.readouterr().out == (
        "server/CMakeLists.txt: 10 files, the list covers 100% of what they include\n"
        "  100% of them include server/listed.hpp\n\nno list needs a change\n")


def test_the_header_that_includes_the_missing_ones_is_added_and_not_one_that_is_only_beside_it(check):
    files = {**objects(5, ["server/listed.hpp"]),
             **objects(5, ["server/listed.hpp", "server/big.hpp", "server/zz_beside.hpp", *PARTS], name="big")}
    headers = {"server/listed.hpp": [], "server/big.hpp": ["server/listed.hpp", *PARTS], "server/zz_beside.hpp": []}
    assert check(files, headers) == (
        "⚠ server/CMakeLists.txt: add server/big.hpp and remove server/listed.hpp: "
        "the list would cover 99% of what its files include instead of 2%\n")


def test_a_header_that_few_files_include_is_not_added(check):
    files = {**objects(9, ["server/listed.hpp"]), **objects(1, ["server/listed.hpp", "server/big.hpp", *PARTS], name="big")}
    assert check(files, {"server/big.hpp": PARTS}) == ""


def test_a_listed_header_that_hardly_any_file_includes_is_removed(check):
    files = {**objects(19, ["server/other.hpp"]), **objects(1, ["server/listed.hpp"], name="last")}
    assert check(files) == (
        "⚠ server/CMakeLists.txt: add server/other.hpp: the list would cover 95% of what its files include "
        "instead of 5%\n"
        "⚠ server/CMakeLists.txt: remove server/listed.hpp: only 5% of its files include it\n")


def test_the_files_that_reuse_a_list_count_for_it(check):
    files = {**objects(2, ["server/listed.hpp"]),
             **objects(8, ["server/listed.hpp", "tests/server/shared.hpp"], directory=TESTS)}
    assert check(files) == ("⚠ server/CMakeLists.txt: add tests/server/shared.hpp: the list would cover 100% of what "
                            "its files include instead of 56%\n")


def test_only_our_headers_in_current_objects_of_targets_with_a_list_count(check, tmp_path):
    absolute = str(tmp_path / "server" / "listed.hpp")
    others = ["/usr/include/stdio.h", "../third_party/absl/base.hpp", "server/generated.hpp", "../server/file.cpp"]
    files = {f"{SERVER}/file_{i}.cpp.o": [absolute, *others] for i in range(5)}
    files |= objects(9, ["server/other.hpp"], name="stale")
    files |= objects(9, ["server/other.hpp"], directory="server/CMakeFiles/another.dir")
    files |= objects(9, ["server/other.hpp"], directory="third_party/zstd/CMakeFiles/zstd.dir")
    assert check(files) == ""


def test_a_build_with_precompiled_headers_is_refused(check):
    files = {**objects(5, ["server/listed.hpp"]), f"{SERVER}/cmake_pch.hxx.pch": ["../server/listed.hpp"]}
    with pytest.raises(SystemExit, match="has precompiled headers"):
        check(files)


def test_a_build_that_cannot_be_read_is_an_error(check):
    with pytest.raises(SystemExit, match="no file of this build uses a list"):
        check(objects(5, ["server/listed.hpp"], directory="third_party/zstd/CMakeFiles/zstd.dir"))
    with pytest.raises(SystemExit, match="ninja -t deps failed"):
        check(objects(5, ["server/listed.hpp"]), ninja="exit 1")


def test_every_list_of_this_repository_is_read():
    paths = subprocess.run(["git", "grep", "-l", "sdb_precompile_headers(", "--", "*CMakeLists.txt"], cwd=ROOT,
                           capture_output=True, text=True, check=True).stdout.split()
    targets = {}
    lists = set()
    for path in paths:
        text = (ROOT / path).read_text()
        calls = precompiled_headers.CALL.findall(text)
        assert len(calls) == text.count("sdb_precompile_headers("), path
        for target, kind, rest in calls:
            targets[str(Path(path).parent), target] = [set()]
            lists.add(rest.strip() if kind == "REUSE_FROM" else target)
    parts = precompiled_headers.read_parts(targets, ROOT)
    assert len(parts) == len(lists)
    for part in parts:
        assert part.listed and all((ROOT / header).is_file() for header in part.listed), part.path
