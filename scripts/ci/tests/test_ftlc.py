import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import ftlc


def unit(file, option="-DVALUE=1"):
    path = str(ftlc.ROOT / file)
    return {"file": path, "command": f"clang {option} -Wall -O3 -o {file}.o -c {path}"}


def test_source_groups_keep_file_order_and_language_flags():
    entries = [unit("a.cpp"), unit("b.cc"), unit("c.c"), unit("d.cpp", "-DVALUE=2"), unit("e.cpp")]
    files = {"b.cc"}
    defines = ["-DSERVER"]
    groups = list(ftlc.source_groups(entries, files, defines, "-O0"))
    assert len(groups) == 5
    assert groups[0][-2:] == [entries[0]["file"], str(ftlc.OVERLAY / "b.cc")]
    assert groups[0][1:-1] == ftlc.convert(entries[0], files, defines)
    for group, entry in zip(groups[1:4], entries[2:], strict=True):
        assert group[1:] == ftlc.convert(entry, files, defines)
    assert all(group[0] == "-O0" and "-Wall" not in group and "-O3" not in group for group in groups)
    assert ["-DSERVER" in group for group in groups] == [True, False, True, True, False]
    assert "-DVALUE=2" in groups[2]
    assert groups[-1][-1] == str(ftlc.COMPAT / "compat.c")


def test_unrecognized_command_is_rejected():
    with pytest.raises(ValueError, match="unexpected CMake compile command"):
        ftlc.group_key({"command": "clang -c broken.cpp"})
