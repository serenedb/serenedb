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


def test_overlay_tracks_dependency_updates(tmp_path, monkeypatch):
    root = "third_party/s2geometry/src"
    monkeypatch.setattr(ftlc, "ROOT", tmp_path)
    monkeypatch.setattr(ftlc, "COMPAT", tmp_path / "compat")
    monkeypatch.setattr(ftlc, "OVERLAY", tmp_path / "overlay")
    monkeypatch.setattr(ftlc, "OVERLAY_ROOTS", (root,))
    source = tmp_path / root
    source.mkdir(parents=True)
    header = source / "existing.h"
    header.write_text("before\n")
    patches = ftlc.COMPAT / "patches"
    patches.mkdir(parents=True)
    (patches / "test.patch").write_text(
        f"--- a/{root}/existing.h\n+++ b/{root}/existing.h\n@@ -1 +1 @@\n-before\n+after\n"
    )
    ftlc.run(["git", "init", "-q"], cwd=tmp_path)
    ftlc.run(["git", "add", root], cwd=tmp_path)
    ftlc.make_overlay()
    patched = ftlc.OVERLAY / root / "existing.h"
    assert patched.read_text() == "after\n"
    assert header.read_text() == "before\n"
    stamp = ftlc.OVERLAY / "stamp"
    modified = stamp.stat().st_mtime_ns
    assert ftlc.make_overlay() == {f"{root}/existing.h"}
    assert stamp.stat().st_mtime_ns == modified
    (source / "_fp_contract_restore.h").touch()
    ftlc.run(["git", "add", root], cwd=tmp_path)
    ftlc.make_overlay()
    assert (ftlc.OVERLAY / root / "_fp_contract_restore.h").is_file()
    header.write_text("before\nnew line\n")
    ftlc.make_overlay()
    assert patched.read_text() == "after\nnew line\n"
