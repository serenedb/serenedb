import io
import json
import os
import shutil
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import clang_tidy


@pytest.fixture
def build(tmp_path, monkeypatch):
    build = tmp_path / "build"
    build.mkdir()
    (tmp_path / "server").mkdir()
    (tmp_path / ".clang-tidy").symlink_to(clang_tidy.ROOT / ".clang-tidy")
    (build / "compile_commands.json").write_text(json.dumps([
        {"directory": str(build), "file": str(source), "output": str(build / f"{source.name}.o"),
         "arguments": ["clang++", "-std=c++20", "-c", str(source)]}
        for source in (tmp_path / "server/file.cpp", build / "unity.cpp")]))
    monkeypatch.setattr(clang_tidy, "ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["clang_tidy.py", str(build)])
    monkeypatch.setenv("PATH", f"{build}:{os.environ['PATH']}")
    return build


def test_changed_lines_use_one_compiled_source_per_header_and_unity_member(build, capsys):
    diff = io.StringIO("""diff --git a/server/file.cpp b/server/file.cpp
+++ b/server/file.cpp
@@ -3 +3,2 @@
@@ -6,2 +6,0 @@
@@ -10 +9 @@
diff --git a/iresearch/a.hpp b/iresearch/a.hpp
+++ b/iresearch/a.hpp
@@ -2 +2 @@
diff --git a/server/b.cpp b/server/b.cpp
+++ b/server/b.cpp
@@ -0,0 +1,5 @@
diff --git a/server/mac.cpp b/server/mac.cpp
+++ b/server/mac.cpp
@@ -2 +2 @@
""")
    (build / "ninja").write_text(f"""#!/bin/sh
echo 'file.cpp.o: #deps 1, deps mtime 0 (STALE)
    ../iresearch/a.hpp
unity.cpp.o: #deps 2, deps mtime 1 (VALID)
    ../iresearch/a.hpp
    {build.parent}/server/b.cpp
file.cpp.o: #deps 1, deps mtime 1 (VALID)
    ../iresearch/a.hpp'
""")
    (build / "ninja").chmod(0o755)
    assert clang_tidy.translation_units(build, diff) == {
        str(build.parent / "server/file.cpp"): [{"name": "server/file.cpp", "lines": [[3, 4], [9, 9]]}],
        str(build / "unity.cpp"): [{"name": "iresearch/a.hpp", "lines": [[2, 2]]},
                                   {"name": "server/b.cpp", "lines": [[1, 5]]}]}
    assert capsys.readouterr().out == "No translation unit in this build for server/mac.cpp\n"


def test_deletions_metadata_and_third_party_code_need_no_build(tmp_path, monkeypatch):
    diff = io.StringIO("""diff --git a/server/file.cpp b/server/file.cpp
+++ b/server/file.cpp
@@ -1,2 +0,0 @@
diff --git a/server/config.json b/server/config.json
+++ b/server/config.json
@@ -1 +1 @@
diff --git a/third_party/a.cpp b/third_party/a.cpp
+++ b/third_party/a.cpp
@@ -1 +1 @@
""")
    monkeypatch.setattr(sys, "argv", ["clang_tidy.py", str(tmp_path)])
    monkeypatch.setattr(sys, "stdin", diff)
    assert clang_tidy.main() == 0


def test_missing_dependencies_are_an_error(build):
    (build / "ninja").write_text("#!/bin/sh\nexit 1\n")
    (build / "ninja").chmod(0o755)
    with pytest.raises(SystemExit, match="ninja -t deps failed"):
        clang_tidy.translation_units(build, io.StringIO("+++ b/server/file.hpp\n@@ -1 +1 @@\n"))


def test_tidy_fails_only_on_new_copies_and_missing_reserves(build, monkeypatch, capsys):
    if not (tidy := shutil.which("clang-tidy-23")):
        pytest.skip("needs clang-tidy 23")
    (build / "clang-tidy").symlink_to(tidy)
    (build.parent / "server/file.cpp").write_text("""namespace std {
template<class T> struct vector {
    void push_back(T);
    void reserve(unsigned);
};
}
struct Value {
    Value& operator=(const Value&);
    Value& operator=(Value&&);
};

void old(Value& out, Value v) { out = v; }
void copy(Value& out, Value v) { out = v; }
void grow(int n) { std::vector<int> v; for (int i = 0; i < n; ++i) v.push_back(i); }
""")
    monkeypatch.setattr(sys, "stdin", io.StringIO("+++ b/server/file.cpp\n@@ -0,0 +13,2 @@\n"))
    assert clang_tidy.main() == 1
    output = capsys.readouterr().out
    assert "performance-inefficient-vector-operation" in output
    assert "performance-use-std-move" in output
    assert "file.cpp:12:" not in output
    monkeypatch.setattr(sys, "stdin", io.StringIO("+++ b/server/file.cpp\n@@ -11 +11 @@\n"))
    assert clang_tidy.main() == 0
