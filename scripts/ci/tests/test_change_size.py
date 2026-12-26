import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

import change_size  # noqa: E402

IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
CODE = "int A();\nint B();\nint C();\nint D();\n"


def git(repo, *args):
    return subprocess.run(["git", *IDENTITY, "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout


def size_of(repo, before, after):
    git(repo, "init", "-q", "-b", "main")
    for branch, files in (("main", before), ("change", after)):
        for path, text in files.items():
            file = repo / path
            if text is None:
                file.unlink()
                continue
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(text if isinstance(text, bytes) else text.encode())
        git(repo, "add", "-A")
        git(repo, "commit", "-q", "-m", branch)
        if branch == "main":
            git(repo, "checkout", "-q", "-b", "change")
    return {kind: tuple(row.values()) for kind, row in change_size.change_size(repo, "main").items()}


def test_code_tests_docs_and_generated_files_are_counted_apart(tmp_path):
    before = {".gitattributes": "tables.hpp linguist-generated\ntests/lock linguist-generated\n", "tables.hpp": "1,\n",
              "tests/lock": "a\n"}
    after = {"tables.hpp": "1,\n2,\n3,\n", "tests/lock": "b\n", "iresearch/a.cpp": CODE, "tests/sqllogic/x.test": "SELECT 1;\n",
             "scripts/ci/tests/test_y.py": "y = 1\nz = 2\n", "docs/y.md": "# Title\n\nText\n", "CLAUDE.md": "Text\n"}
    assert size_of(tmp_path, before, after) == {
        "code": (1, 4, 0), "tests": (2, 3, 0), "docs": (2, 3, 0), "generated": (2, 3, 1)}


def test_comments_and_blank_lines_are_not_counted(tmp_path):
    before = {"a.cpp": CODE, "b.py": "x = 1\n", "c.sql": "SELECT 1;\n"}
    after = {"a.cpp": "// why\n\n/* a\n   b */\nint A();  // now\nint B();\nint C();\nint D();\n",
             "b.py": "#!/usr/bin/env python3\n# why\nx = 1\n\n\ny = 2\n", "c.sql": "-- why\nSELECT 1;\n",
             "d.hpp": '#pragma once\nconstexpr auto kGlob = "s3://bucket/*.parquet";\nint E();\n'}
    assert size_of(tmp_path, before, after)["code"] == (4, 4, 0)


def test_a_moved_file_counts_only_what_changed_in_it(tmp_path):
    before = {"a.cpp": CODE, "gone.cpp": CODE.replace("int", "char")}
    after = {"a.cpp": None, "b.cpp": CODE.replace("C()", "E()"), "gone.cpp": None}
    assert size_of(tmp_path, before, after)["code"] == (2, 1, 5)


def test_a_binary_file_has_no_lines(tmp_path):
    assert size_of(tmp_path, {"a.bin": b"\0a\n"}, {"a.bin": b"\0b\nc\n"})["code"] == (1, 0, 0)


def test_only_the_changes_since_the_branch_left_main_are_counted(tmp_path):
    size_of(tmp_path, {"a.cpp": CODE}, {"b.cpp": CODE})
    git(tmp_path, "checkout", "-q", "main")
    (tmp_path / "a.cpp").write_text("")
    git(tmp_path, "commit", "-q", "-a", "-m", "later")
    git(tmp_path, "checkout", "-q", "change")
    assert change_size.change_size(tmp_path, "main")["code"] == {"files": 1, "added": 4, "removed": 0}
