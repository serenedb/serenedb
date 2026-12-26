import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "merge_reformat.py"
CONFIG = """repos:
  - repo: local
    hooks:
      - id: check-llm-symbols
      - id: clang-format
      - id: check-disclaimer
"""
FORMATTER = """#!{python}
import os
import sys

args = sys.argv[1:]
assert args[0] == "run" and os.path.exists(args[args.index("--config") + 1])
if os.environ.get("LOCK") and not os.path.exists(os.environ["LOCK"]):
    open(os.environ["LOCK"], "w").close()
    sys.exit("An unexpected error has occurred: OperationalError: database is locked")
skipped = os.environ["SKIP"].split(",")
assert "check-disclaimer" in skipped
for path in args[args.index("--files") + 1:]:
    with open(path) as f:
        text = f.read()
    if "check-llm-symbols" not in skipped:
        text = text.replace("\\u2014", "--")
    if "clang-format" not in skipped:
        text = text.replace("\\t", "  ").replace(" &x", "& x")
    with open(path, "w") as f:
        f.write(text)
"""
BIG = "".join(f"\tint line{i} = {i};\n" for i in range(40))
BORDER = "/" * 80
LICENSE = f"{BORDER}\n/// DISCLAIMER\n///\n/// Copyright 2026 Somebody\n{BORDER}\n"
BANNER = """//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/old.hpp
//
// Description: Old things
//===----------------------------------------------------------------------===//

"""


class Repo:
    def __init__(self, path, env):
        self.path = path
        self.env = env

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.path, env=self.env, check=True, capture_output=True,
                              text=True).stdout

    def write(self, name, text):
        (self.path / name).parent.mkdir(parents=True, exist_ok=True)
        (self.path / name).write_text(text)

    def read(self, name):
        return (self.path / name).read_text()

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)

    def script(self, *args):
        return subprocess.run([sys.executable, "-", *args], cwd=self.path, env=self.env, input=SCRIPT.read_text(),
                              capture_output=True, text=True)


@pytest.fixture()
def repo(tmp_path):
    tools = tmp_path / "bin"
    tools.mkdir()
    (tools / "pre-commit").write_text(FORMATTER.format(python=sys.executable))
    (tools / "pre-commit").chmod(0o755)
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(PATH=f"{tools}:{env['PATH']}", HOME=str(tmp_path), GIT_CONFIG_NOSYSTEM="1",
               GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
    path = tmp_path / "repo"
    path.mkdir()
    repo = Repo(path, env)
    repo.git("init", "-q", "-b", "main")
    repo.write(".pre-commit-config.yaml", CONFIG)
    repo.write("iresearch/big.cpp", BIG)
    repo.write("iresearch/ref.hpp", "//\tkeep \u2014\there\nint f(int &x);\n" + BIG)
    repo.write("iresearch/gone.cpp", BIG)
    repo.write("iresearch/icu/icu-list-range.hpp", "#pragma once\n" + BIG)
    repo.write("iresearch/common/winapi.hpp", "#define DUCKDB_API\n#define duckdb_fmt fmt\n#define duckdb_zstd\n")
    repo.write("iresearch/old.hpp", BANNER + "#pragma once\n\n" + BIG)
    repo.write("server/catalog/kind.h", "#pragma once\n" + BIG)
    repo.write("server/search/list_ingest.tpp", '#include "kind.h"\n')
    repo.write("server/user.cpp", '#include "iresearch/icu/icu-list-range.hpp"\n#include "catalog/kind.h"\n'
                                  '#include <stdio.h>\n#include "search/list_ingest.tpp"\n')
    repo.commit("before")
    repo.git("branch", "topic")
    repo.write("later.md", "later\n")
    repo.commit("later")
    return repo


def reformat_main(repo):
    repo.write("iresearch/old.hpp", LICENSE + "\n#pragma once\n\n// Old things\n\n" + BIG)
    repo.write("iresearch/big.cpp", repo.read("iresearch/big.cpp").replace("line30 = 30", "line30 = 300"))
    repo.write("scripts/merge_reformat.py", SCRIPT.read_text())
    assert repo.script("--all").returncode == 0
    repo.commit("the reformat")
    repo.git("checkout", "-q", "topic")


def test_all_changes_the_whole_tree(repo):
    repo.write("server/tabs.h", "\tint x;\n")
    repo.write("tests/drivers/c/client.h", "\tint x;\n")
    repo.write("tests/x.test", "\tselect 1\n")
    repo.write("third_party/dbgen/dbgen.cpp", '#include "catalog/kind.h"\n\tint x;\n')
    repo.write("third_party/dbgen/kind.h", "\tint x;\n")
    repo.write("iresearch/macros.cpp", '#include "iresearch/common/winapi.hpp"\n#include <a.h>\n'
                                       'DUCKDB_API static void A();\nDUCKDB_API\nvoid B(duckdb_fmt::memory_buffer);\n'
                                       'int C = duckdb_zstd::ZSTD_x();\n')
    repo.git("add", "-A")
    assert repo.script("--all").returncode == 0
    assert repo.read("iresearch/ref.hpp").startswith("// keep --  here\nint f(int& x);\n  int line0")
    assert repo.read("server/tabs.hpp") == "  int x;\n"
    assert repo.read("tests/drivers/c/client.h") == "  int x;\n"
    assert repo.read("tests/x.test") == "\tselect 1\n"
    assert repo.read("third_party/dbgen/dbgen.cpp") == '#include "catalog/kind.hpp"\n\tint x;\n'
    assert repo.read("third_party/dbgen/kind.h") == "\tint x;\n"
    assert repo.read("server/user.cpp") == ('#include "iresearch/icu/icu_list_range.hpp"\n#include "catalog/kind.hpp"\n'
                                            '#include <stdio.h>\n#include "search/list_ingest_impl.hpp"\n')
    assert repo.read("iresearch/macros.cpp") == ("#include <a.h>\nstatic void A();\nvoid B(fmt::memory_buffer);\n"
                                                 "int C = ZSTD_x();\n")
    assert not (repo.path / "iresearch/common/winapi.hpp").exists()
    assert not (repo.path / "server/catalog/kind.h").exists()


def test_a_branch_merges_without_conflicts(repo):
    repo.git("checkout", "-q", "topic")
    repo.write("iresearch/big.cpp", BIG.replace("line3 = 3", "line3 = 33"))
    repo.write("iresearch/new.cpp", '#include "iresearch/icu/icu-list-range.hpp"\n\tDUCKDB_API int fresh;\n')
    repo.write("server/catalog/added.h", '#include "kind.h"\n')
    repo.write("server/catalog/kind.h", "#pragma once\n" + BIG.replace("line6 = 6", "line6 = 66"))
    repo.write("server/late.cpp", '#include "catalog/added.h"\n')
    repo.write("iresearch/old.hpp", BANNER + "#pragma once\n\n" + BIG.replace("line8 = 8", "line8 = 88"))
    repo.write("iresearch/icu/icu-list-range.hpp", "#pragma once\n" + BIG.replace("line5 = 5", "line5 = 55"))
    repo.git("rm", "-q", "iresearch/gone.cpp")
    repo.commit("edit")
    repo.git("checkout", "-q", "main")
    reformat_main(repo)
    result = repo.script("--main", "main")
    assert result.returncode == 0, result.stderr
    big = repo.read("iresearch/big.cpp")
    assert "  int line3 = 33;\n" in big and "  int line30 = 300;\n" in big and "\t" not in big
    assert repo.read("iresearch/new.cpp") == '#include "iresearch/icu/icu_list_range.hpp"\n  int fresh;\n'
    assert "  int line5 = 55;\n" in repo.read("iresearch/icu/icu_list_range.hpp")
    assert not (repo.path / "iresearch/icu/icu-list-range.hpp").exists()
    assert "  int line6 = 66;\n" in repo.read("server/catalog/kind.hpp")
    assert repo.read("server/catalog/added.hpp") == '#include "kind.hpp"\n'
    assert repo.read("server/late.cpp") == '#include "catalog/added.hpp"\n'
    old = repo.read("iresearch/old.hpp")
    assert old.startswith(LICENSE + "\n#pragma once\n\n// Old things\n\n  int line0") and "  int line8 = 88;\n" in old
    assert not (repo.path / "iresearch/gone.cpp").exists()
    assert repo.read("later.md") == "later\n"
    assert repo.git("status", "--porcelain") == ""
    assert repo.git("rev-parse", "HEAD^2") == repo.git("rev-parse", "main")
    assert repo.git("worktree", "list").count("\n") == 1
    assert repo.script("--main", "main").stdout == "this branch has the reformat already\n"


def test_a_change_to_the_same_code_conflicts(repo):
    repo.git("checkout", "-q", "topic")
    repo.write("iresearch/big.cpp", BIG.replace("line30 = 30", "line30 = 31").replace("line3 = 3;", "line3 = 33;"))
    repo.commit("edit")
    repo.git("checkout", "-q", "main")
    reformat_main(repo)
    result = repo.script("--main", "main")
    assert result.returncode == 1
    assert "iresearch/big.cpp" in result.stderr
    big = repo.read("iresearch/big.cpp")
    assert big.count("<<<<<<<") == 1 and "int line30 = 31;" in big and "  int line3 = 33;\n" in big
    assert repo.git("diff", "--name-only", "--diff-filter=U") == "iresearch/big.cpp\n"
    repo.write("iresearch/big.cpp", "resolved\n")
    repo.commit("merge")
    assert repo.git("rev-parse", "HEAD^2") == repo.git("rev-parse", "main")


def test_a_conflict_with_main_before_the_reformat_comes_first(repo):
    repo.write("iresearch/big.cpp", BIG.replace("line7 = 7", "line7 = 70"))
    repo.commit("main changes it")
    repo.git("checkout", "-q", "topic")
    repo.write("iresearch/big.cpp", BIG.replace("line7 = 7", "line7 = 71"))
    repo.commit("the branch too")
    repo.git("checkout", "-q", "main")
    reformat_main(repo)
    result = repo.script("--main", "main")
    assert result.returncode == 1
    assert "from before the reformat" in result.stderr
    repo.write("iresearch/big.cpp", BIG.replace("line7 = 7", "line7 = 71"))
    repo.commit("resolved")
    assert repo.script("--main", "main").returncode == 0
    assert "  int line7 = 71;\n" in repo.read("iresearch/big.cpp")


def test_a_locked_cache_is_waited_for(repo, tmp_path):
    repo.env["LOCK"] = str(tmp_path / "locked")
    assert repo.script("--all").returncode == 0
    assert (tmp_path / "locked").exists()
    assert repo.read("iresearch/big.cpp").startswith("  int line0")


def test_uncommitted_changes_and_a_missing_reformat_stop_it(repo):
    assert "has no scripts/merge_reformat.py" in repo.script("--main", "main").stderr
    repo.write("later.md", "changed\n")
    assert "commit your changes first" in repo.script("--main", "main").stderr
