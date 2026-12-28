import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "layout" / "move.py"
FILES = {
    "iresearch/common/text.hpp": "#pragma once\nint Text();\n",
    "iresearch/common/text.cpp": '#include <iresearch/common/text.hpp>\n\nint Text() { return 1; }\n',
    "iresearch/a/functions.json": '[{"name": "b"}]',
    "iresearch/b/functions.json": '[{"name": "a"}]',
    "iresearch/old/unused.cpp": "int unused;\n",
    "server/CMakeLists.txt": "add_library(server STATIC)\nadd_subdirectory(pg)\nadd_subdirectory(session)\n",
    "server/pg/CMakeLists.txt": "target_sources(\n    server\n    PRIVATE\n        client.cpp\n        writer.cpp\n)\n\n"
                                "sdb_unity_sources(\n    server\n    pg\n    lexer.cpp\n    parser.cpp\n)\n",
    "server/pg/pg_names.h": "#pragma once\n",
    "server/pg/client.cpp": '#include "pg/pg_names.h"\n#include <iresearch/common/text.hpp>\n\nint client = 1;  // unformatted\n\n\n\nint last = 1;\n',
    "server/pg/lexer.cpp": "int lexer;\n",
    "server/pg/parser.cpp": "int parser;\n",
    "server/pg/writer.cpp": '#include "pg_names.h"\n',
    "server/session/CMakeLists.txt": "target_sources(\n    server\n    PRIVATE\n        backend.cpp\n        session.cpp\n)\n",
    "server/session/backend.cpp": "int backend;\n",
    "server/session/session.cpp": "int session;\n",
    "tests/server/pg/client_tests.cpp": '#include "pg/pg_names.h"\n',
    "docs/names.md": "Names are in `server/pg/pg_names.h`, clients in `server/pg/`.\n",
}
ALL = """# comments are left out
? iresearch/**                   each file here gets a place
iresearch/common/**              iresearch/utils/**
= iresearch/b/functions.json     iresearch/utils/functions.json
iresearch/a/functions.json       iresearch/utils/functions.json
! iresearch/old/*                nothing includes it
~ iresearch/made/*_functions     iresearch/utils/made/@1
server/pg/*                      server/session/*
! server/pg/CMakeLists.txt       its directory is gone
server/pg/pg_names               server/catalog/names
tests/server/pg/*                tests/server/session/*
"""
FEW = "server/pg/{client,lexer}  server/session/*\n"
FORMATTER = f"""#!{sys.executable}
import sys
assert sys.argv[1] == "run" and sys.argv[2] in ("clang-format", "gersemi") and sys.argv[3] == "--files"
for path in sys.argv[4:]:
    with open(path) as f:
        text = f.read()
    with open(path, "w") as f:
        f.write(text.replace("  // unformatted", ""))
"""


class Repo:
    def __init__(self, path, tools):
        self.path = path
        self.env = {**os.environ, "PATH": f"{tools}:{os.environ['PATH']}", "GIT_CONFIG_GLOBAL": os.devnull,
                    **{f"GIT_{who}_{what}": f"test{at}" for who in ("AUTHOR", "COMMITTER") for what, at in (("NAME", ""), ("EMAIL", "@example.com"))}}

    def git(self, *args, check=True):
        return subprocess.run(["git", *args], cwd=self.path, check=check, capture_output=True, text=True, env=self.env).stdout

    def write(self, files):
        for name, text in files.items():
            (self.path / name).parent.mkdir(parents=True, exist_ok=True)
            (self.path / name).write_text(text)

    def commit(self, message, files=None):
        self.write(files or {})
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)

    def edit(self, name, old, new):
        text = (self.path / name).read_text()
        assert old in text
        self.write({name: text.replace(old, new)})

    def files(self):
        return {name: (self.path / name).read_text() for name in self.git("ls-files").split("\n")
                if name and not name.startswith("scripts/layout/")}

    def move(self, *args):
        return subprocess.run([sys.executable, "-", *args], cwd=self.path, input=SCRIPT.read_text(), capture_output=True,
                              text=True, env=self.env)

    def moved(self, name, rules):
        self.write({f"scripts/layout/moves/{name}.txt": rules})
        done = self.move("apply", f"scripts/layout/moves/{name}.txt")
        assert done.returncode == 0, done.stdout + done.stderr
        self.git("commit", "-q", "-m", name)
        assert not self.git("status", "--porcelain")
        return done.stdout


@pytest.fixture()
def repo(tmp_path):
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "pre-commit").write_text(FORMATTER)
    (tools / "pre-commit").chmod(stat.S_IRWXU)
    repo = Repo(tmp_path / "repo", tools)
    repo.path.mkdir()
    repo.git("init", "-q", "-b", "main")
    repo.commit("before", FILES)
    repo.git("branch", "work")
    return repo


def test_apply_moves_the_files_and_points_everything_at_their_new_places(repo):
    out = repo.moved("all", ALL)
    assert "These places are gone. Point them somewhere by hand:\n  docs/names.md:1: server/pg\n" in out
    assert repo.files() == {
        "iresearch/utils/text.hpp": FILES["iresearch/common/text.hpp"],
        "iresearch/utils/text.cpp": '#include "iresearch/utils/text.hpp"\n\nint Text() { return 1; }\n',
        "iresearch/utils/functions.json": '[\n    {\n        "name": "a"\n    },\n    {\n        "name": "b"\n    }\n]\n',
        "server/CMakeLists.txt": FILES["server/CMakeLists.txt"],
        "server/catalog/names.hpp": FILES["server/pg/pg_names.h"],
        "server/session/CMakeLists.txt": FILES["server/session/CMakeLists.txt"],
        "server/session/backend.cpp": FILES["server/session/backend.cpp"],
        "server/session/client.cpp": '#include "server/catalog/names.hpp"\n#include "iresearch/utils/text.hpp"\n\n'
                                     "int client = 1;\n\n\n\nint last = 1;\n",
        "server/session/lexer.cpp": FILES["server/pg/lexer.cpp"],
        "server/session/parser.cpp": FILES["server/pg/parser.cpp"],
        "server/session/session.cpp": FILES["server/session/session.cpp"],
        "server/session/writer.cpp": '#include "server/catalog/names.hpp"\n',
        "tests/server/session/client_test.cpp": '#include "server/catalog/names.hpp"\n',
        "docs/names.md": "Names are in `server/catalog/names.hpp`, clients in `server/pg/`.\n",
    }


def test_what_no_rule_names_stays_and_the_lists_follow(repo):
    repo.moved("few", FEW)
    files = repo.files()
    assert files.keys() == {name.replace("pg/client.", "session/client.").replace("pg/lexer.", "session/lexer.") for name in FILES}
    assert files["server/session/client.cpp"].startswith('#include "server/pg/pg_names.h"\n#include <iresearch/common/text.hpp>\n')
    assert files["server/pg/writer.cpp"] == FILES["server/pg/writer.cpp"]
    assert files["server/pg/CMakeLists.txt"] == ("target_sources(\n    server\n    PRIVATE\n        writer.cpp\n)\n\n"
                                                 "sdb_unity_sources(\n    server\n    pg\n    parser.cpp\n)\n")
    assert files["server/session/CMakeLists.txt"] == (
        "target_sources(\n    server\n    PRIVATE\n        backend.cpp\n        client.cpp\n        lexer.cpp\n        session.cpp\n)\n")


def test_several_maps_work_one_after_another(repo):
    repo.commit("a user of generated code", {"server/pg/parser.cpp": '#include "iresearch/made/some_functions.hpp"\n'})
    first, second = (f"scripts/layout/moves/{n}.txt" for n in (1, 2))
    repo.write({first: ALL, second: "server/session/{client,lexer}  server/wire/*\n~ iresearch/utils/made/*  iresearch/made/*\n"
                                    "! server/session/writer  nothing includes it\n"})
    done = repo.move("apply", second, first)
    assert done.returncode == 0, done.stdout + done.stderr
    repo.git("commit", "-q", "-m", "moved")
    files = repo.files()
    assert files["server/wire/client.cpp"].startswith('#include "server/catalog/names.hpp"\n#include "iresearch/utils/text.hpp"\n')
    assert files["server/session/parser.cpp"] == '#include "iresearch/made/some.hpp"\n'
    assert not {"server/session/client.cpp", "server/session/writer.cpp"} & files.keys()
    assert repo.move("where", "server/pg/client.cpp").stdout == "server/pg/client.cpp -> server/wire/client.cpp\n"
    repo.git("checkout", "-q", "work")
    repo.edit("server/pg/client.cpp", "client = 1", "client = 2")
    repo.commit("work")
    files, out = merged(repo)
    assert "int client = 2;\n" in files["server/wire/client.cpp"]


def test_a_source_that_moves_within_a_list_stays_in_its_group(repo):
    repo.moved("syntax", "server/pg/{lexer,parser}  server/pg/syntax/*\nserver/pg/writer  server/pg/copy\n")
    assert repo.files()["server/pg/CMakeLists.txt"] == (
        "target_sources(\n    server\n    PRIVATE\n        client.cpp\n        copy.cpp\n)\n\n"
        "sdb_unity_sources(\n    server\n    pg\n    syntax/lexer.cpp\n    syntax/parser.cpp\n)\n")


def test_a_directory_that_moves_whole_takes_its_mentions_along(repo):
    repo.commit("paths", {"docs/paths.md": "one: `server/pg/`\ntwo: `server/pg/client*.cpp`, `server/pg/gone.cpp`, `server/session`\n"})
    out = repo.moved("wire", "server/pg/**  server/wire/pg/**\n")
    assert repo.files()["docs/paths.md"] == "one: `server/wire/pg/`\ntwo: `server/wire/pg/client*.cpp`, `server/wire/pg/gone.cpp`, `server/session`\n"
    assert repo.files()["server/wire/pg/CMakeLists.txt"] == FILES["server/pg/CMakeLists.txt"]
    assert "gone" not in out
    assert not (repo.path / "server/pg").exists()


def test_who_included_a_header_of_includes_includes_those(repo):
    repo.commit("an umbrella", {"server/pg/all.hpp": '#pragma once\n\n#include "pg/pg_names.h"\n#include <iresearch/common/text.hpp>\n',
                                "server/session/session.hpp": '#pragma once\n\n#include "pg/all.hpp"\n#include <vector>\n'})
    repo.moved("spread", "+ server/pg/all  server/session/session\nserver/pg/pg_names  server/catalog/names\n")
    files = repo.files()
    assert "server/pg/all.hpp" not in files
    assert files["server/session/session.hpp"] == (
        '#pragma once\n\n#include "server/catalog/names.hpp"\n#include <iresearch/common/text.hpp>\n#include <vector>\n')


def test_a_path_made_of_pieces_is_reported(repo):
    repo.commit("a script", {"scripts/gen.py": 'A = join(ROOT, "server", "pg", "client.cpp")\nB = ROOT / "server" / "session"\nC = join(ROOT, "server",\n         "pg")\n'})
    out = repo.moved("wire", "server/pg/**  server/wire/pg/**\n")
    assert "  scripts/gen.py:1: server/pg/client.cpp\n  scripts/gen.py:3: server/pg\n" in out
    assert "gen.py:2" not in out


def test_a_command_that_loses_its_source_is_reported(repo):
    repo.edit("server/pg/CMakeLists.txt", "\n\n", "\n\nset_source_files_properties(client.cpp PROPERTIES COMPILE_OPTIONS -O3)\n\n")
    repo.commit("an option")
    out = repo.moved("few", FEW)
    assert "server/pg/CMakeLists.txt: set_source_files_properties(client.cpp ...)" in out
    assert "set_source" not in repo.files()["server/pg/CMakeLists.txt"]


@pytest.mark.parametrize("rule, problem", [
    ("server/pg/client  server/catalog/names", "two files for server/catalog/names.cpp"),
    ("server/pg/client  server/session/backend", "two files for server/session/backend.cpp"),
    ("server/query/*  server/session/*", "decides nothing: server/query/*"),
    ("! server/pg/pg_names  nothing needs it", "dropped but included: server/pg/pg_names.h"),
    ("? server/pg/client  it is new", "needs a rule of its own: server/pg/client.cpp"),
    ("server/pg/writer  server/session/session_writer\nserver/pg/writ*  server/session/session_writ*",
     "repeats its directory, and no rule names that file: server/session/session_writer.cpp"),
])
def test_check_says_what_is_wrong_with_the_map(repo, rule, problem):
    if "names" in rule.split()[-1]:
        repo.commit("names", {"server/pg/pg_names.cpp": ""})
    repo.write({"scripts/layout/moves/all.txt": f"{ALL}{rule}\n"})
    done = repo.move("check", "scripts/layout/moves/all.txt")
    assert done.returncode == 1
    assert problem in done.stdout


WORK = {
    "server/pg/client.cpp": FILES["server/pg/client.cpp"].replace("client = 1", "client = 2"),
    "server/pg/reader.cpp": '#include "pg/pg_names.h"\n\nint reader;  // unformatted\n',
    "server/new/thing.cpp": "int thing;\n",
    "iresearch/new/thing.cpp": "int thing;\n",
    "iresearch/b/functions.json": '[{"name": "a"}, {"name": "c"}]',
    "iresearch/old/unused.cpp": "int unused = 1;\n",
    "docs/crlf.txt": "one\r\n",
}


def work(repo):
    repo.git("checkout", "-q", "work")
    repo.write(WORK)
    repo.edit("server/pg/CMakeLists.txt", "        writer.cpp\n", "        reader.cpp\n        writer.cpp\n")
    repo.edit("server/pg/CMakeLists.txt", "    lexer.cpp\n", "")
    (repo.path / "server/pg/lexer.cpp").unlink()
    (repo.path / "tests/server/pg/client_tests.cpp").unlink()
    (repo.path / "docs/crlf.txt").write_bytes(b"one\r\n")
    repo.commit("work")


def merged(repo):
    done = repo.move("merge", "main")
    assert done.returncode == 0, done.stdout + done.stderr
    repo.git("merge", "-q", "--no-edit", "main")
    assert not repo.git("status", "--porcelain")
    return repo.files(), done.stdout


def check_work(repo, files, out):
    assert "iresearch/new/thing.cpp: the map wants a rule" in out
    assert "iresearch/old/unused.cpp: it is gone" in out
    assert files["server/session/client.cpp"].endswith("int client = 2;\n\n\n\nint last = 2;\n")
    assert files["server/session/reader.cpp"] == '#include "server/catalog/names.hpp"\n\nint reader;\n'
    assert files["server/new/thing.cpp"] == "int thing;\n"
    assert files["iresearch/utils/functions.json"].count("name") == 3
    assert (repo.path / "docs/crlf.txt").read_bytes() == b"one\r\n"
    assert not {"server/pg/client.cpp", "server/session/lexer.cpp", "tests/server/session/client_test.cpp", "iresearch/old/unused.cpp"} & files.keys()
    assert "already" in repo.move("merge", "main").stdout


def test_a_branch_from_before_a_move_merges_without_conflicts(repo):
    repo.moved("all", ALL)
    repo.edit("server/session/client.cpp", "last = 1", "last = 2")
    repo.commit("main goes on")
    work(repo)
    files, out = merged(repo)
    check_work(repo, files, out)
    assert "server/session/reader.cpp: add it to a CMake list" not in out


def test_a_branch_merges_over_a_squashed_pr_with_a_move(repo):
    repo.write({"scripts/layout/moves/all.txt": ALL})
    assert repo.move("apply", "scripts/layout/moves/all.txt").returncode == 0
    repo.edit("server/session/client.cpp", "last = 1", "last = 2")
    repo.edit("server/session/CMakeLists.txt", "        session.cpp\n", "        client.cpp\n        lexer.cpp\n        parser.cpp\n        session.cpp\n        writer.cpp\n")
    repo.git("mv", "server/session/parser.cpp", "server/session/grammar.cpp")
    repo.edit("server/session/CMakeLists.txt", "parser.cpp", "grammar.cpp")
    repo.commit("squashed", {"server/session/README.md": "sessions\n"})
    work(repo)
    repo.edit("server/pg/parser.cpp", "int parser;", "int parser;\nint more;")
    repo.commit("more work")
    files, out = merged(repo)
    check_work(repo, files, out)
    assert files["server/session/README.md"] == "sessions\n"
    assert files["server/session/grammar.cpp"] == "int parser;\nint more;\n"
    assert files["server/session/CMakeLists.txt"] == (
        "target_sources(\n    server\n    PRIVATE\n" + "".join(
            f"        {name}.cpp\n" for name in ("backend", "client", "grammar", "reader", "session", "writer")) + ")\n")


def test_a_branch_merges_over_several_moves(repo):
    repo.moved("few", FEW)
    repo.commit("between", {"docs/between.md": "main\n"})
    repo.moved("wire", "server/session/client  server/wire/peer\nserver/pg/pg_names  server/wire/names\n")
    repo.git("checkout", "-q", "work")
    repo.edit("server/pg/client.cpp", "client = 1", "client = 2")
    repo.edit("server/pg/writer.cpp", "\n", "\nint writer;\n")
    repo.commit("work")
    files, out = merged(repo)
    assert "over 2 moves" in out
    assert files["server/wire/peer.cpp"].startswith('#include "server/wire/names.hpp"\n')
    assert "int client = 2;\n" in files["server/wire/peer.cpp"]
    assert files["server/pg/writer.cpp"] == '#include "server/wire/names.hpp"\nint writer;\n'
    assert repo.git("log", "--first-parent", "--format=%s", "-3").count("Merge the moves of") == 2
    assert repo.move("where", "server/pg/client.cpp", "server/pg/lexer.cpp", "tests/").stdout == (
        "server/pg/client.cpp -> server/wire/peer.cpp\nserver/pg/lexer.cpp -> server/session/lexer.cpp\n"
        "tests/server/pg/client_tests.cpp -> tests/server/pg/client_tests.cpp\n")


def test_a_real_conflict_is_left_to_resolve(repo):
    repo.write({"scripts/layout/moves/few.txt": FEW})
    assert repo.move("apply", "scripts/layout/moves/few.txt").returncode == 0
    repo.edit("server/session/client.cpp", "client = 1", "client = 3")
    repo.commit("squashed")
    repo.git("checkout", "-q", "work")
    repo.edit("server/pg/client.cpp", "client = 1", "client = 2")
    repo.edit("server/pg/lexer.cpp", "int lexer;", "int lexer = 2;")
    repo.commit("work")
    done = repo.move("merge", "main")
    assert done.returncode == 1
    assert "server/session/client.cpp" in done.stdout
    assert repo.git("status", "--porcelain", "server/session/client.cpp").startswith("AA") or "UU" in repo.git("status", "--porcelain")
    text = (repo.path / "server/session/client.cpp").read_text()
    assert "<<<<<<<" in text and "int client = 2;" in text and "int client = 3;" in text
    repo.write({"server/session/client.cpp": "int client = 5;\n"})
    repo.commit("resolved")
    assert repo.git("rev-parse", "HEAD^2") == repo.git("rev-parse", "main")
    files, _ = merged(repo)
    assert files["server/session/client.cpp"] == "int client = 5;\n"
    assert files["server/session/lexer.cpp"] == "int lexer = 2;\n"


def test_apply_and_merge_want_everything_committed(repo):
    repo.moved("all", ALL)
    repo.git("checkout", "-q", "work")
    repo.write({"server/pg/client.cpp": "int client;\n", "scripts/layout/moves/few.txt": FEW})
    for args in (("merge", "main"), ("apply", "scripts/layout/moves/few.txt")):
        done = repo.move(*args)
        assert done.returncode == 1
        assert "commit your changes first" in done.stderr
