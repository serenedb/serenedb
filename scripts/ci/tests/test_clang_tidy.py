import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import clang_tidy  # noqa: E402

REPO = clang_tidy.ROOT
WORKFLOWS = REPO / ".github" / "workflows"
UNITS = {"server/a.cpp": "-DSERVER", "server/b.cpp": "-DSERVER", "server/docs.cpp": "-DDOCS",
         "iresearch/a.cpp": "-DIRESEARCH", "third_party/re2/a.cpp": "-DRE2"}
VALUE = """struct Value {
  Value();
  Value(const Value&);
  Value(Value&&);
  Value& operator=(const Value&);
  Value& operator=(Value&&);
};
"""


def git(repo, *args):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=repo, check=True, capture_output=True)


@pytest.fixture
def change(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "diff.mnemonicPrefix", "true")
    git(repo, "config", "color.ui", "always")

    def write(files):
        for path, text in files.items():
            file = repo / path
            if text is None:
                file.unlink()
                continue
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(text)
        git(repo, "add", "-A")
        git(repo, "commit", "-q", "--allow-empty", "-m", "change")

    def run(before, after, *args):
        write(before)
        git(repo, "checkout", "-q", "-b", "topic")
        write(after)
        monkeypatch.setattr(clang_tidy, "ROOT", repo)
        monkeypatch.setattr(sys, "argv", ["clang_tidy.py", "--base", "main", "--build-dir", str(tmp_path / "build"),
                                          "--findings", str(tmp_path / "findings"), *args])
        return clang_tidy.main(), (tmp_path / "findings").read_text()

    run.repo = repo
    return run


@pytest.fixture
def tools(change, tmp_path, monkeypatch):
    calls = tmp_path / "calls"
    calls.write_text("")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (tmp_path / "units.json").write_text(json.dumps([
        {"file": str(change.repo / path), "command": f"clang++ -std=c++20 {flag} -o a.o -c {path}"}
        for path, flag in UNITS.items()]))

    def stub(name, script="", code=0):
        (bin_dir / name).write_text(f"#!/bin/bash\necho \"{name} ${{*@Q}}\" >> {calls}\n{script}\nexit {code}\n")
        (bin_dir / name).chmod(0o755)

    stub("cmake", f'mkdir -p "$4" && cp {tmp_path}/units.json "$4/compile_commands.json" && touch "$4/build.ninja"')
    stub("ninja")
    stub("clang-tidy")
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    stub.calls = lambda: [shlex.split(line) for line in calls.read_text().splitlines()]
    return stub


def checked(tools):
    found = {}
    for tool, *args in tools.calls():
        if tool == "clang-tidy":
            file, flags = args[args.index("--") - 1], args[args.index("--") + 1:]
            [line_filter] = json.loads(next(a for a in args if a.startswith("-line-filter=")).partition("=")[2])
            assert file.endswith(f"/repo/{line_filter['name']}")
            found[line_filter["name"]] = line_filter["lines"], flags
    return found


def test_only_changed_lines_of_our_cpp_and_hpp_files_are_checked(change, tools):
    lines = "".join(f"int a{i};\n" for i in range(20))
    before = {"server/a.cpp": lines, "iresearch/old.hpp": lines, "server/cut.cpp": lines, "server/gone.hpp": lines,
              "third_party/re2/a.cpp": lines}
    after = {"server/a.cpp": lines.replace("a2;", "b2;").replace("a8;\n", "b8;\nint c;\n"),
             "iresearch/old.hpp": None, "iresearch/new.hpp": lines.replace("a5;", "b5;"),
             "server/cut.cpp": lines.replace("int a3;\n", ""), "server/gone.hpp": None, "server/added.hpp": "int x;\n",
             "server/list.json": "{}\n", "third_party/re2/a.cpp": "int y;\n"}
    assert change(before, after) == (0, "")
    assert {path: lines for path, (lines, _) in checked(tools).items()} == {
        "server/a.cpp": [[3, 3], [9, 10]], "iresearch/new.hpp": [[6, 6]], "server/added.hpp": [[1, 1]]}


def test_a_file_the_build_does_not_compile_itself_gets_the_usual_flags_of_its_part(change, tools):
    change({}, dict.fromkeys(("server/docs.cpp", "server/docs.hpp", "iresearch/member.cpp"), "int a;\n"))
    assert {path: flags for path, (_, flags) in checked(tools).items()} == {
        "server/docs.cpp": ["-std=c++20", "-DDOCS", "-w"], "server/docs.hpp": ["-std=c++20", "-DSERVER", "-w"],
        "iresearch/member.cpp": ["-std=c++20", "-DIRESEARCH", "-w"]}


def test_a_build_is_configured_once_and_its_generated_files_are_always_current(change, tools, tmp_path):
    change({}, {"server/a.cpp": "int a;\n"})
    build = str(tmp_path / "build")
    cmake, ninja, tidy = tools.calls()
    assert cmake == ["cmake", "--preset", "clangd", "-B", build, "-DCMAKE_DISABLE_PRECOMPILE_HEADERS=ON"]
    assert ninja[:3] == ["ninja", "-C", build] and tidy[0] == "clang-tidy"
    clang_tidy.main()
    assert [call[0] for call in tools.calls()] == ["cmake", "ninja", "clang-tidy", "ninja", "clang-tidy"]


def test_a_change_without_cpp_code_needs_no_build(change, tools):
    assert change({}, {"docs/a.md": "a\n", "server/CMakeLists.txt": "a\n"}) == (0, "")
    assert tools.calls() == []


def test_findings_name_files_as_the_repository_does(change, tools, capsys):
    tools("clang-tidy", f"echo '{change.repo}/server/a.cpp:1:5: error: too slow [performance-a,-warnings-as-errors]'\n"
                        "echo '    1 | int a;'", code=1)
    assert change({}, {"server/a.cpp": "int a;\n"}) == (1, "server/a.cpp:1:5: too slow [performance-a]\n")
    assert capsys.readouterr().out == ("server/a.cpp:1:5: error: too slow [performance-a]\n    1 | int a;\n"
                                       "1 changed files checked, findings: 1\n")


def test_the_report_gets_no_more_than_fits_into_an_environment_variable(change, tools, capsys):
    tools("clang-tidy", f"for i in {{1..150}}; do echo \"{change.repo}/server/a.cpp:$i:1: error: {'x' * 2000} [a]\"; done", code=1)
    code, findings = change({}, {"server/a.cpp": "int a;\n"})
    assert code == 1 and len(findings.splitlines()) == 100 and len(findings) < 32768
    assert capsys.readouterr().out.endswith("1 changed files checked, findings: 150\n")


def test_a_clang_tidy_that_crashes_or_hangs_is_a_finding(change, tools, monkeypatch):
    tools("clang-tidy", "case $* in */crash.cpp*) exit 139 ;; *) exec sleep 60 ;; esac")
    monkeypatch.setattr(clang_tidy, "MINUTES_PER_FILE", 0.01)
    assert change({}, {"server/crash.cpp": "int a;\n", "server/hang.cpp": "int a;\n"}) == (
        1, "server/crash.cpp: clang-tidy exited with 139\nserver/hang.cpp: clang-tidy was stopped after 0.01 minutes\n")


def test_the_checks_find_copies_and_missing_reserves_in_sources_and_headers(change, tools, capsys):
    if not (tidy := shutil.which("clang-tidy-23")):
        pytest.skip("needs clang-tidy 23")
    tools("clang-tidy", f'exec {tidy} "$@"')
    vector = ("namespace std {\ntemplate <class T>\nstruct vector {\n  vector();\n  vector(vector&&);\n"
              "  void push_back(T);\n  void reserve(unsigned);\n};\ntemplate <class T>\nT&& move(T&);\n}\n")
    copy = "inline void Copy{}(Value& out, Value v) {{ out = v; }}\n"
    grow = "void Grow(int n) { std::vector<int> v; for (int i = 0; i < n; ++i) v.push_back(i); }\n"
    editor_only = "int Used(std::vector<int> v) { std::vector<int> bad_Name(std::move(v)); v.reserve(1); return 0; }\n"
    before = {".clang-tidy": (REPO / ".clang-tidy").read_text(), "server/a.hpp": VALUE + copy.format("Old"),
              "server/b.cpp": vector + grow.replace("Grow", "Old")}
    after = {"server/a.hpp": before["server/a.hpp"] + copy.format("New"),
             "server/b.cpp": before["server/b.cpp"] + grow + editor_only}
    code, findings = change(before, after)
    assert code == 1 and "warning" not in capsys.readouterr().out
    assert [(line.split(" ")[0].rsplit(":", 2)[0], line.split(" [")[1]) for line in findings.splitlines()] == [
        ("server/a.hpp:9", "performance-use-std-move]"), ("server/b.cpp:13", "performance-inefficient-vector-operation]")]


def step(workflow, job, name):
    steps = yaml.safe_load((WORKFLOWS / workflow).read_text())["jobs"][job]["steps"]
    return next(s for s in steps if s.get("id") == name)


@pytest.mark.parametrize("docker, findings", [
    ("exit 0", ""), ("echo 'a.cpp:1:1: slow' > out/clang-tidy.txt; exit 1", "a.cpp:1:1: slow\n"),
    ("exit 125", "clang-tidy did not run: see the log of build dev\n")])
def test_the_build_goes_on_whatever_clang_tidy_finds(tmp_path, docker, findings):
    ci = tmp_path / "scripts" / "ci"
    ci.mkdir(parents=True)
    (ci / "config.sh").write_text("BUILD_IMAGE=image\nsdb_config() { BUILD_DIR=build_$1; }\n")
    shutil.copy(REPO / "scripts" / "ci" / "machine.sh", ci)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(f'#!/bin/bash\necho "$*" > docker.args\n: > out/clang-tidy.txt\n{docker}\n')
    (bin_dir / "docker").chmod(0o755)
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", GITHUB_OUTPUT=str(tmp_path / "output"),
               SDB_DOCKER_OWNER="ci-box-1", SDB_MACHINE_LOCKS=str(tmp_path / "locks"))
    script = step("build.yml", "build", "clang_tidy")["run"].replace("${{ inputs.CONFIG }}", "dev")
    subprocess.run(["bash", "-eo", "pipefail", "-c", script], cwd=tmp_path, env=env, check=True)
    assert (tmp_path / "output").read_text() == f"findings<<EOF\n{findings}EOF\n"
    args = (tmp_path / "docker.args").read_text()
    assert "--label serenedb.owner=ci-box-1" in args and "--build-dir build_dev" in args


def test_no_test_waits_for_the_verdict():
    jobs = yaml.safe_load((WORKFLOWS / "config.yml").read_text())["jobs"]
    assert jobs["clang-tidy"]["needs"] == jobs["test"]["needs"] == "build"
    assert jobs["clang-tidy"]["if"] == "needs.build.outputs.clang_tidy != ''"
