import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "generated_from.py"
GENERATOR = """
from helper import text
from generated_from import ROOT, Stamp

with open(f"{ROOT}/third_party/tables-cmake/table.hpp", "w") as f:
    f.write(text())
Stamp("third_party/tables-cmake", __file__, sources=["spec.txt", "third_party/tables"]).write()
"""


def git(cwd, *args):
    subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test", *args], cwd=cwd, check=True,
                   capture_output=True)


def commit(cwd):
    git(cwd, "commit", "-q", "--allow-empty", "-m", "change")


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def problems(root):
    return subprocess.run([sys.executable, "-B", "-c", "import generated_from; print(*generated_from.check(), sep='\\n')"],
                          cwd=root / "scripts", capture_output=True, text=True, check=True).stdout.split("\n")[:-1]


def generate(root):
    subprocess.run([sys.executable, "-B", str(root / "scripts" / "generate.py")], check=True)


@pytest.fixture
def root(tmp_path):
    write(tmp_path / "scripts" / "generate.py", GENERATOR)
    write(tmp_path / "scripts" / "helper.py", "def text():\n    return 'table'\n")
    shutil.copy(SCRIPT, tmp_path / "scripts" / "generated_from.py")
    write(tmp_path / "spec.txt", "spec")
    write(tmp_path / "third_party" / "tables-cmake" / "CMakeLists.txt", "")
    submodule = tmp_path / "third_party" / "tables"
    submodule.mkdir()
    for repository in (submodule, tmp_path):
        git(repository, "init", "-q")
        commit(repository)
    generate(tmp_path)
    return tmp_path


def test_a_generated_tree_is_current(root):
    assert problems(root) == [""]


@pytest.mark.parametrize("path", ["scripts/generate.py", "scripts/helper.py", "spec.txt",
                                  "third_party/tables-cmake/table.hpp"])
def test_a_change_is_found_until_the_generator_ran(root, path):
    with open(root / path, "a") as f:
        f.write("\n")
    assert problems(root) == [f"{path} is not what third_party/tables-cmake/stamps/generate.sha256 records: "
                              "run scripts/generate.py again"]
    generate(root)
    assert problems(root) == [""]


def test_a_moved_submodule_is_found(root):
    commit(root / "third_party" / "tables")
    assert [problem.split()[0] for problem in problems(root)] == ["third_party/tables"]


def test_a_submodule_without_a_checkout_is_read_from_the_index(root):
    git(root, "add", "third_party/tables")
    shutil.rmtree(root / "third_party" / "tables" / ".git")
    assert problems(root) == [""]


def test_a_missing_output_is_found(root):
    (root / "third_party" / "tables-cmake" / "table.hpp").unlink()
    assert [problem.split()[0] for problem in problems(root)] == ["third_party/tables-cmake/table.hpp"]


def test_a_file_without_a_record_is_found(root):
    write(root / "third_party" / "tables-cmake" / "include" / "other.hpp", "")
    assert problems(root) == ["third_party/tables-cmake/include/other.hpp is in no record of "
                              "third_party/tables-cmake/stamps: its generator has to write one with "
                              "scripts/generated_from.py"]


def test_a_directory_that_a_readme_describes_is_recorded(root):
    directory = root / "third_party" / "tables-cmake"
    shutil.rmtree(directory / "stamps")
    write(directory / "README.md", "the steps")
    subprocess.run([sys.executable, "-B", "scripts/generated_from.py", "third_party/tables-cmake"], cwd=root, check=True)
    assert problems(root) == [""]
    write(directory / "README.md", "other steps")
    assert problems(root) == ["third_party/tables-cmake/README.md is not what "
                              "third_party/tables-cmake/stamps/README.sha256 records: "
                              "follow third_party/tables-cmake/README.md again"]
