import shutil
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import generated_from  # noqa: E402
from generated_from import Generated  # noqa: E402

GENERATOR = "scripts/make_tables.py"
README = "third_party/library-cmake/README.md"


def git(cwd, *args):
    subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test", *args], cwd=cwd, check=True,
                   capture_output=True)


def commit(cwd):
    git(cwd, "commit", "-q", "--allow-empty", "-m", "change")


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setattr(generated_from, "ROOT", str(tmp_path))
    monkeypatch.setattr(generated_from, "GENERATED", {
        GENERATOR: Generated(["third_party/tables-cmake"], ["scripts/helpers"], "third_party/tables"),
        README: Generated(["third_party/library-cmake"], upstream="spec.txt"),
    })
    for path in (GENERATOR, "scripts/helpers/text.py", "spec.txt", "third_party/tables-cmake/CMakeLists.txt",
                 "third_party/tables-cmake/include/table.hpp", README, "third_party/library-cmake/config.h"):
        write(tmp_path / path, path)
    submodule = tmp_path / "third_party" / "tables"
    submodule.mkdir()
    for repository in (submodule, tmp_path):
        git(repository, "init", "-q")
        commit(repository)
    for generator in (GENERATOR, README):
        generated_from.record(tmp_path / generator)
    return tmp_path


def test_a_generated_tree_is_current(root):
    assert generated_from.check() == []


@pytest.mark.parametrize("path, generator, changed", [
    (GENERATOR, GENERATOR, "scripts"), ("scripts/helpers/text.py", GENERATOR, "scripts"),
    ("third_party/tables-cmake/include/table.hpp", GENERATOR, "files"),
    (README, README, "scripts"), ("spec.txt", README, "upstream"),
    ("third_party/library-cmake/config.h", README, "files")])
def test_a_change_is_found_until_the_generator_ran(root, path, generator, changed):
    write(root / path, "changed")
    problem, = generated_from.check()
    assert problem.startswith(f"{generator}: {changed} changed since it made third_party/")
    generated_from.record(root / generator)
    assert generated_from.check() == []


def test_a_moved_submodule_is_found(root):
    commit(root / "third_party" / "tables")
    assert generated_from.check() == [f"{GENERATOR}: upstream changed since it made third_party/tables-cmake: run it again"]


def test_a_submodule_without_a_checkout_is_read_from_the_index(root):
    git(root, "add", "third_party/tables")
    shutil.rmtree(root / "third_party" / "tables" / ".git")
    assert generated_from.check() == []


def test_a_missing_or_new_file_is_found(root):
    (root / "third_party" / "library-cmake" / "config.h").unlink()
    write(root / "third_party" / "tables-cmake" / "new.hpp", "")
    assert [problem.split(": ")[0] for problem in generated_from.check()] == [GENERATOR, README]


def test_a_directory_without_a_generator_is_found(root):
    write(root / "third_party" / "other-cmake" / "CMakeLists.txt", "")
    assert generated_from.check() == []
    write(root / "third_party" / "other-cmake" / "other.hpp", "")
    assert generated_from.check() == ["third_party/other-cmake/other.hpp: GENERATED in scripts/generated_from.py has no "
                                      "generator for it"]


def test_a_written_entry_leaves_the_others_alone(root):
    before = (root / generated_from.RECORD).read_text().split("\n\n")
    write(root / "spec.txt", "changed")
    generated_from.record(root / README)
    after = (root / generated_from.RECORD).read_text().split("\n\n")
    assert before[0] == after[0]
    assert before[1] != after[1]
