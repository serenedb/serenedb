import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "cmake" / "BuildCommit.cmake"
IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "protocol.file.allow=always"]

pytestmark = pytest.mark.skipif(not shutil.which("cmake"), reason="cmake is not installed")


def git(*args, cwd):
    return subprocess.run(["git", *IDENTITY, *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def library(path):
    git("init", "-q", str(path), cwd=path.parent)
    for version in ("1", "2"):
        (path / "version").write_text(version)
        git("add", "version", cwd=path)
        git("commit", "-qm", version, cwd=path)
    return path


@pytest.fixture()
def source(tmp_path):
    top = tmp_path / "source"
    git("init", "-q", str(top), cwd=tmp_path)
    (top / "main.cpp").write_text("int main() {}\n")
    for name in ("third_party/lib", "tests/resources"):
        git("submodule", "add", "-q", str(library(tmp_path / Path(name).name)), name, cwd=top)
    git("config", "--file", ".gitmodules", "submodule.tests/resources.update", "none", cwd=top)
    git("add", "-A", cwd=top)
    git("commit", "-qm", "source", cwd=top)
    return top


def built(source, tmp_path):
    out = tmp_path / "build_commit.hpp"
    subprocess.run(["cmake", f"-DGIT_EXECUTABLE={shutil.which('git')}", f"-DSOURCE_DIR={source}", f"-DOUTPUT={out}",
                    "-P", str(SCRIPT)], check=True)
    return out.read_text()


def expected(source, dirty=""):
    return f'#define SERENEDB_COMMIT "{git("rev-parse", "HEAD", cwd=source)}{dirty}"\n'


def test_an_old_copy_of_a_submodule_that_no_build_needs_is_no_change(source, tmp_path):
    assert built(source, tmp_path) == expected(source)
    git("checkout", "-q", "HEAD~1", cwd=source / "tests" / "resources")
    assert built(source, tmp_path) == expected(source)


def test_another_version_of_a_library_and_an_edited_file_are_changes(source, tmp_path):
    git("checkout", "-q", "HEAD~1", cwd=source / "third_party" / "lib")
    assert built(source, tmp_path) == expected(source, "-dirty")
    git("checkout", "-q", "-", cwd=source / "third_party" / "lib")
    assert built(source, tmp_path) == expected(source)
    (source / "main.cpp").write_text("int main() { return 1; }\n")
    assert built(source, tmp_path) == expected(source, "-dirty")


def test_a_source_without_submodules_works_too(tmp_path):
    plain = library(tmp_path / "plain")
    assert built(plain, tmp_path) == expected(plain)
