import hashlib
import importlib.util
import json
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "update_boost.py"
IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
RELEASE = {
    "a.hpp": "#include <boost/a/detail/x.hpp>",
    "a/detail/x.hpp": '#include "y.hpp"\n#if 0\n#  include <boost/b.hpp>\n#endif',
    "a/detail/y.hpp": '#define ITERATE (3, (0, 9, "boost/named/z.hpp"))\n#include ITERATE',
    "a/unreached.hpp": "",
    "b.hpp": "",
    "b/more.hpp": "",
    "named/z.hpp": "",
    "c.hpp": "#include <boost/d/e.hpp>",
    "d/e.hpp": "",
}


def git(*args, cwd):
    return subprocess.run(["git", *IDENTITY, *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def write(top, files):
    for name, text in files.items():
        (top / name).parent.mkdir(parents=True, exist_ok=True)
        (top / name).write_text(text)


@pytest.fixture()
def release(tmp_path):
    top = tmp_path / "boost_1_0_0"
    write(top / "boost", RELEASE)
    write(top, {"LICENSE_1_0.txt": "license"})
    return top


@pytest.fixture()
def root(tmp_path, monkeypatch):
    for key in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{key}_NAME", "test")
        monkeypatch.setenv(f"GIT_{key}_EMAIL", "test@example.com")
    top = tmp_path / "root"
    write(top, {"src/one.cpp": "#include <boost/a.hpp>\n", "src/two.hpp": '#  include "boost/c.hpp"\n'})
    (top / "scripts").mkdir()
    shutil.copy(SCRIPT, top / "scripts")
    fork = top / "third_party" / "boost"
    write(fork, {"CMakeLists.txt": 'set(boost_version "1.0.0")\n', "LICENSE_1_0.txt": "license", "boost/old.hpp": ""})
    for repo in fork, top:
        git("init", "-q", cwd=repo)
        git("add", "." if repo == fork else "src", cwd=repo)
        git("commit", "-q", "-m", "first", cwd=repo)
    return top


def update(root, release, *args):
    return subprocess.run([sys.executable, str(root / "scripts" / SCRIPT.name), "--from", str(release), *args],
                          capture_output=True, text=True)


def imported(root):
    return set(git("ls-tree", "-r", "--name-only", "HEAD:boost", cwd=root / "third_party" / "boost").splitlines())


def test_a_library_comes_whole_with_the_ones_it_reaches(root, release):
    result = update(root, release)
    assert (result.returncode, result.stderr) == (0, "")
    assert imported(root) == set(RELEASE)
    assert "added: a b c d named" in result.stdout and "dropped: old" in result.stdout
    message = git("log", "-1", "--format=%B", cwd=root / "third_party" / "boost")
    assert "5 of the 5 directories and single headers" in message
    assert "Included: a c" in message and "Reached: a b c d named" in message


def test_a_library_goes_after_its_last_include(root, release):
    assert update(root, release).returncode == 0
    (root / "src" / "two.hpp").write_text("")
    assert "dropped: c d" in update(root, release).stdout
    assert imported(root) == {name for name in RELEASE if not name.startswith(("c", "d"))}


def test_nothing_changes_when_boost_has_what_serenedb_reaches(root, release):
    assert update(root, release).returncode == 0
    fork = root / "third_party" / "boost"
    head, written = git("rev-parse", "HEAD", cwd=fork), (fork / "boost" / "a.hpp").stat().st_mtime_ns
    assert "third_party/boost has what serenedb reaches" in update(root, release).stdout
    assert (git("rev-parse", "HEAD", cwd=fork), (fork / "boost" / "a.hpp").stat().st_mtime_ns) == (head, written)


def test_an_update_names_the_version_in_cmake(root, release):
    assert update(root, release, "1.1.0").returncode == 0
    fork = root / "third_party" / "boost"
    assert git("show", "HEAD:CMakeLists.txt", cwd=fork) == 'set(boost_version "1.1.0")'
    assert git("log", "-1", "--format=%s", cwd=fork) == "chore(import): the libraries of boost 1.1.0 that serenedb reaches"


def test_a_header_the_release_lacks_stops_the_import(root, release):
    (root / "src" / "one.cpp").write_text("#include <boost/absent.hpp>\n")
    result = update(root, release)
    assert result.returncode == 1
    assert "boost 1.0.0 has no boost/absent.hpp, which src/one.cpp includes" in result.stderr
    assert imported(root) == {"old.hpp"}


def test_uncommitted_changes_in_the_submodule_stop_the_import(root, release):
    (root / "third_party" / "boost" / "boost" / "old.hpp").write_text("mine")
    result = update(root, release)
    assert result.returncode == 1 and "has uncommitted changes" in result.stderr


@pytest.fixture()
def script(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("update_boost", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "RELEASES", f"file://{tmp_path}/releases")
    monkeypatch.setattr(module, "CACHE", tmp_path / "cache")
    return module


def publish(tmp_path, release, sha=None):
    source = tmp_path / "releases" / "1.0.0" / "source"
    source.mkdir(parents=True)
    archive = source / "boost_1_0_0.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(release, "boost_1_0_0")
    sha = sha or hashlib.sha256(archive.read_bytes()).hexdigest()
    Path(f"{archive}.json").write_text(json.dumps({"sha256": sha, "commit": "c0ffee"}))
    return archive


def test_a_release_is_downloaded_once_and_only_its_headers_are_unpacked(tmp_path, release, script):
    write(release, {"libs/a/test.cpp": ""})
    archive = publish(tmp_path, release)
    (tmp_path / "one").mkdir()
    top, origin = script.download("1.0.0", tmp_path / "one")
    assert {p.name for p in top.iterdir()} == {"boost", "LICENSE_1_0.txt"}
    assert (top / "boost" / "a" / "detail" / "x.hpp").is_file() and "boost commit c0ffee" in origin
    archive.unlink()
    (tmp_path / "two").mkdir()
    assert script.download("1.0.0", tmp_path / "two")[0].is_dir()


def test_a_download_with_another_sha256_is_refused(tmp_path, release, script):
    publish(tmp_path, release, sha="0" * 64)
    with pytest.raises(SystemExit, match="does not have the sha256"):
        script.download("1.0.0", tmp_path)
