import os
import subprocess
import sys


def git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


def test_a_repository_a_test_makes_is_its_own(tmp_path):
    (tmp_path / "made").mkdir()
    git("init", "-q", cwd=tmp_path / "made")
    git("config", "user.name", "t", cwd=tmp_path / "made")
    assert git("rev-parse", "--absolute-git-dir", cwd=tmp_path / "made") == str(tmp_path / "made" / ".git")


def test_the_tests_leave_the_repository_of_the_git_command_that_runs_them_alone(tmp_path):
    (tmp_path / "caller").mkdir()
    git("init", "-q", cwd=tmp_path / "caller")
    caller = tmp_path / "caller" / ".git"
    before = (caller / "config").read_text()
    res = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
                          f"{__file__}::test_a_repository_a_test_makes_is_its_own"],
                         env={**os.environ, "GIT_DIR": str(caller), "GIT_INDEX_FILE": str(caller / "index")},
                         capture_output=True, text=True, timeout=120)
    assert res.returncode == 0, res.stdout[-3000:]
    assert (caller / "config").read_text() == before
