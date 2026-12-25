import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "classify-changes.sh"


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True,
                          text=True).stdout.strip()


def classify(repo, *changed):
    git(repo, "init", "-q")
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "base")
    base = git(repo, "rev-parse", "HEAD")
    for path in changed:
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text("changed\n")
    git(repo, "add", "-A")
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "change")
    env = {k: v for k, v in os.environ.items() if k != "GITHUB_OUTPUT"}
    out = subprocess.run(["bash", str(SCRIPT), base], cwd=repo, env=env, check=True,
                         capture_output=True, text=True).stdout
    return dict(line.split("=", 1) for line in out.splitlines())


def suites(result):
    return {name for name in ("iresearch", "re2", "sqlsmith") if result[name] == "true"}


@pytest.mark.parametrize("path", ["iresearch/common/types/value.cpp", "iresearch/duckdb.hpp",
                                  "iresearch/icu/properties/unicode_properties.cpp",
                                  "third_party/concurrentqueue/concurrentqueue.h", "scripts/codegen/generate_settings.py"])
def test_duckdb_code_and_its_bundled_libraries_run_re2_and_sqlsmith(tmp_path, path):
    assert suites(classify(tmp_path, path)) == {"iresearch", "re2", "sqlsmith"}


@pytest.mark.parametrize("path", ["iresearch/search/all_filter.cpp", "iresearch/httpfs/httpfs.cpp",
                                  "third_party/shapelib/shpopen.c"])
def test_iresearch_code_and_the_extension_forks_run_iresearch_only(tmp_path, path):
    assert suites(classify(tmp_path, path)) == {"iresearch"}


def test_a_storage_version_runs_no_extra_suite(tmp_path):
    assert suites(classify(tmp_path, "iresearch/storage/versions/version_map.json")) == set()
