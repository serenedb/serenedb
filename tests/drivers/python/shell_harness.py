"""`serenedb shell` runs for the shell tests: ours and the ones that came from DuckDB's shell."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest


SERENEDB_BIN = os.environ.get(
    "SDB_DRV_SERENEDB_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serenedb"),
)
TEST_RESOURCES = os.environ.get("TEST_RESOURCES", str(Path(__file__).resolve().parents[2] / "resources"))

_AGENT_ENVIRONMENT = ("AI_AGENT", "AGENT", "CLAUDECODE", "CODEX_CI", "CODEX_SANDBOX",
                      "CODEX_THREAD_ID", "CURSOR_AGENT", "GEMINI_CLI", "COPILOT_AGENT",
                      "COPILOT_CLI", "COPILOT_AGENT_SESSION_ID", "SDB_AGENT_MODE")


def _have_binary() -> bool:
    return Path(SERENEDB_BIN).is_file() and os.access(SERENEDB_BIN, os.X_OK)


requires_serenedb = pytest.mark.skipif(
    not _have_binary(),
    reason=f"serenedb binary not found or not executable: {SERENEDB_BIN}",
)


@pytest.fixture()
def shell() -> list[str]:
    return [SERENEDB_BIN, "shell"]


@pytest.fixture()
def random_filepath(tmp_path: Path) -> Path:
    return tmp_path / "random_import_file"


@pytest.fixture()
def generated_file(request, random_filepath: Path) -> Path:
    random_filepath.write_text(request.param)
    return random_filepath


def contains(needle: str | bytes, haystack: str | bytes) -> bool:
    return bool(needle) and bool(haystack) and type(needle) is type(haystack) and needle in haystack


class TestResult:
    __test__ = False

    def __init__(self, stdout: str | bytes, stderr: str, status_code: int) -> None:
        self.stdout = stdout
        self.stderr = stderr
        self.status_code = status_code

    def check_stdout(self, expected: str | bytes | list[str] | None) -> None:
        if expected is None:
            assert self.stdout == ""
            return
        if isinstance(expected, list):
            expected = "\n".join(expected)
        assert self.status_code == 0, self.stderr
        assert contains(expected, self.stdout), self.stdout

    def check_not_exist(self, not_exist: str | bytes | list[str]) -> None:
        if isinstance(not_exist, list):
            not_exist = "\n".join(not_exist)
        assert self.status_code == 0, self.stderr
        assert not contains(not_exist, self.stdout), self.stdout

    def check_stderr(self, expected: str | None) -> None:
        if expected is None:
            assert self.stderr == ""
        else:
            assert contains(expected, self.stderr), self.stderr


class ShellTest:
    __test__ = False

    def __init__(self, shell: list[str], arguments: list[str] | tuple[str, ...] = ()) -> None:
        self.arguments = [*shell, "--batch", *arguments]
        self.statements: list[str] = []
        self.environment: dict[str, str] = {}
        self.input: Path | None = None
        self.output: Path | None = None

    def add_argument(self, *args: str) -> ShellTest:
        self.arguments.extend(args)
        return self

    def statement(self, stmt: str) -> ShellTest:
        self.statements.append(stmt)
        return self

    def query(self, *stmts: str) -> ShellTest:
        self.statements.extend(stmts)
        return self

    def env_var(self, key: str, value: str) -> ShellTest:
        self.environment[key] = value
        return self

    def input_file(self, path: Path) -> ShellTest:
        self.input = path
        return self

    def output_file(self, path: Path | str) -> ShellTest:
        self.output = Path(path)
        return self

    def run(self) -> TestResult:
        script = "\n".join(s if s.startswith((".", "!")) else s + ";" for s in self.statements)
        if self.input is None:
            return self.run_raw(script)
        self.arguments.append(script)
        return self.run_with_stdin_file(self.input)

    def run_raw(self, stdin: str | bytes) -> TestResult:
        return self._run(input=stdin.encode("utf8") if isinstance(stdin, str) else stdin)

    def run_with_stdin_file(self, path: Path) -> TestResult:
        with open(path, "rb") as stdin:
            return self._run(stdin=stdin)

    def get_environment(self) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if k not in _AGENT_ENVIRONMENT}
        env.update({"NO_COLOR": "1", "TERM": "dumb"}, **self.environment)
        return env

    def _run(self, **stdin) -> TestResult:
        env = self.get_environment()
        if self.output is None:
            res = subprocess.run(self.arguments, capture_output=True, env=env, timeout=60, **stdin)
            return TestResult(res.stdout.decode("utf8").strip(), res.stderr.decode("utf8").strip(),
                              res.returncode)
        with open(self.output, "w") as out:
            res = subprocess.run(self.arguments, stdout=out, stderr=subprocess.PIPE, env=env, timeout=60,
                                 **stdin)
        return TestResult(self.output.read_text(), res.stderr.decode("utf8").strip(), res.returncode)
