# fmt: off

import os
import pty
import shlex
import subprocess
import sys

import pytest
from shell_harness import ShellTest, requires_serenedb, shell  # noqa: F401

pytestmark = requires_serenedb

MISSING = "SELECT * FROM missing_table;"
NEXT = "SELECT 'SHOULD_NOT_RUN';"


def run_shell(shell, arguments, stdin="", environment=None):
    test = ShellTest(shell, ["-csv", *arguments])
    test.environment.update(environment or {})
    return test.run_raw(stdin)


@pytest.mark.parametrize("bail", ["on", "off"])
@pytest.mark.parametrize("mode", ["-c", "-cmd", "-f", "stdin", "nested-read", "init", "positional"])
def test_exit_code_stops_all_input(shell, tmp_path, mode, bail):
    exit_command = ".exit 17"
    arguments = ["-cmd", f".bail {bail}"]
    stdin = NEXT + "\n"
    if mode in ("-c", "-cmd"):
        arguments += [mode, exit_command, "-cmd", NEXT]
    elif mode == "positional":
        arguments += [":memory:", exit_command, NEXT]
    elif mode == "stdin":
        stdin = f"{exit_command}\n{stdin}"
    else:
        script = tmp_path / "exit.sql"
        script.write_text(f"{exit_command}\n{NEXT}\n")
        if mode == "nested-read":
            outer = tmp_path / "outer.sql"
            outer.write_text(f'.read "{script.as_posix()}"\n{NEXT}\n')
            arguments += ["-cmd", f'.read "{outer.as_posix()}"', "-cmd", NEXT]
        elif mode == "init":
            arguments = ["-init", str(script), "-cmd", NEXT]
        else:
            arguments += ["-f", str(script), "-cmd", NEXT]
    result = run_shell(shell, arguments, stdin)
    assert result.status_code == 17, result.stderr
    assert "SHOULD_NOT_RUN" not in result.stdout
    assert "Exited due to error" not in result.stderr


@pytest.mark.parametrize("command", [".exit", ".exit 0"])
@pytest.mark.parametrize("mode", ["stdin", "-c", "nested-read"])
def test_successful_exit_ends_its_own_input(shell, tmp_path, command, mode):
    if mode == "stdin":
        result = run_shell(shell, [], f"{command}\n{NEXT}\n")
    elif mode == "-c":
        result = run_shell(shell, ["-c", command, "-c", "SELECT 'CONTINUED';"])
    else:
        script = tmp_path / "exit.sql"
        script.write_text(f"{command}\n{NEXT}\n")
        result = run_shell(shell, [], f".read \"{script.as_posix()}\"\nSELECT 'CONTINUED';\n")
    assert result.status_code == 0, result.stderr
    assert "SHOULD_NOT_RUN" not in result.stdout
    assert ("CONTINUED" in result.stdout) == (mode != "stdin")


def test_negative_exit_code(shell):
    assert run_shell(shell, ["-c", ".exit -1", "-c", NEXT]).status_code == 255


@pytest.mark.parametrize("mode, expected", [
    ("-c", "missing_table"),
    ("-cmd", "missing_table"),
    ("-f", "missing_table"),
    ("missing-file", "missing_file.sql"),
    ("dot-command", "missing_command"),
    ("import", "-ascii mode is no longer supported"),
    ("-manual", "not a valid function name"),
    ("-connect", "expected TYPE[:SECRET]"),
])
def test_errors_stop_the_command_line(shell, tmp_path, mode, expected):
    if mode in ("-c", "-cmd"):
        arguments = [mode, MISSING]
    elif mode == "-f":
        script = tmp_path / "error.sql"
        script.write_text(f"{MISSING}\n{NEXT}\n")
        arguments = ["-bail", "-f", str(script)]
    elif mode == "missing-file":
        arguments = ["-f", str(tmp_path / "missing_file.sql")]
    elif mode == "dot-command":
        arguments = ["-c", ".missing_command"]
    elif mode == "import":
        arguments = ["-c", ".import -ascii unused.csv saved"]
    elif mode == "-manual":
        arguments = ["-manual", "too.many.name.components"]
    else:
        arguments = ["-connect", ":secret"]
    result = run_shell(shell, [*arguments, "-c", NEXT], NEXT + "\n")
    assert result.status_code == 1, result.stderr
    assert expected in result.stderr
    assert "SHOULD_NOT_RUN" not in result.stdout
    assert "Exited due to error" not in result.stderr


def test_unexpected_error_ends_with_a_line_break(shell):
    result = ShellTest(shell, ["-format", "-c", NEXT]).run_raw(b"select \xff 1")
    assert result.status_code == 1
    assert result.stderr.splitlines()[0].startswith("Exited due to error: ")
    assert "hint: " not in result.stderr.splitlines()[0]
    assert result.stdout == ""


def test_import_error_keeps_the_session(shell):
    result = run_shell(shell, [], ".import -ascii unused.csv saved\nSELECT 'CONTINUED' AS a;\n")
    assert "-ascii mode is no longer supported" in result.stderr
    assert "CONTINUED" in result.stdout


@pytest.mark.parametrize("option", ["-help", "-version"])
def test_informational_exit_is_successful(shell, option):
    assert run_shell(shell, [option]).status_code == 0


@pytest.mark.parametrize("output_command", [".once -e", ".excel"])
@pytest.mark.parametrize("last, status", [(".exit 3", 3), (MISSING, 1), (".exit", 0)])
def test_exit_removes_the_temporary_file(shell, tmp_path, output_command, last, status):
    temporary = tmp_path / "temporary"
    temporary.mkdir()
    environment = {"TEMP": str(temporary), "TMP": str(temporary)}
    result = run_shell(shell, ["-cmd", output_command, "-c", last], environment=environment)
    assert result.status_code == status, result.stderr
    assert not list(temporary.iterdir())


@pytest.mark.parametrize("last, status", [(".exit 3", 3), (MISSING, 1), (".exit", 0)])
def test_exit_waits_for_the_output_pipe(shell, tmp_path, last, status):
    received = tmp_path / "received"
    script = tmp_path / "consumer.py"
    script.write_text(
        "import sys, time\n"
        "text = sys.stdin.read()\n"
        "time.sleep(0.5)\n"
        f"open({str(received)!r}, 'w').write(text)\n"
    )
    pipe = f'.output "|{shlex.quote(sys.executable)} {shlex.quote(str(script))}"'
    result = run_shell(shell, ["-cmd", pipe, "-cmd", "SELECT 42 AS a", "-c", last])
    assert result.status_code == status, result.stderr
    assert received.read_text() == "a\n42\n"


@pytest.mark.parametrize("status", [0, 3])
def test_engine_shutdown_can_still_log(shell, tmp_path, status):
    output = tmp_path / "output.log"
    logging = "CALL enable_logging(level='TRACE', storage='shell_log_storage');"
    result = run_shell(shell, ["-cmd", f'.output "{output.as_posix()}"', "-c", logging, "-c", f".exit {status}"])
    assert result.status_code == status, result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize("exit_command, status", [(".exit 2", 2), (".exit 0", 0)])
def test_interactive_exit_saves_the_history(shell, tmp_path, exit_command, status):
    history = tmp_path / "history"
    environment = ShellTest(shell).env_var("SDB_HISTORY", str(history)).get_environment()
    lines = [
        "CREATE FUNCTION one() RETURNS INTEGER LANGUAGE sql BEGIN ATOMIC",
        "  SELECT 1;",
        "END;",
        "!echo quack",
        exit_command,
    ]

    def run():
        master, slave = pty.openpty()
        try:
            process = subprocess.Popen([*shell, "-no-init", "-interactive"], stdin=slave, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, env=environment)
            os.close(slave)
            os.write(master, "".join(f"{line}\n" for line in lines).encode())
            stdout, stderr = process.communicate(timeout=60)
        finally:
            os.close(master)
        assert process.returncode == status, stderr.decode()
        assert b"quack" in stdout
        return history.read_text()

    first = run()
    assert first.splitlines() == lines
    lines[0] = lines[0].replace("FUNCTION one", "FUNCTION uno")
    assert run().splitlines() == first.splitlines() + lines

# fmt: on
