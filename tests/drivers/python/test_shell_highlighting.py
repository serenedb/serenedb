# fmt: off

import pytest
import subprocess
import sys
from typing import List
import os
from shell_harness import ShellTest, shell  # noqa: F401

lineitem_ddl = 'CREATE TABLE lineitem(l_orderkey BIGINT NOT NULL, l_partkey BIGINT NOT NULL, l_suppkey BIGINT NOT NULL, l_linenumber BIGINT NOT NULL, l_quantity DECIMAL(15,2) NOT NULL, l_extendedprice DECIMAL(15,2) NOT NULL, l_discount DECIMAL(15,2) NOT NULL, l_tax DECIMAL(15,2) NOT NULL, l_returnflag VARCHAR NOT NULL, l_linestatus VARCHAR NOT NULL, l_shipdate DATE NOT NULL, l_commitdate DATE NOT NULL, l_receiptdate DATE NOT NULL, l_shipinstruct VARCHAR NOT NULL, l_shipmode VARCHAR NOT NULL, l_comment VARCHAR NOT NULL);'

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
def test_highlight_column_header(shell):
    test = (
        ShellTest(shell)
        .env_var("NO_COLOR", "")
        .statement(".highlight_results on")
        .statement('select NULL AS r;')
    )
    result = test.run()
    result.check_stdout('\x1b[90mNULL\x1b[00m')

def test_highlight_results_off(shell):
    test = (
        ShellTest(shell)
        .env_var("NO_COLOR", "")
        .statement(".highlight_results on")
        .statement(".highlight_results off")
        .statement('select NULL AS r;')
    )
    result = test.run()
    result.check_not_exist('\x1b')

@pytest.mark.skipif(os.name == 'nt', reason="Windows highlighting does not use shell escapes")
def test_custom_highlight(shell):
    test = (
        ShellTest(shell)
        .env_var("NO_COLOR", "")
        .statement(".highlight_results on")
        .statement(".highlight_colors column_name red bold")
        .statement(".highlight_colors column_type yellow")
        .statement(lineitem_ddl)
        .statement('select * from lineitem;')
    )
    result = test.run()
    result.check_stdout('\x1b[1m\x1b[31ml_comment\x1b[00m')
    result.check_stdout('\x1b[33mvarchar\x1b[00m')

def test_custom_highlight_error(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_colors column_nameXX red")
        .statement(".highlight_colors column_name redXX")
        .statement(".highlight_colors column_name red boldXX")
        .statement(".highlight_colors column_name red bold zz")
    )
    result = test.run()
    result.check_stderr("Unknown element 'column_nameXX'")
    result.check_stderr("Unknown highlighting color 'redXX'")
    result.check_stderr("Unknown intensity 'boldXX'")
    result.check_stderr("Usage")

def test_highlight_colors_elements(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_colors keyword brightred")
        .statement(".highlight_colors comment brightred")
        .statement(".highlight_colors error brightred")
        .statement(".highlight_colors continuation brightred")
        .statement(".highlight_colors continuation_selected brightred")
        .statement("select 42;")
    )
    result = test.run()
    result.check_stdout("42")
    assert "Unknown" not in result.stderr
    assert "render_color" not in result.stderr

def test_highlight_colors_constants(shell):
    test = (
        ShellTest(shell)
        .statement(".highlight_colors numeric_constant brightred")
        .statement(".highlight_colors string_constant brightred")
        .statement("select 42;")
    )
    result = test.run()
    result.check_stdout("42")
    assert "Unknown" not in result.stderr

@pytest.mark.parametrize("command", ["keyword", "comment", "error", "cont", "cont_sel", "constant"])
def test_highlight_element_commands_are_gone(shell, command):
    test = ShellTest(shell).statement(f".{command} brightred")
    result = test.run()
    result.check_stderr(f"Unrecognized command '{command}'")

def run_in_pty(shell, arguments, term, response=None, no_color=None, extra_env=None):
    import pty, select, time
    master, slave = pty.openpty()
    env = ShellTest(shell).get_environment()
    env.pop('NO_COLOR', None)
    env.pop('TERM', None)
    env.pop('CI', None)
    env.pop('COLORFGBG', None)
    env.update(extra_env or {})
    if no_color is not None:
        env['NO_COLOR'] = no_color
    if term is not None:
        env['TERM'] = term
    start = time.monotonic()
    process = subprocess.Popen([*shell, '-no-init', *arguments], stdin=slave, stdout=slave, stderr=slave, env=env)
    os.close(slave)
    output = b''
    answered = False
    try:
        while process.poll() is None and time.monotonic() - start < 20:
            if select.select([master], [], [], 0.05)[0]:
                try:
                    output += os.read(master, 4096)
                except OSError:
                    break
            if response and not answered and b'\x1b]11;?' in output:
                os.write(master, response)
                answered = True
        process.wait(timeout=5)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        os.close(master)
    return process.returncode, output, time.monotonic() - start

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
@pytest.mark.parametrize("term, arguments", [
    ('xterm-256color', ['--version']),
    ('xterm-256color', ['-json', '-c', 'SELECT 42']),
    ('xterm-256color', ['-csv', '-c', 'SELECT 42']),
    ('xterm-256color', ['-agent', '-c', 'SELECT 42']),
    ('xterm-256color', ['-dark-mode', '-manual', 'list_contains']),
    ('xterm-256color', ['-light-mode', '-c', 'SELECT 42']),
    ('dumb', ['-c', 'SELECT 42']),
    ('dumb', ['-help']),
    (None, ['-c', 'SELECT 42']),
    (None, ['-help']),
])
def test_no_color_probe_when_not_needed(shell, term, arguments):
    status, output, elapsed = run_in_pty(shell, arguments, term)
    assert status == 0, output
    assert b'\x1b]11;?' not in output
    assert b'Timeout trying to read terminal background color' not in output
    assert elapsed < 4

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
@pytest.mark.parametrize("arguments", [
    ['-c', 'SELECT 42'],
    ['-c', 'SELECT missing_column'],
    ['-help'],
    ['-manual', 'list_contains'],
])
def test_no_color_environment_variable(shell, arguments):
    import re
    status, output, elapsed = run_in_pty(shell, arguments, 'xterm-256color', no_color='1')
    assert status in (0, 1), output
    assert b'\x1b]11;?' not in output
    assert not re.search(rb'\x1b\[[0-9;]*m', output)
    assert elapsed < 4

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
def test_no_color_probe_in_ci(shell):
    status, output, elapsed = run_in_pty(shell, ['-c', 'SELECT missing_column'], 'xterm-256color', extra_env={'CI': 'true'})
    assert status != 0, output
    assert b'\x1b]11;?' not in output
    assert b'\x1b[' in output
    assert elapsed < 4

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
@pytest.mark.parametrize("colorfgbg, error_color", [
    ('0;15', b'\x1b[38;5;124m'),
    ('15;0', b'\x1b[38;5;203m'),
    ('15;default;0', b'\x1b[38;5;203m'),
])
def test_colorfgbg(shell, colorfgbg, error_color):
    status, output, elapsed = run_in_pty(shell, ['-c', 'SELECT missing_column'], 'xterm-256color', extra_env={'COLORFGBG': colorfgbg})
    assert status != 0, output
    assert b'\x1b]11;?' not in output
    assert error_color in output
    assert elapsed < 4

@pytest.mark.parametrize("mode", ["-light-mode", "-dark-mode"])
@pytest.mark.parametrize("command", [".highlight_mode auto", ".highlight_mode mixed"])
def test_mixed_colors_replace_the_previous_palette(shell, mode, command):
    status, output, _ = run_in_pty(shell, [mode, '-cmd', command, '-c', 'SELECT missing_column'], 'dumb')
    assert status != 0, output
    assert b'\x1b[31m' in output
    assert b'\x1b[38;5;124m' not in output
    assert b'\x1b[38;5;203m' not in output

@pytest.mark.parametrize("mode, command, colors, previous_colors", [
    ("-light-mode", ".highlight_mode dark", (33, 39, 134, 135), (25, 27, 92)),
    ("-dark-mode", ".highlight_mode light", (25, 27, 92), (33, 39, 134, 135)),
])
def test_mode_switch_leaves_no_previous_colors(shell, mode, command, colors, previous_colors):
    arguments = [mode, '-cmd', command, '-cmd', 'CREATE DATABASE shop; USE shop; CREATE TABLE tbl(i INTEGER)']
    status, output, flags = run_interactive_in_pty(shell, arguments, [b".tables\n", b".quit\n"])
    assert status == 0, output
    assert b'tbl' in output
    for color in colors:
        assert b'\x1b[38;5;%dm' % color in output
    for color in previous_colors:
        assert b'\x1b[38;5;%dm' % color not in output
    check_terminal_restored(flags)

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
def test_color_probe_answered_by_terminal(shell):
    response = b'\x1b]11;rgb:ffff/ffff/ffff\x07\x1b[?62c'
    status, output, _ = run_in_pty(shell, ['-c', 'SELECT missing_column'], 'xterm-256color', response)
    assert status != 0, output
    assert b'\x1b]11;?' in output
    assert b'\x1b[38;5;124m' in output

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
def test_manual_uses_detected_color_mode(shell):
    response = b'\x1b]11;rgb:ffff/ffff/ffff\x07\x1b[?62c'
    status, output, _ = run_in_pty(shell, ['-manual', 'list_contains'], 'xterm-256color', response)
    assert status == 0, output
    assert output.count(b'\x1b]11;?') == 1

def run_interactive_in_pty(shell, arguments, inputs, extra_env=None, no_color=None):
    import pty, select, time, termios
    master, slave = pty.openpty()
    env = ShellTest(shell).get_environment()
    for key in ('NO_COLOR', 'CI', 'COLORFGBG'):
        env.pop(key, None)
    env.update({'TERM': 'xterm-256color', 'COLUMNS': '80', 'ROWS': '24'})
    env.update(extra_env or {})
    if no_color is not None:
        env['NO_COLOR'] = no_color
    response = b'\x1b]11;rgb:ffff/ffff/ffff\x07\x1b[?62c'
    process = subprocess.Popen([*shell, '-no-init', *arguments], stdin=slave, stdout=slave, stderr=slave, env=env)
    os.close(slave)
    output = b''
    probes = 0
    start = time.monotonic()
    pending = list(inputs)
    last_activity = time.monotonic()
    try:
        while process.poll() is None and time.monotonic() - start < 30:
            if select.select([master], [], [], 0.05)[0]:
                try:
                    chunk = os.read(master, 4096)
                except OSError:
                    break
                output += chunk
                last_activity = time.monotonic()
                if output.count(b'\x1b]11;?') > probes:
                    probes = output.count(b'\x1b]11;?')
                    os.write(master, response)
            elif pending and time.monotonic() - last_activity > 0.7:
                os.write(master, pending.pop(0))
                last_activity = time.monotonic()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        flags = termios.tcgetattr(master)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        os.close(master)
    return process.returncode, output, flags

def check_terminal_restored(flags):
    import termios
    assert flags[3] & termios.ECHO
    assert flags[3] & termios.ICANON
    assert flags[1] & termios.OPOST

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
@pytest.mark.parametrize("setup,no_color", [
    (b".highlight on\n", '1'),
    (b".highlight_mode dark\n.highlight_mode auto\n", None),
])
def test_repl_restores_terminal_after_lazy_probe(shell, setup, no_color):
    status, output, flags = run_interactive_in_pty(shell, [], [b".prompt 'D '\n", setup, b"SELECT 40+2;\n", b".quit\n"], no_color=no_color)
    assert status == 0, output
    assert b'42' in output.replace(b'40+2', b'')
    check_terminal_restored(flags)

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
def test_repl_detects_colors_up_front(shell):
    status, output, flags = run_interactive_in_pty(shell, [], [b"SELECT 40+2;\n", b".quit\n"])
    assert status == 0, output
    assert output.count(b'\x1b]11;?') == 1
    assert b'42' in output.replace(b'40+2', b'')
    check_terminal_restored(flags)

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
@pytest.mark.parametrize("arguments", [[], ['-csv'], ['-cmd', 'SELECT 1;']])
def test_batch_on_terminal_keeps_pasted_input(shell, arguments):
    status, output, _ = run_interactive_in_pty(shell, ['-batch', *arguments], [b"SELECT 100+11 AS a;\nSELECT 200+22 AS b;\n", b"\x04"])
    assert status == 0, output
    assert output.count(b'\x1b]11;?') == 0
    assert b'111' in output.replace(b'100+11', b'')
    assert b'222' in output.replace(b'200+22', b'')

@pytest.mark.skipif(os.name == 'nt', reason="requires a POSIX pseudo-terminal")
def test_no_color_can_be_overridden_by_highlight_on(shell):
    import re
    status, output, _ = run_interactive_in_pty(shell, ['-batch'], [b".highlight on\nSELECT 100+11 AS a;\nSELECT 200+22 AS b;\n", b"\x04"], no_color='1')
    assert status == 0, output
    assert output.count(b'\x1b]11;?') == 0
    assert b'111' in output.replace(b'100+11', b'')
    assert b'222' in output.replace(b'200+22', b'')
    assert re.search(rb'\x1b\[[0-9;]*m', output)

# fmt: on
