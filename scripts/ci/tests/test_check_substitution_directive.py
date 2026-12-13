import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "check_substitution_directive.py"


def check(tmp_path, text):
    path = tmp_path / "a.test"
    path.write_text(text)
    done = subprocess.run([sys.executable, str(SCRIPT), str(path)], capture_output=True, text=True)
    return done.returncode, path.read_text()


@pytest.mark.parametrize("text", [
    "query I\nSELECT $${a}$$, $${'a'=1}$$\n----\n",
    "control substitution on\n\nquery I\nSELECT ${x}\n----\n",
    "# ${x} in a comment\nquery I\nSELECT 1\n----\n1\n",
])
def test_a_file_without_a_variable_before_the_directive_passes(tmp_path, text):
    assert check(tmp_path, text) == (0, text)


@pytest.mark.parametrize("use", ["${x}", "${__TEST_DIR__}", "${x:-1}"])
def test_a_variable_without_the_directive_moves_it_to_the_top(tmp_path, use):
    text = f"query I\nSELECT {use}\n----\n"
    assert check(tmp_path, text) == (1, "control substitution on\n\n" + text)
