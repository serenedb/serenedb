import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from check_directories import problems  # noqa: E402

FILES = {
    "server/README.md": "```bash\nserened\n```\n\n| `storage` | tables |\n",
    "server/storage/README.md": "| `log` | records |\n| `log/replay` | reading them |\n| `a`, `b` | two |\n",
    "server/storage/log/entry.cpp": "",
    "server/storage/log/replay/reader.cpp": "",
    "server/storage/a/x.cpp": "",
    "server/storage/b/x.cpp": "",
}


def found(root, files):
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    return list(problems(root, files))


def test_readmes_that_explain_every_directory(tmp_path):
    assert found(tmp_path, FILES) == []


@pytest.mark.parametrize("files, problem", [
    ({"server/network/server.cpp": ""}, "server/network has no README.md that says what belongs there"),
    ({"server/storage/keys/key.cpp": ""}, "server/storage/README.md doesn't say what is in keys"),
    ({"server/storage/log/old/key.cpp": ""}, "server/storage/README.md doesn't say what is in log/old"),
    ({"server/storage/README.md": f"{FILES['server/storage/README.md']}| `gone` | nothing |\n"},
     "server/storage/README.md explains gone, which doesn't exist"),
])
def test_a_directory_and_its_readme_that_do_not_fit(tmp_path, files, problem):
    assert problem in found(tmp_path, FILES | files)
