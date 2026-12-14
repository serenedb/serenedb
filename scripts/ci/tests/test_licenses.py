import json
import shutil
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "licenses.py"


def entry(name, path):
    return {"name": name, "url": "https://example.com", "license": "MIT",
            "files": [f"{path}/LICENSE"], "paths": [path]}


def tree(root, *components):
    (root / "scripts").mkdir()
    shutil.copy(SCRIPT, root / "scripts" / "licenses.py")
    (root / "resources").mkdir()
    (root / "resources" / "contributors.txt").write_text("")
    (root / "third_party").mkdir()
    (root / "third_party" / "licenses.json").write_text(json.dumps({"components": list(components)}))
    for component in components:
        for path in component["files"]:
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(f"{component['name']} license\n")
    return root


def build(root, *linked):
    (root / "linked.txt").write_text("".join(f"{root / path}\n" for path in linked))
    return subprocess.run([sys.executable, str(root / "scripts" / "licenses.py"), "build",
                           "--linked", str(root / "linked.txt"), "--source-dir", str(root),
                           "--binary-dir", str(root / "build"), "--output", str(root / "credits.cpp")],
                          capture_output=True, text=True)


def test_an_entry_outside_third_party_counts_when_a_linked_dir_is_under_it(tmp_path):
    root = tree(tmp_path, entry("Linked", "iresearch/linked"), entry("Unlinked", "iresearch/unlinked"))
    result = build(root, "iresearch/linked/sub", "iresearch/ours")
    assert result.returncode == 0, result.stderr
    credits = (root / "credits.cpp").read_text()
    assert '"Linked"' in credits
    assert '"Unlinked"' not in credits
    assert "leaves out: Unlinked" in result.stderr


def test_a_third_party_dir_no_entry_covers_fails(tmp_path):
    root = tree(tmp_path, entry("Linked", "iresearch/linked"))
    result = build(root, "third_party/stray")
    assert result.returncode == 1
    assert "third_party/stray" in result.stderr
