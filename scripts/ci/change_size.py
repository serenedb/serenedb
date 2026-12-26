#!/usr/bin/env python3
import json
import re
import sys
import tempfile
from pathlib import Path

from testlib import gitlinks

ROOT = Path(__file__).resolve().parents[2]
STRING = r'"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\''
COMMENTS = {
    **dict.fromkeys(("c", "cc", "cpp", "cs", "css", "go", "h", "hpp", "inc", "java", "js", "l", "mjs", "php", "rs",
                     "tpp", "ts", "tsx", "y"), r"//[^\n]*|/\*.*?\*/"),
    **dict.fromkeys(("Dockerfile", "bash", "cmake", "conf", "gram", "py", "rb", "sh", "test", "test_slow", "tf",
                     "toml", "txt", "yaml", "yml"), r"(?<!\S)#[^\n]*"),
    **dict.fromkeys(("html", "md", "mdx", "svg", "xml"), r"<!--.*?-->"),
    "sql": r"--[^\n]*|/\*.*?\*/",
}


def code_lines(path, text):
    comments = COMMENTS.get(path.rsplit(".", 1)[-1])
    if comments:
        text = re.sub(f"({STRING})|{comments}", lambda found: found[1] or "", text, flags=re.DOTALL)
    return "".join(f"{line.rstrip()}\n" for line in text.split("\n") if line.strip())


def kind_of(path, generated):
    if path in generated:
        return "generated"
    if re.search(r"(^|/)tests?/", path):
        return "tests"
    return "docs" if path.startswith("docs/") or path.endswith((".md", ".mdx")) else "code"


def changed_files(root, base, *paths):
    stat = gitlinks.git(root, "diff", "--numstat", "-z", "-M", "--ignore-submodules", base, "HEAD", "--", *paths,
                        check=True).stdout
    fields = iter(stat.split("\0")[:-1])
    for field in fields:
        added, _, path = field.split("\t", 2)
        yield added == "-", path or next(fields), path or next(fields)


def change_size(root, base):
    base = gitlinks.git(root, "merge-base", base, "HEAD", check=True).stdout.strip()
    generated = {new for _, _, new in changed_files(root, base, ":(attr:linguist-generated)")}
    size = {kind: {"files": 0, "added": 0, "removed": 0} for kind in ("code", "tests", "docs", "generated")}
    with tempfile.TemporaryDirectory() as tmp:
        for binary, old, new in changed_files(root, base):
            kind = kind_of(new, generated)
            size[kind]["files"] += 1
            if binary:
                continue
            for side, commit, path in (("old", base, old), ("new", "HEAD", new)):
                file = Path(tmp, side, kind, new)
                file.parent.mkdir(parents=True, exist_ok=True)
                text = gitlinks.git(root, "show", f"{commit}:{path}").stdout
                file.write_text(code_lines(path, text), errors="surrogateescape")
        for kind, row in size.items():
            stat = gitlinks.git(tmp, "diff", "--no-index", "--numstat", "--text", f"old/{kind}", f"new/{kind}").stdout
            for line in stat.splitlines():
                added, removed, _ = line.split("\t", 2)
                row["added"] += int(added)
                row["removed"] += int(removed)
    return size


if __name__ == "__main__":
    print(f"size={json.dumps(change_size(ROOT, sys.argv[1]))}")
