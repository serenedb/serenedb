import os
import re
import subprocess
from functools import cache, cached_property

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

COMMENT_OR_LITERAL = re.compile(
    r"//[^\n]*"
    r"|/\*.*?(?:\*/|\Z)"
    r'|R"([^ ()\\\n]*)\(.*?(?:\)\1"|\Z)'
    r'|"(?:\\.|[^"\\\n])*"'
    r"|\b\d[\w.]*(?:'[\w.]+)+"
    r"|'(?:\\.|[^'\\\n])*'", re.S)
NOT_NEWLINE = re.compile(r"[^\n]")


def blank(match):
    text = match.group(0)
    if text[0] == "/":
        fill = " "
    elif text[0].isdigit():
        return text
    else:
        fill = "x"
    return NOT_NEWLINE.sub(fill, text) if "\n" in text else fill * len(text)


def blanked(text):
    """The text with comments replaced by spaces and literals by x, every offset and newline kept."""
    return COMMENT_OR_LITERAL.sub(blank, text)


def files_with(words, directories, extensions):
    """The files under the directories, new ones included, that contain one of the words."""
    found = subprocess.run(
        ["git", "grep", "--untracked", "--files-with-matches", "--null", "--fixed-strings",
         *(arg for word in words for arg in ("-e", word)), "--", *directories],
        cwd=ROOT, capture_output=True, text=True)
    if found.returncode > 1:
        raise SystemExit(found.stderr)
    return [path for path in found.stdout.split("\0") if path.endswith(extensions)]


@cache
def changes():
    """The lines of each file that differ from HEAD, a moved file compared with its old place; None outside a commit."""
    diff = subprocess.run(["git", "diff", "--relative", "--no-ext-diff", "--ignore-submodules", "--find-renames",
                           "--unified=0", "HEAD"], capture_output=True, text=True, errors="surrogateescape")
    if diff.returncode != 0:
        return None
    lines, path = {}, None
    for line in diff.stdout.split("\n"):
        if line.startswith("+++ "):
            path = line[6:] if line.startswith("+++ b/") else None
        elif path and (hunk := re.match(r"@@ -\S+ \+(\d+)(?:,(\d+))? @@", line)):
            first, count = int(hunk[1]), int(hunk[2] or 1)
            lines.setdefault(path, set()).update(range(first, first + count))
    return lines


def changed_lines(path):
    """The lines of a file that a change adds, or None where every line is new."""
    lines = changes()
    return None if lines is None else lines.get(path, set())


class Source:
    def __init__(self, path, text):
        self.path = path
        self.text = text

    @cached_property
    def lines(self):
        return self.text.split("\n")

    @cached_property
    def code(self):
        return blanked(self.text)

    def line(self, offset):
        return self.text.count("\n", 0, offset) + 1
