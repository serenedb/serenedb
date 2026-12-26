"""Enforce `control substitution on` in sqllogic tests.

For each .test file that references ${...} substitution outside comments,
ensure `control substitution on` is present and appears before the first
use. If missing or misplaced, the directive is moved to the top of the
file.
"""
import re

SUBST_RE = re.compile(r"(?<!\$)\$\{[A-Za-z_]\w*(?::-[^}]*)?\}")
DIRECTIVE = "control substitution on"


def first_subst_line(lines: list[str]) -> int | None:
    """Return 1-based line number of the first ${...} use outside comments."""
    for i, line in enumerate(lines, start=1):
        if line.lstrip().startswith("#"):
            continue
        if SUBST_RE.search(line):
            return i
    return None


def directive_line(lines: list[str]) -> int | None:
    """Return 1-based line number of `control substitution on`, if present."""
    for i, line in enumerate(lines, start=1):
        if line.strip() == DIRECTIVE:
            return i
    return None


def directive_at_top(content: str, drop_line: int | None) -> str:
    """Return content with the directive at the top, dropping a misplaced
    occurrence at `drop_line` (1-based) first if given."""
    body = content
    if drop_line is not None:
        lines = content.splitlines()
        kept = [l for i, l in enumerate(lines, start=1) if i != drop_line]
        body = "\n".join(kept) + ("\n" if content.endswith("\n") else "")
    sep = "" if body.startswith("\n") else "\n"
    return f"{DIRECTIVE}\n{sep}{body}"


def fix(source):
    if "${" not in source.text:
        return None
    lines = source.text.splitlines()
    first_use = first_subst_line(lines)
    if first_use is None:
        return None
    directive = directive_line(lines)
    if directive is not None and directive < first_use:
        return None
    where = "missing" if directive is None else f"at line {directive}"
    return (directive_at_top(source.text, directive),
            f"moved '{DIRECTIVE}' to the top: ${{...}} is used at line {first_use}, the directive was {where}")
