"""Enforce a trailing comma after the last enumerator.

The trailing comma keeps appends single-line in diffs and makes
clang-format lay out one enumerator per line.
"""
import re

ENUM_RE = re.compile(r"\benum\b")
HEAD_OK_RE = re.compile(r"[A-Za-z0-9_:\s\[\]]*", re.DOTALL)


def missing_comma_offsets(sh: str) -> list[int]:
    """Offsets at which a trailing comma must be inserted."""
    offsets = []
    for m in ENUM_RE.finditer(sh):
        brace = sh.find("{", m.end())
        semi = sh.find(";", m.end())
        if brace == -1 or (semi != -1 and semi < brace):
            continue
        if HEAD_OK_RE.fullmatch(sh, m.end(), brace) is None:
            continue
        depth, k = 0, brace
        while k < len(sh):
            if sh[k] == "{":
                depth += 1
            elif sh[k] == "}":
                depth -= 1
                if depth == 0:
                    break
            k += 1
        if k >= len(sh):
            continue
        e = k - 1
        while e > brace and sh[e].isspace():
            e -= 1
        if e > brace and sh[e] != ",":
            offsets.append(e + 1)
    return offsets


def fix(source):
    offsets = missing_comma_offsets(source.code) if "enum" in source.text else []
    if not offsets:
        return None
    text = source.text
    for offset in reversed(offsets):
        text = text[:offset] + "," + text[offset:]
    return text, f"added the trailing comma of {len(offsets)} enum(s)"
