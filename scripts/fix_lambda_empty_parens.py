"""Drop the empty parameter list from lambdas.

`[&]() {` becomes `[&] {`. Only the bare form is rewritten -- a lambda
whose `()` is followed by `mutable`, `noexcept`, `->` or an attribute
keeps its parentheses (required before C++23).
"""
import re

LAMBDA_RE = re.compile(r"(?<!\])(?<!operator\[)(?<!operator \[)\](\s*\(\s*\)\s*)\{")


def fix(source):
    spans = [m.span(1) for m in LAMBDA_RE.finditer(source.code)]
    if not spans:
        return None
    text = source.text
    for start, end in reversed(spans):
        text = text[:start] + " " + text[end:]
    return text, f"removed the empty () of {len(spans)} lambda(s)"
