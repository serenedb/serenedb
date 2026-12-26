"""Write template parameters as typename, never class."""
import re

LIST_START_RE = re.compile(r"\btemplate\s*<|\]\s*<(?=\s*(?:class|typename)\b)")
CLASS_RE = re.compile(r"(?<!\benum\s)\bclass\b")


def parameter_lists(sh: str) -> list[tuple[int, int]]:
    spans = []
    for m in LIST_START_RE.finditer(sh):
        depth, nesting, k = 1, 0, m.end()
        while k < len(sh) and depth:
            c = sh[k]
            if c in "([{":
                nesting += 1
            elif c in ")]}":
                nesting -= 1
            elif nesting == 0 and c == "<":
                depth += 1
            elif nesting == 0 and c == ">":
                depth -= 1
            k += 1
        if depth == 0:
            spans.append((m.end(), k - 1))
    return spans


def fix(source):
    if "class" not in source.text:
        return None
    offsets = set()
    for start, end in parameter_lists(source.code):
        offsets.update(m.start() for m in CLASS_RE.finditer(source.code, start, end))
    if not offsets:
        return None
    text = source.text
    for offset in sorted(offsets, reverse=True):
        text = text[:offset] + "typename" + text[offset + len("class"):]
    return text, f"replaced {len(offsets)} template <class> by <typename>"
