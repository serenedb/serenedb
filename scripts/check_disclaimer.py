"""Check that a C++ file starts with a license block, and a header has #pragma once right after it."""
DISCLAIMER = "/// DISCLAIMER"
BORDER = "/" * 80
HEADER_EXTS = (".h", ".hpp", ".hh", ".ipp", ".tpp")


def check(source):
    if DISCLAIMER not in source.text:
        yield None, "missing license block"
        return
    if not source.path.endswith(HEADER_EXTS):
        return
    start = next(i for i, line in enumerate(source.lines) if DISCLAIMER in line)
    end = next((i for i in range(start, min(start + 30, len(source.lines))) if source.lines[i] == BORDER), None)
    if end is None:
        yield start + 1, "missing closing border of the license block"
    elif source.lines[end + 1:end + 4] != ["", "#pragma once", ""]:
        yield end + 2, "a header has #pragma once between two blank lines right after the license block"
