"""Check that C++ sources are .cpp, headers are .hpp and their names are snake_case."""
import os
import re

SNAKE_CASE_RE = re.compile(r"[a-z][a-z0-9]*(_[a-z0-9]+)*")
DISALLOWED = {
    ".c": "use .cpp (or move to a C-specific directory)",
    ".cc": "use .cpp",
    ".c++": "use .cpp",
    ".h": "use .hpp",
    ".hh": "use .hpp",
    ".h++": "use .hpp",
    ".ipp": "use .hpp",
    ".tpp": "use .hpp",
}
C_SOURCES = ("pg_serenedb/", "tests/drivers/c/")


def check_extension(source):
    ext = os.path.splitext(source.path)[1]
    if ext in DISALLOWED and not source.path.startswith(C_SOURCES):
        yield None, f"{ext} not allowed -- {DISALLOWED[ext]}"


def check_snake_case(source):
    if not SNAKE_CASE_RE.fullmatch(os.path.splitext(os.path.basename(source.path))[0]):
        yield None, "filename is not snake_case"
